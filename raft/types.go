// Package raft is a pure, single-threaded implementation of the Raft consensus
// algorithm (Ongaro & Ousterhout, and Ongaro's PhD thesis).
//
// The package does no I/O, owns no goroutines and never reads a clock. A host
// drives it with inputs (Tick, Step, Propose, ReadIndex, ProposeConfChange)
// and drains its outputs through Ready. The same code therefore runs inside
// the deterministic simulator (package sim) and inside a real server (package
// server).
//
// Host contract for every Ready:
//  1. Persist HardState, Snapshot and Entries durably (fsync).
//  2. Restore Snapshot into the state machine (if any), then apply
//     CommittedEntries in order.
//  3. Only then send Messages.
//
// Sending messages before persisting breaks safety; the simulator has a flag
// that does exactly that to demonstrate the bug.
package raft

import "fmt"

// None is the zero node ID: "no leader" / "no vote".
const None uint64 = 0

// StateType is a node's role.
type StateType uint8

const (
	StateFollower StateType = iota
	StatePreCandidate
	StateCandidate
	StateLeader
)

func (s StateType) String() string {
	switch s {
	case StateFollower:
		return "follower"
	case StatePreCandidate:
		return "pre-candidate"
	case StateCandidate:
		return "candidate"
	case StateLeader:
		return "leader"
	}
	return fmt.Sprintf("state(%d)", s)
}

// EntryType distinguishes normal commands from configuration changes.
type EntryType uint8

const (
	EntryNormal EntryType = iota
	EntryConfChange
)

// Entry is a single log entry. An EntryNormal with empty Data is the no-op a
// new leader appends to commit entries from earlier terms.
type Entry struct {
	Term  uint64
	Index uint64
	Type  EntryType
	Data  []byte
}

// ConfChangeType is the kind of single-server membership change.
type ConfChangeType uint8

const (
	ConfAddNode ConfChangeType = iota
	ConfRemoveNode
)

// ConfChange is the payload of an EntryConfChange entry.
type ConfChange struct {
	Type   ConfChangeType
	NodeID uint64
}

// Encode serializes the change into entry data.
func (c ConfChange) Encode() []byte {
	b := make([]byte, 9)
	b[0] = byte(c.Type)
	putU64(b[1:], c.NodeID)
	return b
}

// DecodeConfChange parses entry data produced by Encode.
func DecodeConfChange(b []byte) (ConfChange, error) {
	if len(b) != 9 {
		return ConfChange{}, fmt.Errorf("raft: bad conf change length %d", len(b))
	}
	return ConfChange{Type: ConfChangeType(b[0]), NodeID: getU64(b[1:])}, nil
}

// ConfState is a cluster membership: the set of voters, sorted ascending.
type ConfState struct {
	Voters []uint64
}

// Clone returns a deep copy.
func (c ConfState) Clone() ConfState {
	return ConfState{Voters: append([]uint64(nil), c.Voters...)}
}

// Contains reports whether id is a voter.
func (c ConfState) Contains(id uint64) bool {
	for _, v := range c.Voters {
		if v == id {
			return true
		}
	}
	return false
}

// HardState is the state that must be durable before any message leaves the node.
type HardState struct {
	Term   uint64
	Vote   uint64
	Commit uint64
}

// IsEmpty reports whether hs is the zero value.
func (h HardState) IsEmpty() bool { return h == HardState{} }

// Snapshot is a point-in-time image of the state machine plus the membership
// at Index.
type Snapshot struct {
	Index uint64
	Term  uint64
	Conf  ConfState
	Data  []byte
}

// MsgType enumerates Raft RPCs.
type MsgType uint8

const (
	MsgPreVote MsgType = iota
	MsgPreVoteResp
	MsgVote
	MsgVoteResp
	MsgApp
	MsgAppResp
	MsgHeartbeat
	MsgHeartbeatResp
	MsgSnap
)

var msgNames = [...]string{"PreVote", "PreVoteResp", "Vote", "VoteResp", "App", "AppResp", "Heartbeat", "HeartbeatResp", "Snap"}

func (t MsgType) String() string {
	if int(t) < len(msgNames) {
		return msgNames[t]
	}
	return fmt.Sprintf("msg(%d)", t)
}

// Message is a Raft RPC or response.
//
// Field meaning per type:
//
//	Vote/PreVote:      LogTerm/Index = candidate's last log term/index
//	App:               LogTerm/Index = prevLogTerm/prevLogIndex, Entries, Commit
//	AppResp (accept):  Index = highest index known to match
//	AppResp (reject):  Index = rejected prevLogIndex, RejectHint = follower's hint
//	Heartbeat:         Commit, ReadSeq
//	HeartbeatResp:     ReadSeq echoed
//	Snap:              Snapshot
type Message struct {
	Type       MsgType
	From       uint64
	To         uint64
	Term       uint64
	LogTerm    uint64
	Index      uint64
	Entries    []Entry
	Commit     uint64
	Reject     bool
	RejectHint uint64
	ReadSeq    uint64
	Snapshot   *Snapshot
}

func (m Message) String() string {
	s := fmt.Sprintf("%s %d->%d t=%d", m.Type, m.From, m.To, m.Term)
	switch m.Type {
	case MsgApp:
		s += fmt.Sprintf(" prev=(%d,%d) n=%d commit=%d", m.Index, m.LogTerm, len(m.Entries), m.Commit)
	case MsgAppResp:
		s += fmt.Sprintf(" idx=%d reject=%v hint=%d", m.Index, m.Reject, m.RejectHint)
	case MsgVote, MsgPreVote:
		s += fmt.Sprintf(" last=(%d,%d)", m.Index, m.LogTerm)
	case MsgVoteResp, MsgPreVoteResp:
		s += fmt.Sprintf(" reject=%v", m.Reject)
	case MsgHeartbeat:
		s += fmt.Sprintf(" commit=%d rs=%d", m.Commit, m.ReadSeq)
	case MsgHeartbeatResp:
		s += fmt.Sprintf(" rs=%d", m.ReadSeq)
	case MsgSnap:
		if m.Snapshot != nil {
			s += fmt.Sprintf(" snap=(%d,%d)", m.Snapshot.Index, m.Snapshot.Term)
		}
	}
	return s
}

// ReadState is released by ReadIndex once leadership has been confirmed. The
// host may serve the read identified by RequestCtx after applying Index.
type ReadState struct {
	RequestCtx uint64
	Index      uint64
}

// SoftState is volatile state the host may want to observe.
type SoftState struct {
	Lead  uint64
	State StateType
	Term  uint64
}

// Ready is the batch of outputs a host must process (see the package doc).
type Ready struct {
	SoftState        SoftState
	HardState        HardState
	MustSync         bool // HardState or Entries changed and must be fsynced
	Snapshot         *Snapshot
	Entries          []Entry
	CommittedEntries []Entry
	Messages         []Message
	ReadStates       []ReadState
	// DroppedReads are ReadIndex requests that can no longer be served
	// because this node lost leadership; the host should fail them.
	DroppedReads []uint64
}

func putU64(b []byte, v uint64) {
	for i := 0; i < 8; i++ {
		b[i] = byte(v >> (56 - 8*i))
	}
}

func getU64(b []byte) uint64 {
	var v uint64
	for i := 0; i < 8; i++ {
		v = v<<8 | uint64(b[i])
	}
	return v
}
