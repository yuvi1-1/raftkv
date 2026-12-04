// Package kv is the replicated state machine: a key-value map with
// Put/Get/Delete/CAS and per-client sessions that make retried commands
// apply exactly once (Ongaro thesis §6.3).
package kv

import (
	"bytes"
	"fmt"
	"sort"

	"github.com/yuvi1-1/raftkv/raft"
)

// OpType is a client operation.
type OpType uint8

const (
	OpPut OpType = iota + 1
	OpGet
	OpDelete
	OpCAS
)

func (o OpType) String() string {
	switch o {
	case OpPut:
		return "put"
	case OpGet:
		return "get"
	case OpDelete:
		return "delete"
	case OpCAS:
		return "cas"
	}
	return fmt.Sprintf("op(%d)", o)
}

// Command is what gets replicated through the log.
type Command struct {
	ClientID uint64
	Seq      uint64
	Op       OpType
	Key      string
	Value    []byte
	Expected []byte // CAS: expected current value; nil means "key absent"
	// ExpectAbsent distinguishes "expect empty value" from "expect missing".
	ExpectAbsent bool
}

// Result is the outcome of applying a Command.
type Result struct {
	Value []byte
	Found bool
	OK    bool // CAS succeeded / operation succeeded
	// Duplicate is set when the command was a retry answered from the
	// session cache rather than re-executed.
	Duplicate bool
	// WrongGroup: (sharded mode) this group does not serve the key's shard
	// in its current configuration; the client must refresh its config.
	WrongGroup bool
}

// Encode serializes the command.
func (c Command) Encode() []byte {
	e := &raft.Encoder{}
	e.U64(c.ClientID)
	e.U64(c.Seq)
	e.U8(uint8(c.Op))
	e.Bytes([]byte(c.Key))
	e.Bytes(c.Value)
	e.Bool(c.Expected != nil)
	e.Bytes(c.Expected)
	e.Bool(c.ExpectAbsent)
	return e.B
}

// DecodeCommand parses Encode output.
func DecodeCommand(b []byte) (Command, error) {
	d := &raft.Decoder{B: b}
	c := Command{ClientID: d.U64(), Seq: d.U64(), Op: OpType(d.U8()), Key: string(d.Bytes()), Value: d.Bytes()}
	hasExp := d.Bool()
	exp := d.Bytes()
	if hasExp {
		if exp == nil {
			exp = []byte{}
		}
		c.Expected = exp
	}
	c.ExpectAbsent = d.Bool()
	return c, d.Err
}

type session struct {
	lastSeq   uint64
	result    Result
	lastIndex uint64
}

// Store is the deterministic state machine. Not safe for concurrent use.
type Store struct {
	data        map[string][]byte
	sessions    map[uint64]*session
	maxSessions int
	applied     uint64
	// Applies counts commands actually executed (not duplicates), per
	// (client, seq); the simulator uses it to prove exactly-once.
	OnExecute func(clientID, seq, index uint64)
}

// New returns an empty store that remembers up to maxSessions clients.
func New(maxSessions int) *Store {
	if maxSessions <= 0 {
		maxSessions = 10000
	}
	return &Store{data: map[string][]byte{}, sessions: map[uint64]*session{}, maxSessions: maxSessions}
}

// Applied is the last log index applied.
func (s *Store) Applied() uint64 { return s.applied }

// Len is the number of keys.
func (s *Store) Len() int { return len(s.data) }

// Get reads a key directly (used after ReadIndex has confirmed the read).
func (s *Store) Get(key string) ([]byte, bool) {
	v, ok := s.data[key]
	return v, ok
}

// Apply executes an entry's command. Non-command entries (no-ops) return
// ok=false.
func (s *Store) Apply(index uint64, data []byte) (Command, Result, bool) {
	s.applied = index
	if len(data) == 0 {
		return Command{}, Result{}, false
	}
	c, err := DecodeCommand(data)
	if err != nil {
		panic(fmt.Sprintf("kv: undecodable command at %d: %v", index, err))
	}
	sess := s.sessions[c.ClientID]
	if sess != nil && c.Seq <= sess.lastSeq {
		r := sess.result
		r.Duplicate = true
		if c.Seq < sess.lastSeq {
			// The client has moved on; it will ignore this answer.
			r = Result{Duplicate: true}
		}
		return c, r, true
	}
	r := Exec(s.data, c)
	if s.OnExecute != nil {
		s.OnExecute(c.ClientID, c.Seq, index)
	}
	if sess == nil {
		sess = &session{}
		s.sessions[c.ClientID] = sess
		s.evict()
	}
	sess.lastSeq, sess.result, sess.lastIndex = c.Seq, r, index
	return c, r, true
}

// Exec applies a client operation to a map. Shared with the sharded state
// machine so both have identical operation semantics.
func Exec(data map[string][]byte, c Command) Result {
	switch c.Op {
	case OpPut:
		data[c.Key] = c.Value
		return Result{OK: true}
	case OpGet:
		v, ok := data[c.Key]
		return Result{Value: v, Found: ok, OK: true}
	case OpDelete:
		_, ok := data[c.Key]
		delete(data, c.Key)
		return Result{Found: ok, OK: true}
	case OpCAS:
		cur, ok := data[c.Key]
		match := (c.ExpectAbsent && !ok) || (!c.ExpectAbsent && ok && bytes.Equal(cur, c.Expected))
		if match {
			data[c.Key] = c.Value
		}
		return Result{Value: cur, Found: ok, OK: match}
	}
	return Result{}
}

// evict drops the least recently used session once over capacity. The choice
// depends only on replicated state, so every replica evicts the same one.
func (s *Store) evict() {
	if len(s.sessions) <= s.maxSessions {
		return
	}
	var victim uint64
	best := ^uint64(0)
	for id, ss := range s.sessions {
		if ss.lastIndex < best || (ss.lastIndex == best && id < victim) {
			victim, best = id, ss.lastIndex
		}
	}
	delete(s.sessions, victim)
}

// Snapshot serializes the full state deterministically.
func (s *Store) Snapshot() []byte {
	e := &raft.Encoder{}
	e.U64(s.applied)
	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	e.U64(uint64(len(keys)))
	for _, k := range keys {
		e.Bytes([]byte(k))
		e.Bytes(s.data[k])
	}
	ids := make([]uint64, 0, len(s.sessions))
	for id := range s.sessions {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	e.U64(uint64(len(ids)))
	for _, id := range ids {
		ss := s.sessions[id]
		e.U64(id)
		e.U64(ss.lastSeq)
		e.U64(ss.lastIndex)
		e.Bytes(ss.result.Value)
		e.Bool(ss.result.Found)
		e.Bool(ss.result.OK)
	}
	return e.B
}

// Restore replaces the state with a snapshot.
func (s *Store) Restore(b []byte) error {
	d := &raft.Decoder{B: b}
	applied := d.U64()
	n := d.U64()
	data := make(map[string][]byte, n)
	for i := uint64(0); i < n && d.Err == nil; i++ {
		k := string(d.Bytes())
		data[k] = d.Bytes()
	}
	m := d.U64()
	sess := make(map[uint64]*session, m)
	for i := uint64(0); i < m && d.Err == nil; i++ {
		id := d.U64()
		ss := &session{lastSeq: d.U64(), lastIndex: d.U64()}
		ss.result.Value = d.Bytes()
		ss.result.Found = d.Bool()
		ss.result.OK = d.Bool()
		sess[id] = ss
	}
	if d.Err != nil {
		return d.Err
	}
	s.applied, s.data, s.sessions = applied, data, sess
	return nil
}
