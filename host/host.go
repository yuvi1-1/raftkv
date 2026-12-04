// Package host glues the pure Raft state machine to durable storage (WAL),
// the KV state machine and client requests. It is the code that processes
// raft.Ready — persist, apply, answer clients, send — and it is shared
// verbatim by the deterministic simulator and the real gRPC server, so the
// simulator tests the production glue code, not a copy of it.
//
// Host is single-threaded: the caller serializes all calls.
package host

import (
	"fmt"
	"slices"

	"github.com/yuvi1-1/raftkv/kv"
	"github.com/yuvi1-1/raftkv/raft"
	"github.com/yuvi1-1/raftkv/wal"
)

// Status of a client reply.
type Status uint8

const (
	StatusOK Status = iota + 1
	StatusNotLeader
	StatusRetry
)

// Reply answers a client request.
type Reply struct {
	Status Status
	Leader uint64
	Result kv.Result
}

// Bugs are deliberately unsafe behaviours used to prove the simulator's
// checkers work. Never enable them outside tests.
type Bugs struct {
	// SkipVoteSync does not fsync a Ready that only changes term/vote.
	SkipVoteSync bool
	// StaleReads serves Get from local state on any node, without ReadIndex.
	StaleReads bool
	// LazyFsync acknowledges writes before fsync and syncs on the next tick.
	LazyFsync bool
}

// Config configures a Host.
type Config struct {
	ID          uint64
	FS          wal.FS
	InitialConf raft.ConfState
	// Raft supplies tunables (ticks, batching, PreVote, CheckQuorum, Rand);
	// identity and durable state are filled in by Open.
	Raft          raft.Config
	SnapshotEvery uint64
	MaxSessions   int

	// SM is the replicated state machine. Nil means a plain kv.Store.
	SM StateMachine

	Send  func(msgs []raft.Message)
	Reply func(token any, r Reply)
	Bugs  Bugs

	// Optional observation hooks (used by the simulator's checkers).
	OnReady    func(rd raft.Ready)
	OnApply    func(e raft.Entry)
	OnExecute  func(client, seq, index uint64)
	OnSnapshot func(s *raft.Snapshot)
}

// StateMachine is what the log is applied to. Implementations must be
// deterministic: every replica applying the same entries must reach the
// same state.
type StateMachine interface {
	// Encode turns a client command into log entry data.
	Encode(cmd kv.Command) []byte
	// Apply executes an entry. clientOp reports whether it was a client
	// command (whose proposer is waiting for res).
	Apply(index uint64, data []byte) (res kv.Result, clientOp bool)
	// Get serves a read after ReadIndex confirmed it.
	Get(key string) kv.Result
	Snapshot() []byte
	Restore(data []byte) error
	Applied() uint64
	Len() int
}

// KVMachine adapts kv.Store to StateMachine.
type KVMachine struct{ *kv.Store }

func (m KVMachine) Encode(cmd kv.Command) []byte { return cmd.Encode() }

func (m KVMachine) Apply(index uint64, data []byte) (kv.Result, bool) {
	_, r, ok := m.Store.Apply(index, data)
	return r, ok
}

func (m KVMachine) Get(key string) kv.Result {
	v, ok := m.Store.Get(key)
	return kv.Result{Value: v, Found: ok, OK: true}
}

type pendingWrite struct {
	term  uint64
	token any
}

type pendingRead struct {
	index uint64
	key   string
	token any
}

// Host owns one node's Raft instance, WAL and state machine.
type Host struct {
	cfg Config
	R   *raft.Raft
	W   *wal.WAL
	SM  StateMachine

	waiting    map[uint64]pendingWrite // log index -> proposal
	reads      map[uint64]pendingRead  // ReadIndex ctx -> read
	readyReads []pendingRead
	nextCtx    uint64
	dirty      bool

	TornRecords int
	Compactions int
	Installed   int // snapshots received from a leader
	Duplicates  int // retried commands answered from the session cache
}

// Open recovers state from cfg.FS and builds the node.
func Open(cfg Config) (*Host, error) {
	w, st, err := wal.Open(cfg.FS)
	if err != nil {
		return nil, fmt.Errorf("wal recovery: %w", err)
	}
	sm := cfg.SM
	if sm == nil {
		store := kv.New(cfg.MaxSessions)
		store.OnExecute = cfg.OnExecute
		sm = KVMachine{store}
	}
	if st.Snapshot != nil {
		if err := sm.Restore(st.Snapshot.Data); err != nil {
			return nil, fmt.Errorf("snapshot restore: %w", err)
		}
	}
	rc := cfg.Raft
	rc.ID = cfg.ID
	rc.InitialConf = cfg.InitialConf
	rc.HardState, rc.Snapshot, rc.Entries = st.HardState, st.Snapshot, st.Entries
	h := &Host{
		cfg: cfg, R: raft.New(rc), W: w, SM: sm,
		waiting: map[uint64]pendingWrite{}, reads: map[uint64]pendingRead{},
		TornRecords: st.TornRecords,
	}
	return h, nil
}

// Tick advances Raft's logical clock.
func (h *Host) Tick() {
	if h.dirty {
		_ = h.W.Sync()
		h.dirty = false
	}
	h.R.Tick()
}

// Step feeds a message from a peer.
func (h *Host) Step(m raft.Message) { h.R.Step(m) }

// Submit handles a client command. The answer arrives later via cfg.Reply.
func (h *Host) Submit(cmd kv.Command, token any) {
	if cmd.Op == kv.OpGet && h.cfg.Bugs.StaleReads {
		h.reply(token, Reply{Status: StatusOK, Result: h.SM.Get(cmd.Key)})
		return
	}
	if h.R.State() != raft.StateLeader {
		h.reply(token, Reply{Status: StatusNotLeader, Leader: h.R.Lead()})
		return
	}
	if cmd.Op == kv.OpGet {
		h.nextCtx++
		if err := h.R.ReadIndex(h.nextCtx); err != nil {
			h.reply(token, Reply{Status: StatusRetry})
			return
		}
		h.reads[h.nextCtx] = pendingRead{key: cmd.Key, token: token}
		return
	}
	idx, term, err := h.R.Propose(h.SM.Encode(cmd))
	if err != nil {
		h.reply(token, Reply{Status: StatusRetry})
		return
	}
	h.waiting[idx] = pendingWrite{term: term, token: token}
}

// ProposeInternal appends a non-client command (e.g. a shard
// reconfiguration) if this node is leader.
func (h *Host) ProposeInternal(data []byte) error {
	_, _, err := h.R.Propose(data)
	return err
}

// ChangeMembership proposes a single-server change. The change is complete
// once it commits; callers poll the configuration.
func (h *Host) ChangeMembership(cc raft.ConfChange) error {
	_, _, err := h.R.ProposeConfChange(cc)
	return err
}

func (h *Host) reply(token any, r Reply) {
	if h.cfg.Reply != nil {
		h.cfg.Reply(token, r)
	}
}

// Process drains Ready following the host contract: persist, then apply,
// then send.
func (h *Host) Process() error {
	for h.R.HasReady() {
		rd := h.R.Ready()
		if h.cfg.OnReady != nil {
			h.cfg.OnReady(rd)
		}

		// Committed entries that were persisted by an earlier Ready can be
		// applied (and their clients answered) before this Ready's fsync:
		// they are already durable here and on a quorum. This takes one
		// fsync off the leader's write latency. Entries that arrive and
		// commit in this same Ready still wait for the fsync.
		early := rd.Snapshot == nil && len(rd.CommittedEntries) > 0 &&
			(len(rd.Entries) == 0 || rd.CommittedEntries[len(rd.CommittedEntries)-1].Index < rd.Entries[0].Index)
		if early {
			for _, e := range rd.CommittedEntries {
				h.apply(e)
			}
		}

		// 1. Persist.
		if s := rd.Snapshot; s != nil {
			if err := h.W.SaveSnapshot(s, nil, rd.HardState); err != nil {
				return err
			}
		}
		sync := rd.MustSync
		if h.cfg.Bugs.SkipVoteSync && len(rd.Entries) == 0 && rd.Snapshot == nil {
			sync = false
		}
		if h.cfg.Bugs.LazyFsync && sync {
			sync, h.dirty = false, true
		}
		if err := h.W.Save(rd.HardState, rd.Entries, sync); err != nil {
			return err
		}

		// 2. Apply.
		if s := rd.Snapshot; s != nil {
			if err := h.SM.Restore(s.Data); err != nil {
				return err
			}
			h.Installed++
			if h.cfg.OnSnapshot != nil {
				h.cfg.OnSnapshot(s)
			}
		}
		if !early {
			for _, e := range rd.CommittedEntries {
				h.apply(e)
			}
		}

		// 3. Answer reads whose ReadIndex is confirmed and applied.
		for _, rs := range rd.ReadStates {
			if pr, ok := h.reads[rs.RequestCtx]; ok {
				delete(h.reads, rs.RequestCtx)
				pr.index = rs.Index
				h.readyReads = append(h.readyReads, pr)
			}
		}
		for _, ctx := range rd.DroppedReads {
			if pr, ok := h.reads[ctx]; ok {
				delete(h.reads, ctx)
				h.reply(pr.token, Reply{Status: StatusRetry})
			}
		}
		h.serveReads()
		if rd.SoftState.State != raft.StateLeader {
			h.failPending()
		}

		// 4. Send.
		if len(rd.Messages) > 0 && h.cfg.Send != nil {
			h.cfg.Send(rd.Messages)
		}
		if err := h.maybeCompact(); err != nil {
			return err
		}
	}
	return nil
}

func (h *Host) apply(e raft.Entry) {
	if h.cfg.OnApply != nil {
		h.cfg.OnApply(e)
	}
	var res kv.Result
	var ok bool
	if e.Type == raft.EntryNormal {
		res, ok = h.SM.Apply(e.Index, e.Data)
		if ok && res.Duplicate {
			h.Duplicates++
		}
	} else {
		h.SM.Apply(e.Index, nil)
	}
	if w, found := h.waiting[e.Index]; found {
		delete(h.waiting, e.Index)
		if w.term == e.Term && ok {
			h.reply(w.token, Reply{Status: StatusOK, Result: res})
		} else {
			// A different entry won this index: our proposal was lost.
			h.reply(w.token, Reply{Status: StatusRetry})
		}
	}
}

func (h *Host) serveReads() {
	keep := h.readyReads[:0]
	for _, pr := range h.readyReads {
		if pr.index <= h.SM.Applied() {
			h.reply(pr.token, Reply{Status: StatusOK, Result: h.SM.Get(pr.key)})
		} else {
			keep = append(keep, pr)
		}
	}
	h.readyReads = keep
}

// failPending tells clients of a node that lost leadership to retry.
// Proposals may still commit later; client sessions make the retry safe.
func (h *Host) failPending() {
	if len(h.waiting) > 0 {
		idxs := make([]uint64, 0, len(h.waiting))
		for i := range h.waiting {
			idxs = append(idxs, i)
		}
		slices.Sort(idxs)
		for _, i := range idxs {
			h.reply(h.waiting[i].token, Reply{Status: StatusRetry})
		}
		h.waiting = map[uint64]pendingWrite{}
	}
	for _, pr := range h.readyReads {
		h.reply(pr.token, Reply{Status: StatusRetry})
	}
	h.readyReads = nil
}

func (h *Host) maybeCompact() error {
	every := h.cfg.SnapshotEvery
	if every == 0 || h.R.Applied()-h.R.SnapIndex() < every {
		return nil
	}
	s, err := h.R.Compact(h.R.Applied(), h.SM.Snapshot())
	if err != nil {
		return err
	}
	h.Compactions++
	return h.W.SaveSnapshot(s, h.R.EntriesFrom(s.Index+1), h.R.HardState())
}

// Close fails all outstanding requests and closes the WAL.
func (h *Host) Close() error {
	h.failPending()
	for _, pr := range h.reads {
		h.reply(pr.token, Reply{Status: StatusRetry})
	}
	h.reads = map[uint64]pendingRead{}
	return h.W.Close()
}
