package raft

import (
	"errors"
	"fmt"
	"slices"
)

var (
	ErrNotLeader         = errors.New("raft: not leader")
	ErrLeaderNotReady    = errors.New("raft: leader has not committed an entry in its term yet")
	ErrConfChangePending = errors.New("raft: a configuration change is already in progress")
	ErrInvalidConfChange = errors.New("raft: invalid configuration change")
	ErrCompacted         = errors.New("raft: index already compacted")
	ErrUnavailable       = errors.New("raft: index not yet applied")
)

// Config configures a Raft node. Durable state is passed in on restart.
type Config struct {
	ID uint64

	// ElectionTick is the base election timeout in ticks; the effective
	// timeout is randomized in [ElectionTick, 2*ElectionTick).
	ElectionTick int
	// HeartbeatTick is the leader heartbeat interval in ticks.
	HeartbeatTick int
	// MaxMsgEntries caps entries per AppendEntries (batching).
	MaxMsgEntries int
	// MaxInflight caps outstanding AppendEntries per follower (pipelining).
	MaxInflight int

	// PreVote enables the pre-vote phase (thesis §9.6) so partitioned nodes
	// do not disrupt a healthy leader when they rejoin.
	PreVote bool
	// CheckQuorum makes a leader step down if it has not heard from a quorum
	// within an election timeout, and makes followers ignore vote requests
	// while they believe a leader is alive (thesis §4.2.3).
	CheckQuorum bool

	// Rand returns a pseudo-random int in [0,n). The simulator injects a
	// seeded generator so runs are reproducible.
	Rand func(n int) int

	// InitialConf is the bootstrap membership used when there is no snapshot.
	// A node joining an existing cluster passes an empty conf.
	InitialConf ConfState

	// Restart state.
	HardState HardState
	Snapshot  *Snapshot
	Entries   []Entry // entries following Snapshot (or index 1)
}

type progressState uint8

const (
	progressProbe progressState = iota
	progressReplicate
	progressSnapshot
)

type progress struct {
	match, next  uint64
	state        progressState
	probeSent    bool
	inflight     []uint64 // last index of each in-flight MsgApp (replicate state)
	pendingSnap  uint64
	recentActive bool
	readSeqAck   uint64
	lastHBMatch  uint64
	stall        int
}

func (p *progress) becomeProbe() {
	if p.state == progressSnapshot {
		p.next = max(p.match+1, p.pendingSnap+1)
	} else {
		p.next = p.match + 1
	}
	p.state = progressProbe
	p.probeSent = false
	p.inflight = p.inflight[:0]
	p.pendingSnap = 0
	p.stall = 0
}

func (p *progress) becomeReplicate() {
	p.state = progressReplicate
	p.next = p.match + 1
	p.probeSent = false
	p.inflight = p.inflight[:0]
	p.stall = 0
}

func (p *progress) freeTo(idx uint64) {
	i := 0
	for i < len(p.inflight) && p.inflight[i] <= idx {
		i++
	}
	p.inflight = append(p.inflight[:0], p.inflight[i:]...)
}

type pendingRead struct {
	ctx   uint64
	index uint64
	seq   uint64
}

// Raft is the consensus state machine. It is not safe for concurrent use.
type Raft struct {
	id  uint64
	cfg Config

	term  uint64
	vote  uint64
	state StateType
	lead  uint64

	log *raftLog

	// Membership is the latest configuration in the log, committed or not
	// (thesis §4.1). baseConf is the configuration at log.snapIndex.
	conf      ConfState
	baseConf  ConfState
	confIndex uint64

	prs   map[uint64]*progress
	votes map[uint64]bool

	electionElapsed           int
	heartbeatElapsed          int
	randomizedElectionTimeout int

	msgs             []Message
	readStates       []ReadState
	droppedReads     []uint64
	pendingReads     []pendingRead
	readSeq          uint64
	readBcastPending bool
	appendPending    bool

	snapshot        *Snapshot // latest snapshot, sent to lagging followers
	pendingSnapshot *Snapshot // received snapshot to hand to the host

	prevHard HardState
}

// New creates a Raft node from cfg.
func New(cfg Config) *Raft {
	if cfg.ID == None {
		panic("raft: ID must be non-zero")
	}
	if cfg.ElectionTick <= 0 {
		cfg.ElectionTick = 10
	}
	if cfg.HeartbeatTick <= 0 {
		cfg.HeartbeatTick = 1
	}
	if cfg.HeartbeatTick >= cfg.ElectionTick {
		panic("raft: HeartbeatTick must be < ElectionTick")
	}
	if cfg.MaxMsgEntries <= 0 {
		cfg.MaxMsgEntries = 64
	}
	if cfg.MaxInflight <= 0 {
		cfg.MaxInflight = 16
	}
	if cfg.Rand == nil {
		panic("raft: Rand must be set")
	}
	r := &Raft{id: cfg.ID, cfg: cfg, log: &raftLog{unstable: 1}}

	r.baseConf = normalize(cfg.InitialConf)
	if s := cfg.Snapshot; s != nil {
		r.log.restore(s)
		r.log.applied = s.Index
		r.snapshot = s
		r.baseConf = normalize(s.Conf)
	}
	if len(cfg.Entries) > 0 {
		if cfg.Entries[0].Index != r.log.snapIndex+1 {
			panic(fmt.Sprintf("raft: restart entries start at %d, want %d", cfg.Entries[0].Index, r.log.snapIndex+1))
		}
		r.log.entries = append([]Entry(nil), cfg.Entries...)
	}
	r.log.unstable = r.log.lastIndex() + 1
	hs := cfg.HardState
	r.term, r.vote = hs.Term, hs.Vote
	if hs.Commit > r.log.committed {
		r.log.commitTo(min(hs.Commit, r.log.lastIndex()))
	}
	r.prevHard = r.hardState()
	if cfg.Snapshot == nil && len(cfg.Entries) == 0 && hs.IsEmpty() && len(r.baseConf.Voters) > 0 {
		// Bootstrap: write the initial membership into the log as
		// conf-change entries (term 1, committed), identically on every
		// founding member. Servers added later learn the full membership
		// from the replicated log instead of from their own flags.
		//
		// Bug found by the simulator: keeping InitialConf only as local
		// base state made a newly added node believe the cluster was just
		// {itself}, and it elected itself with a one-node quorum.
		for i, v := range r.baseConf.Voters {
			r.log.entries = append(r.log.entries, Entry{Term: 1, Index: uint64(i + 1),
				Type: EntryConfChange, Data: ConfChange{Type: ConfAddNode, NodeID: v}.Encode()})
		}
		r.log.unstable = 1
		r.term = 1
		r.log.commitTo(r.log.lastIndex())
	}
	if cfg.Snapshot == nil {
		r.baseConf = ConfState{}
	}
	r.recomputeConf()
	r.becomeFollower(r.term, None)
	return r
}

func normalize(c ConfState) ConfState {
	c = c.Clone()
	slices.Sort(c.Voters)
	c.Voters = slices.Compact(c.Voters)
	return c
}

// ---------------------------------------------------------------- accessors

func (r *Raft) ID() uint64           { return r.id }
func (r *Raft) Term() uint64         { return r.term }
func (r *Raft) Vote() uint64         { return r.vote }
func (r *Raft) State() StateType     { return r.state }
func (r *Raft) Lead() uint64         { return r.lead }
func (r *Raft) Committed() uint64    { return r.log.committed }
func (r *Raft) Applied() uint64      { return r.log.applied }
func (r *Raft) LastIndex() uint64    { return r.log.lastIndex() }
func (r *Raft) SnapIndex() uint64    { return r.log.snapIndex }
func (r *Raft) Conf() ConfState      { return r.conf.Clone() }
func (r *Raft) Snapshot() *Snapshot  { return r.snapshot }
func (r *Raft) SoftState() SoftState { return SoftState{Lead: r.lead, State: r.state, Term: r.term} }

// EntryTerm returns the term of entry i if it is in the log (or is the
// snapshot index).
func (r *Raft) EntryTerm(i uint64) (uint64, bool) { return r.log.term(i) }

// EntriesFrom returns a copy of the log entries with index >= lo.
func (r *Raft) EntriesFrom(lo uint64) []Entry {
	lo = max(lo, r.log.snapIndex+1)
	if lo > r.log.lastIndex() {
		return nil
	}
	return append([]Entry(nil), r.log.slice(lo, r.log.lastIndex()+1)...)
}

func (r *Raft) hardState() HardState {
	return HardState{Term: r.term, Vote: r.vote, Commit: r.log.committed}
}

func (r *Raft) quorum() int { return len(r.conf.Voters)/2 + 1 }

func (r *Raft) promotable() bool { return r.conf.Contains(r.id) }

// ------------------------------------------------------------ state changes

func (r *Raft) reset(term uint64) {
	if r.term != term {
		r.term = term
		r.vote = None
	}
	r.lead = None
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.randomizedElectionTimeout = r.cfg.ElectionTick + r.cfg.Rand(r.cfg.ElectionTick)
	r.votes = map[uint64]bool{}
	r.prs = nil
	r.appendPending = false
	r.readBcastPending = false
	for _, pr := range r.pendingReads {
		r.droppedReads = append(r.droppedReads, pr.ctx)
	}
	r.pendingReads = nil
}

func (r *Raft) becomeFollower(term, lead uint64) {
	r.reset(term)
	r.state = StateFollower
	r.lead = lead
}

func (r *Raft) becomePreCandidate() {
	// Pre-candidates do not change term or vote (thesis §9.6).
	r.state = StatePreCandidate
	r.lead = None
	r.votes = map[uint64]bool{}
	r.electionElapsed = 0
	r.randomizedElectionTimeout = r.cfg.ElectionTick + r.cfg.Rand(r.cfg.ElectionTick)
}

func (r *Raft) becomeCandidate() {
	r.reset(r.term + 1)
	r.vote = r.id
	r.state = StateCandidate
}

func (r *Raft) becomeLeader() {
	r.reset(r.term)
	r.state = StateLeader
	r.lead = r.id
	r.prs = map[uint64]*progress{}
	for _, id := range r.conf.Voters {
		r.prs[id] = &progress{next: r.log.lastIndex() + 1, recentActive: true}
	}
	// Commit a no-op so entries from previous terms become committed and
	// ReadIndex / conf changes can proceed (§5.4.2, thesis §6.4).
	r.appendEntries(Entry{Type: EntryNormal})
}

// ---------------------------------------------------------------- inputs

// Tick advances logical time by one tick.
func (r *Raft) Tick() {
	if r.state == StateLeader {
		r.tickHeartbeat()
	} else {
		r.tickElection()
	}
}

func (r *Raft) tickElection() {
	r.electionElapsed++
	if r.promotable() && r.electionElapsed >= r.randomizedElectionTimeout {
		r.electionElapsed = 0
		r.campaign(r.cfg.PreVote)
	}
}

func (r *Raft) tickHeartbeat() {
	r.heartbeatElapsed++
	r.electionElapsed++
	if r.electionElapsed >= r.cfg.ElectionTick {
		r.electionElapsed = 0
		if r.cfg.CheckQuorum {
			if !r.quorumActive() {
				r.becomeFollower(r.term, None)
				return
			}
		}
	}
	if r.heartbeatElapsed >= r.cfg.HeartbeatTick {
		r.heartbeatElapsed = 0
		r.bcastHeartbeat()
	}
}

func (r *Raft) quorumActive() bool {
	active := 0
	for _, id := range r.conf.Voters {
		if id == r.id {
			active++
			continue
		}
		if pr := r.prs[id]; pr != nil {
			if pr.recentActive {
				active++
			}
			pr.recentActive = false
		}
	}
	return active >= r.quorum()
}

func (r *Raft) campaign(pre bool) {
	if !r.promotable() {
		return
	}
	var term uint64
	var vt MsgType
	if pre {
		r.becomePreCandidate()
		term, vt = r.term+1, MsgPreVote
	} else {
		r.becomeCandidate()
		term, vt = r.term, MsgVote
	}
	if r.poll(r.id, true) == voteWon {
		if pre {
			r.campaign(false)
		} else {
			r.becomeLeader()
		}
		return
	}
	for _, id := range r.conf.Voters {
		if id == r.id {
			continue
		}
		r.msgs = append(r.msgs, Message{Type: vt, From: r.id, To: id, Term: term,
			Index: r.log.lastIndex(), LogTerm: r.log.lastTerm()})
	}
}

type voteResult uint8

const (
	votePending voteResult = iota
	voteWon
	voteLost
)

func (r *Raft) poll(id uint64, granted bool) voteResult {
	if _, ok := r.votes[id]; !ok {
		r.votes[id] = granted
	}
	yes, no := 0, 0
	for _, v := range r.conf.Voters {
		g, ok := r.votes[v]
		if !ok {
			continue
		}
		if g {
			yes++
		} else {
			no++
		}
	}
	switch {
	case yes >= r.quorum():
		return voteWon
	case no >= r.quorum() || no > len(r.conf.Voters)-r.quorum():
		return voteLost
	}
	return votePending
}

// Propose appends a command to the leader's log. It returns the index and
// term the entry was assigned; the entry is committed iff the host later
// applies an entry with that index and term.
func (r *Raft) Propose(data []byte) (index, term uint64, err error) {
	if r.state != StateLeader {
		return 0, 0, ErrNotLeader
	}
	if !r.conf.Contains(r.id) {
		return 0, 0, ErrNotLeader // removed leader stepping down
	}
	r.appendEntries(Entry{Type: EntryNormal, Data: data})
	return r.log.lastIndex(), r.term, nil
}

// ProposeConfChange proposes a single-server membership change (thesis §4.1).
func (r *Raft) ProposeConfChange(cc ConfChange) (index, term uint64, err error) {
	if r.state != StateLeader || !r.conf.Contains(r.id) {
		return 0, 0, ErrNotLeader
	}
	// One change at a time, and only after the leader has committed an entry
	// in its own term (the fix for the single-server change bug described on
	// raft-dev, 2015).
	if r.confIndex > r.log.committed || !r.committedInCurrentTerm() {
		return 0, 0, ErrConfChangePending
	}
	switch cc.Type {
	case ConfAddNode:
		if cc.NodeID == None || r.conf.Contains(cc.NodeID) {
			return 0, 0, ErrInvalidConfChange
		}
	case ConfRemoveNode:
		if !r.conf.Contains(cc.NodeID) || len(r.conf.Voters) == 1 {
			return 0, 0, ErrInvalidConfChange
		}
	default:
		return 0, 0, ErrInvalidConfChange
	}
	r.appendEntries(Entry{Type: EntryConfChange, Data: cc.Encode()})
	return r.log.lastIndex(), r.term, nil
}

// ReadIndex requests a linearizable read (thesis §6.4). Once a quorum has
// confirmed this node is still leader, a ReadState{ctx, index} is emitted;
// the host may then serve the read after applying index.
func (r *Raft) ReadIndex(ctx uint64) error {
	if r.state != StateLeader || !r.conf.Contains(r.id) {
		return ErrNotLeader
	}
	if !r.committedInCurrentTerm() {
		return ErrLeaderNotReady
	}
	r.readSeq++
	pr := pendingRead{ctx: ctx, index: r.log.committed, seq: r.readSeq}
	if r.quorum() == 1 {
		r.readStates = append(r.readStates, ReadState{RequestCtx: ctx, Index: pr.index})
		return nil
	}
	r.pendingReads = append(r.pendingReads, pr)
	r.readBcastPending = true
	return nil
}

func (r *Raft) committedInCurrentTerm() bool {
	t, _ := r.log.term(r.log.committed)
	return t == r.term
}

// Compact records that the host's state machine image data reflects all
// entries through index, and discards those entries from the log.
func (r *Raft) Compact(index uint64, data []byte) (*Snapshot, error) {
	if index <= r.log.snapIndex {
		return nil, ErrCompacted
	}
	if index > r.log.applied {
		return nil, ErrUnavailable
	}
	t, _ := r.log.term(index)
	s := &Snapshot{Index: index, Term: t, Conf: r.confAt(index), Data: data}
	r.log.compact(index)
	r.baseConf = s.Conf.Clone()
	r.snapshot = s
	return s, nil
}

// --------------------------------------------------------------- messages

// Step processes a message from a peer.
func (r *Raft) Step(m Message) {
	switch {
	case m.Term > r.term:
		if m.Type == MsgVote || m.Type == MsgPreVote {
			inLease := r.lead != None && r.electionElapsed < r.cfg.ElectionTick
			if inLease && (r.cfg.CheckQuorum || m.Type == MsgPreVote) {
				// We heard from a live leader recently: ignore the request
				// rather than letting it depose the leader.
				return
			}
		}
		switch {
		case m.Type == MsgPreVote:
			// Never change term in response to a pre-vote.
		case m.Type == MsgPreVoteResp && !m.Reject:
			// A granted pre-vote carries our future term; not a reason to
			// step down.
		default:
			lead := None
			if m.Type == MsgApp || m.Type == MsgHeartbeat || m.Type == MsgSnap {
				lead = m.From
			}
			r.becomeFollower(m.Term, lead)
		}
	case m.Term < r.term:
		if (r.cfg.CheckQuorum || r.cfg.PreVote) && (m.Type == MsgHeartbeat || m.Type == MsgApp) {
			// Tell the stale leader about our term so it steps down.
			r.send(Message{To: m.From, Type: MsgAppResp})
		} else if m.Type == MsgPreVote {
			r.send(Message{To: m.From, Type: MsgPreVoteResp, Reject: true})
		}
		return
	}

	switch m.Type {
	case MsgVote, MsgPreVote:
		r.handleVote(m)
		return
	}

	switch r.state {
	case StateLeader:
		r.stepLeader(m)
	case StateCandidate, StatePreCandidate:
		r.stepCandidate(m)
	case StateFollower:
		r.stepFollower(m)
	}
}

func (r *Raft) handleVote(m Message) {
	canVote := r.vote == m.From ||
		(r.vote == None && r.lead == None) ||
		(m.Type == MsgPreVote && m.Term > r.term)
	respType := MsgVoteResp
	if m.Type == MsgPreVote {
		respType = MsgPreVoteResp
	}
	if canVote && r.log.isUpToDate(m.Index, m.LogTerm) {
		r.msgs = append(r.msgs, Message{Type: respType, From: r.id, To: m.From, Term: m.Term})
		if m.Type == MsgVote {
			r.electionElapsed = 0
			r.vote = m.From
		}
		return
	}
	r.msgs = append(r.msgs, Message{Type: respType, From: r.id, To: m.From, Term: r.term, Reject: true})
}

func (r *Raft) stepCandidate(m Message) {
	switch m.Type {
	case MsgApp:
		r.becomeFollower(m.Term, m.From)
		r.handleAppend(m)
	case MsgHeartbeat:
		r.becomeFollower(m.Term, m.From)
		r.handleHeartbeat(m)
	case MsgSnap:
		r.becomeFollower(m.Term, m.From)
		r.handleSnapshot(m)
	case MsgVoteResp, MsgPreVoteResp:
		if (m.Type == MsgVoteResp) != (r.state == StateCandidate) {
			return // response to a different phase
		}
		switch r.poll(m.From, !m.Reject) {
		case voteWon:
			if r.state == StatePreCandidate {
				r.campaign(false)
			} else {
				r.becomeLeader()
			}
		case voteLost:
			r.becomeFollower(r.term, None)
		}
	}
}

func (r *Raft) stepFollower(m Message) {
	switch m.Type {
	case MsgApp:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleAppend(m)
	case MsgHeartbeat:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleHeartbeat(m)
	case MsgSnap:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleSnapshot(m)
	}
}

func (r *Raft) handleAppend(m Message) {
	if m.Index < r.log.committed {
		r.send(Message{To: m.From, Type: MsgAppResp, Index: r.log.committed})
		return
	}
	lastNew, ok, truncated := r.log.maybeAppend(m.Index, m.LogTerm, m.Commit, m.Entries)
	if ok {
		r.onAppended(m.Entries, truncated)
		r.send(Message{To: m.From, Type: MsgAppResp, Index: lastNew})
		return
	}
	// Reject with a hint so the leader can skip a whole conflicting term.
	hint := r.log.lastIndex()
	if m.Index <= hint {
		hint = r.log.firstIndexOfTerm(m.Index) - 1
	}
	hint = max(hint, r.log.committed)
	r.send(Message{To: m.From, Type: MsgAppResp, Index: m.Index, Reject: true, RejectHint: hint})
}

func (r *Raft) handleHeartbeat(m Message) {
	r.log.commitTo(min(m.Commit, r.log.lastIndex()))
	r.send(Message{To: m.From, Type: MsgHeartbeatResp, ReadSeq: m.ReadSeq})
}

func (r *Raft) handleSnapshot(m Message) {
	s := m.Snapshot
	if s.Index <= r.log.committed {
		r.send(Message{To: m.From, Type: MsgAppResp, Index: r.log.committed})
		return
	}
	if r.log.matchTerm(s.Index, s.Term) {
		// We already have the entry; just fast-forward the commit index.
		r.log.commitTo(s.Index)
		r.send(Message{To: m.From, Type: MsgAppResp, Index: s.Index})
		return
	}
	r.log.restore(s)
	r.log.applied = s.Index
	r.snapshot = s
	r.pendingSnapshot = s
	r.baseConf = normalize(s.Conf)
	r.recomputeConf()
	r.send(Message{To: m.From, Type: MsgAppResp, Index: s.Index})
}

func (r *Raft) stepLeader(m Message) {
	pr := r.prs[m.From]
	if pr == nil {
		return // not a member (anymore)
	}
	switch m.Type {
	case MsgAppResp:
		pr.recentActive = true
		if m.Reject {
			switch pr.state {
			case progressSnapshot:
				return
			case progressReplicate:
				if m.Index <= pr.match {
					return // stale rejection
				}
			case progressProbe:
				if m.Index != pr.next-1 {
					return // stale rejection
				}
			}
			pr.becomeProbe()
			pr.next = max(pr.match+1, min(m.Index, m.RejectHint+1))
			r.sendAppend(m.From, true)
			return
		}
		advanced := m.Index > pr.match
		if advanced {
			pr.match = m.Index
		}
		pr.next = max(pr.next, m.Index+1)
		switch pr.state {
		case progressProbe:
			pr.becomeReplicate()
		case progressSnapshot:
			if pr.match >= pr.pendingSnap {
				pr.becomeProbe()
				pr.becomeReplicate()
			}
		case progressReplicate:
			pr.freeTo(m.Index)
		}
		if advanced {
			r.maybeCommit()
			if r.state != StateLeader {
				return
			}
		}
		for r.sendAppend(m.From, false) {
		}
	case MsgHeartbeatResp:
		pr.recentActive = true
		if m.ReadSeq > pr.readSeqAck {
			pr.readSeqAck = m.ReadSeq
			r.releaseReads()
		}
		if pr.match < r.log.lastIndex() {
			if pr.match == pr.lastHBMatch {
				pr.stall++
			} else {
				pr.stall = 0
			}
			pr.lastHBMatch = pr.match
			limit := 1
			if pr.state == progressSnapshot {
				limit = 5
			}
			if pr.stall >= limit {
				// No progress across a heartbeat interval: assume the
				// in-flight messages were lost and restart from match+1.
				pr.becomeProbe()
			}
			if pr.state == progressProbe {
				pr.probeSent = false
			}
			r.sendAppend(m.From, false)
		}
	}
}

func (r *Raft) releaseReads() {
	n := 0
	for _, pr := range r.pendingReads {
		acks := 0
		for _, id := range r.conf.Voters {
			if id == r.id {
				acks++
			} else if p := r.prs[id]; p != nil && p.readSeqAck >= pr.seq {
				acks++
			}
		}
		if acks < r.quorum() {
			break
		}
		r.readStates = append(r.readStates, ReadState{RequestCtx: pr.ctx, Index: pr.index})
		n++
	}
	r.pendingReads = r.pendingReads[n:]
}

// sendAppend sends entries (or a snapshot) to a follower. It returns true if
// it sent a non-empty MsgApp in replicate state, i.e. the caller may try to
// pipeline more.
func (r *Raft) sendAppend(to uint64, sendIfEmpty bool) bool {
	if to == r.id {
		return false
	}
	pr := r.prs[to]
	if pr == nil {
		return false
	}
	switch pr.state {
	case progressSnapshot:
		return false
	case progressProbe:
		if pr.probeSent {
			return false
		}
	case progressReplicate:
		if len(pr.inflight) >= r.cfg.MaxInflight {
			return false
		}
	}
	prev := pr.next - 1
	prevTerm, ok := r.log.term(prev)
	if !ok {
		if prev > r.log.lastIndex() {
			pr.next = r.log.lastIndex() + 1
			return false
		}
		// The entries the follower needs were compacted: send a snapshot.
		if r.snapshot == nil {
			panic("raft: compacted log without snapshot")
		}
		r.send(Message{To: to, Type: MsgSnap, Snapshot: r.snapshot})
		pr.state = progressSnapshot
		pr.pendingSnap = r.snapshot.Index
		pr.stall = 0
		return false
	}
	hi := min(r.log.lastIndex()+1, pr.next+uint64(r.cfg.MaxMsgEntries))
	ents := r.log.slice(pr.next, hi)
	if len(ents) == 0 && !sendIfEmpty {
		return false
	}
	r.send(Message{To: to, Type: MsgApp, Index: prev, LogTerm: prevTerm, Entries: ents, Commit: r.log.committed})
	switch pr.state {
	case progressProbe:
		pr.probeSent = true
	case progressReplicate:
		if len(ents) > 0 {
			last := ents[len(ents)-1].Index
			pr.next = last + 1
			pr.inflight = append(pr.inflight, last)
			return true
		}
	}
	return false
}

func (r *Raft) bcastAppend() {
	for _, id := range r.conf.Voters {
		for r.sendAppend(id, false) {
		}
	}
}

func (r *Raft) bcastHeartbeat() {
	for _, id := range r.conf.Voters {
		if id == r.id {
			continue
		}
		pr := r.prs[id]
		r.send(Message{To: id, Type: MsgHeartbeat, Commit: min(pr.match, r.log.committed), ReadSeq: r.readSeq})
	}
	r.readBcastPending = false
}

func (r *Raft) send(m Message) {
	m.From = r.id
	if m.Term == 0 {
		m.Term = r.term
	}
	r.msgs = append(r.msgs, m)
}

// appendEntries appends entries to the leader's log.
func (r *Raft) appendEntries(ents ...Entry) {
	li := r.log.lastIndex()
	for i := range ents {
		ents[i].Term = r.term
		ents[i].Index = li + 1 + uint64(i)
	}
	r.log.append(ents...)
	r.onAppended(ents, false)
	if pr := r.prs[r.id]; pr != nil {
		pr.match = r.log.lastIndex()
		pr.next = pr.match + 1
	}
	r.appendPending = true
	r.maybeCommit()
}

// onAppended updates membership after entries were added to the log.
func (r *Raft) onAppended(ents []Entry, truncated bool) {
	if truncated {
		r.recomputeConf()
		return
	}
	for _, e := range ents {
		if e.Type == EntryConfChange && e.Index > r.confIndex {
			r.applyConfEntry(e)
		}
	}
}

func (r *Raft) applyConfEntry(e Entry) {
	cc, err := DecodeConfChange(e.Data)
	if err != nil {
		panic(err)
	}
	switch cc.Type {
	case ConfAddNode:
		if !r.conf.Contains(cc.NodeID) {
			r.conf.Voters = append(r.conf.Voters, cc.NodeID)
			slices.Sort(r.conf.Voters)
		}
		if r.state == StateLeader && r.prs[cc.NodeID] == nil {
			r.prs[cc.NodeID] = &progress{next: r.log.lastIndex() + 1, recentActive: true}
		}
	case ConfRemoveNode:
		r.conf.Voters = slices.DeleteFunc(r.conf.Voters, func(v uint64) bool { return v == cc.NodeID })
		if r.state == StateLeader && cc.NodeID != r.id {
			delete(r.prs, cc.NodeID)
		}
	}
	r.confIndex = e.Index
}

// recomputeConf rebuilds membership from baseConf plus every conf entry in
// the log. Used after truncation, which may remove uncommitted conf entries.
func (r *Raft) recomputeConf() {
	r.conf = r.baseConf.Clone()
	r.confIndex = r.log.snapIndex
	for _, e := range r.log.entries {
		if e.Type == EntryConfChange {
			r.applyConfEntry(e)
		}
	}
}

func (r *Raft) confAt(index uint64) ConfState {
	c := r.baseConf.Clone()
	for _, e := range r.log.entries {
		if e.Index > index {
			break
		}
		if e.Type != EntryConfChange {
			continue
		}
		cc, _ := DecodeConfChange(e.Data)
		switch cc.Type {
		case ConfAddNode:
			if !c.Contains(cc.NodeID) {
				c.Voters = append(c.Voters, cc.NodeID)
				slices.Sort(c.Voters)
			}
		case ConfRemoveNode:
			c.Voters = slices.DeleteFunc(c.Voters, func(v uint64) bool { return v == cc.NodeID })
		}
	}
	return c
}

func (r *Raft) maybeCommit() {
	matches := make([]uint64, 0, len(r.conf.Voters))
	for _, id := range r.conf.Voters {
		if id == r.id {
			matches = append(matches, r.log.lastIndex())
		} else if pr := r.prs[id]; pr != nil {
			matches = append(matches, pr.match)
		} else {
			matches = append(matches, 0)
		}
	}
	if len(matches) == 0 {
		return
	}
	slices.Sort(matches)
	n := matches[len(matches)-r.quorum()]
	// Only entries from the current term are committed by counting
	// replicas (§5.4.2).
	if t, ok := r.log.term(n); ok && t == r.term && n > r.log.committed {
		r.log.commitTo(n)
	}
	if !r.conf.Contains(r.id) && r.log.committed >= r.confIndex {
		// Our removal is committed: step down (thesis §4.2.2).
		r.becomeFollower(r.term, None)
	}
}

// ------------------------------------------------------------------ Ready

// HasReady reports whether Ready would return anything.
func (r *Raft) HasReady() bool {
	return len(r.msgs) > 0 || r.log.unstable <= r.log.lastIndex() ||
		r.hardState() != r.prevHard || r.pendingSnapshot != nil ||
		r.log.committed > r.log.applied || len(r.readStates) > 0 ||
		len(r.droppedReads) > 0 || r.readBcastPending || r.appendPending
}

// Ready returns pending outputs and marks them as handed off. The host must
// fully process each Ready (see package doc) before calling Ready again.
func (r *Raft) Ready() Ready {
	if r.state == StateLeader {
		if r.appendPending {
			r.bcastAppend()
		}
		if r.readBcastPending {
			r.bcastHeartbeat()
		}
	}
	r.appendPending = false
	r.readBcastPending = false

	hs := r.hardState()
	rd := Ready{SoftState: r.SoftState(), HardState: hs, Snapshot: r.pendingSnapshot}
	if r.log.unstable <= r.log.lastIndex() {
		rd.Entries = r.log.slice(r.log.unstable, r.log.lastIndex()+1)
	}
	rd.MustSync = len(rd.Entries) > 0 || hs.Term != r.prevHard.Term || hs.Vote != r.prevHard.Vote || rd.Snapshot != nil
	if r.log.committed > r.log.applied {
		rd.CommittedEntries = r.log.slice(r.log.applied+1, r.log.committed+1)
	}
	rd.Messages = r.msgs
	rd.ReadStates = r.readStates
	rd.DroppedReads = r.droppedReads

	r.log.unstable = r.log.lastIndex() + 1
	r.log.applied = r.log.committed
	r.msgs = nil
	r.readStates = nil
	r.droppedReads = nil
	r.pendingSnapshot = nil
	r.prevHard = hs
	return rd
}

// HardState returns the current durable state.
func (r *Raft) HardState() HardState { return r.hardState() }
