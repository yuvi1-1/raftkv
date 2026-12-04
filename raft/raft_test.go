package raft

import (
	"bytes"
	"math/rand/v2"
	"reflect"
	"testing"
)

// net is a tiny synchronous harness: messages are delivered in FIFO order
// unless the link is cut. Persistence is a no-op (nodes never crash here;
// crash safety is the simulator's job).
type net struct {
	t       *testing.T
	nodes   map[uint64]*Raft
	applied map[uint64][]Entry
	cut     map[[2]uint64]bool
	q       []Message
}

func newNet(t *testing.T, ids ...uint64) *net {
	n := &net{t: t, nodes: map[uint64]*Raft{}, applied: map[uint64][]Entry{}, cut: map[[2]uint64]bool{}}
	rng := rand.New(rand.NewPCG(1, 2))
	for _, id := range ids {
		n.nodes[id] = New(Config{ID: id, ElectionTick: 10, HeartbeatTick: 1, PreVote: true, CheckQuorum: true,
			Rand: func(x int) int { return rng.IntN(x) }, InitialConf: ConfState{Voters: ids}})
	}
	n.flush()
	return n
}

func (n *net) isolate(id uint64) {
	for other := range n.nodes {
		if other != id {
			n.cut[[2]uint64{id, other}] = true
			n.cut[[2]uint64{other, id}] = true
		}
	}
}

func (n *net) heal() { n.cut = map[[2]uint64]bool{} }

func (n *net) flush() {
	for {
		progress := false
		for id := uint64(1); id <= uint64(len(n.nodes)); id++ {
			r := n.nodes[id]
			for r.HasReady() {
				rd := r.Ready()
				n.applied[id] = append(n.applied[id], rd.CommittedEntries...)
				n.q = append(n.q, rd.Messages...)
				progress = true
			}
		}
		for len(n.q) > 0 {
			m := n.q[0]
			n.q = n.q[1:]
			if !n.cut[[2]uint64{m.From, m.To}] {
				n.nodes[m.To].Step(m)
			}
			progress = true
		}
		if !progress {
			return
		}
	}
}

func (n *net) tick(times int) {
	for i := 0; i < times; i++ {
		for id := uint64(1); id <= uint64(len(n.nodes)); id++ {
			n.nodes[id].Tick()
		}
		n.flush()
	}
}

func (n *net) leader() *Raft {
	var l *Raft
	for _, r := range n.nodes {
		if r.State() == StateLeader && (l == nil || r.Term() > l.Term()) {
			l = r
		}
	}
	return l
}

func TestBootstrapEntries(t *testing.T) {
	n := newNet(t, 1, 2, 3)
	for id, r := range n.nodes {
		if r.Committed() != 3 || len(n.applied[id]) != 3 {
			t.Fatalf("node %d: committed=%d applied=%d, want 3 bootstrap conf entries", id, r.Committed(), len(n.applied[id]))
		}
		if !reflect.DeepEqual(r.Conf().Voters, []uint64{1, 2, 3}) {
			t.Fatalf("conf %v", r.Conf().Voters)
		}
	}
}

func TestSingleNode(t *testing.T) {
	n := newNet(t, 1)
	n.tick(25)
	l := n.leader()
	if l == nil || l.ID() != 1 {
		t.Fatal("single node did not elect itself")
	}
	idx, _, err := l.Propose([]byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	n.flush()
	if l.Committed() != idx {
		t.Fatalf("committed %d, want %d", l.Committed(), idx)
	}
}

func TestElectionAndReplication(t *testing.T) {
	n := newNet(t, 1, 2, 3)
	n.tick(30)
	l := n.leader()
	if l == nil {
		t.Fatal("no leader")
	}
	for i := 0; i < 50; i++ {
		if _, _, err := l.Propose([]byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	n.flush()
	n.tick(2) // heartbeats carry the commit index to followers
	for id, r := range n.nodes {
		if r.Committed() != l.LastIndex() {
			t.Fatalf("node %d committed %d, leader last %d", id, r.Committed(), l.LastIndex())
		}
	}
	if !reflect.DeepEqual(n.applied[1], n.applied[2]) || !reflect.DeepEqual(n.applied[2], n.applied[3]) {
		t.Fatal("applied logs differ")
	}
}

func TestConflictingLogRepaired(t *testing.T) {
	n := newNet(t, 1, 2, 3)
	n.tick(30)
	old := n.leader()
	// Isolate the leader; it keeps accepting proposals it cannot commit.
	n.isolate(old.ID())
	for i := 0; i < 5; i++ {
		_, _, _ = old.Propose([]byte("lost"))
	}
	n.flush()
	n.tick(40)
	nl := n.leader()
	if nl == nil || nl == old {
		t.Fatal("no new leader in the majority")
	}
	for i := 0; i < 3; i++ {
		_, _, _ = nl.Propose([]byte("kept"))
	}
	n.flush()
	n.heal()
	n.tick(20)
	if old.State() == StateLeader {
		t.Fatal("old leader did not step down")
	}
	// The old leader's uncommitted "lost" entries must be replaced.
	for i := uint64(1); i <= old.LastIndex(); i++ {
		a, _ := old.EntryTerm(i)
		b, _ := nl.EntryTerm(i)
		if a != b {
			t.Fatalf("index %d: old leader term %d, new leader term %d", i, a, b)
		}
	}
	for _, e := range n.applied[old.ID()] {
		if bytes.Equal(e.Data, []byte("lost")) {
			t.Fatal("old leader applied an uncommitted entry")
		}
	}
}

func TestReadIndexNeedsQuorum(t *testing.T) {
	n := newNet(t, 1, 2, 3)
	n.tick(30)
	l := n.leader()
	n.isolate(l.ID())
	if err := l.ReadIndex(7); err != nil {
		t.Fatal(err)
	}
	n.flush()
	n.tick(3)
	if rd := l.Ready(); len(rd.ReadStates) != 0 {
		t.Fatal("isolated leader served a read")
	}
	// Once healed, a leader (old or new) confirms reads again.
	n.heal()
	n.tick(30)
	l = n.leader()
	if err := l.ReadIndex(8); err != nil {
		t.Fatal(err)
	}
	var got []ReadState
	for i := 0; i < 5 && len(got) == 0; i++ {
		l.Tick()
		for l.HasReady() {
			rd := l.Ready()
			got = append(got, rd.ReadStates...)
			n.q = append(n.q, rd.Messages...)
		}
		for len(n.q) > 0 {
			m := n.q[0]
			n.q = n.q[1:]
			n.nodes[m.To].Step(m)
			for _, r := range n.nodes {
				if r != l {
					for r.HasReady() {
						n.q = append(n.q, r.Ready().Messages...)
					}
				}
			}
		}
	}
	if len(got) != 1 || got[0].RequestCtx != 8 {
		t.Fatalf("healthy leader did not confirm read: %+v", got)
	}
}

func TestMembershipAddRemove(t *testing.T) {
	ids := []uint64{1, 2, 3}
	n := newNet(t, ids...)
	rng := rand.New(rand.NewPCG(3, 4))
	n.nodes[4] = New(Config{ID: 4, ElectionTick: 10, HeartbeatTick: 1, PreVote: true, CheckQuorum: true,
		Rand: func(x int) int { return rng.IntN(x) }})
	n.tick(30)
	l := n.leader()
	if _, _, err := l.ProposeConfChange(ConfChange{Type: ConfAddNode, NodeID: 4}); err != nil {
		t.Fatal(err)
	}
	n.flush()
	n.tick(10)
	if !reflect.DeepEqual(n.nodes[4].Conf().Voters, []uint64{1, 2, 3, 4}) {
		t.Fatalf("new node conf = %v", n.nodes[4].Conf().Voters)
	}
	if n.nodes[4].Committed() != l.Committed() {
		t.Fatalf("new node did not catch up: %d vs %d", n.nodes[4].Committed(), l.Committed())
	}
	if _, _, err := l.ProposeConfChange(ConfChange{Type: ConfRemoveNode, NodeID: l.ID()}); err != nil {
		t.Fatal(err)
	}
	n.flush()
	n.tick(40)
	if l.State() == StateLeader {
		t.Fatal("removed leader still leading")
	}
	if nl := n.leader(); nl == nil || nl == l {
		t.Fatal("no new leader after removing the old one")
	}
}

func TestCodecRoundTrip(t *testing.T) {
	m := Message{Type: MsgApp, From: 1, To: 2, Term: 9, LogTerm: 8, Index: 100, Commit: 99, Reject: true, RejectHint: 7, ReadSeq: 3,
		Entries:  []Entry{{Term: 9, Index: 101, Type: EntryNormal, Data: []byte("a")}, {Term: 9, Index: 102, Type: EntryConfChange, Data: ConfChange{Type: ConfRemoveNode, NodeID: 3}.Encode()}},
		Snapshot: &Snapshot{Index: 50, Term: 4, Conf: ConfState{Voters: []uint64{1, 2}}, Data: []byte("state")}}
	got, err := DecodeMessage(EncodeMessage(m))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, m) {
		t.Fatalf("round trip mismatch:\n got %+v\nwant %+v", got, m)
	}
	if _, err := DecodeMessage([]byte{4, 1}); err == nil {
		t.Fatal("truncated message decoded without error")
	}
}
