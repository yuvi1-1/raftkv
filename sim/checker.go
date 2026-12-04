package sim

import (
	"bytes"
	"fmt"
	"hash/fnv"

	"github.com/yuvi1-1/raftkv/raft"
)

// checker asserts Raft's safety properties (Figure 3 of the Raft paper) as
// the simulation runs:
//
//   - Election Safety: at most one leader per term.
//   - Leader Completeness: a new leader's log holds every committed entry.
//   - Log Matching: same (index, term) => identical prefixes.
//   - State Machine Safety: no two nodes apply different entries at an index.
//   - Exactly-once: a client command executes at a single log index.
type checker struct {
	c          *cluster
	leaders    map[uint64]uint64 // term -> leader
	committed  []entryKey        // committed[i-1] = entry at index i
	commitTerm []uint64          // term of the leader that committed index i
	exec       map[[2]uint64]uint64
	violations []string
}

type entryKey struct {
	term uint64
	typ  raft.EntryType
	hash uint64
}

func newChecker(c *cluster) *checker {
	return &checker{c: c, leaders: map[uint64]uint64{}, exec: map[[2]uint64]uint64{}}
}

func (ch *checker) violate(format string, args ...interface{}) {
	msg := fmt.Sprintf("t=%.3fms ", float64(ch.c.k.now)/float64(Millisecond)) + fmt.Sprintf(format, args...)
	ch.c.k.tracef("VIOLATION: %s", msg)
	if len(ch.violations) < 20 {
		ch.violations = append(ch.violations, msg)
	}
}

func keyOf(e raft.Entry) entryKey {
	h := fnv.New64a()
	h.Write(e.Data)
	return entryKey{term: e.Term, typ: e.Type, hash: h.Sum64()}
}

func (ch *checker) onReady(n *node, rd raft.Ready) {
	ss := rd.SoftState
	if ss.State == raft.StateLeader {
		if l, ok := ch.leaders[ss.Term]; ok && l != n.id {
			ch.violate("ELECTION SAFETY: n%d and n%d are both leader in term %d", l, n.id, ss.Term)
		}
		ch.leaders[ss.Term] = n.id
		if !n.wasLeader || n.leaderTerm != ss.Term {
			ch.c.k.tracef("n%d: became LEADER for term %d (last=%d commit=%d)", n.id, ss.Term, n.r.LastIndex(), n.r.Committed())
			ch.checkLeaderCompleteness(n)
		}
		n.wasLeader, n.leaderTerm = true, ss.Term
	} else {
		n.wasLeader = false
	}
	if l := n.r.LastIndex() - n.r.SnapIndex(); l > ch.c.res.MaxLogLen {
		ch.c.res.MaxLogLen = l
	}
}

func (ch *checker) checkLeaderCompleteness(n *node) {
	// Leader Completeness covers entries committed in *lower* terms only: a
	// stale node may legitimately win a lower-numbered term after a newer
	// term already committed more entries.
	snap := n.r.SnapIndex()
	for i := snap; i <= uint64(len(ch.committed)); i++ {
		if i == 0 || ch.commitTerm[i-1] >= n.r.Term() {
			continue
		}
		t, ok := n.r.EntryTerm(i)
		if !ok || t != ch.committed[i-1].term {
			ch.violate("LEADER COMPLETENESS: n%d became leader in term %d without committed entry %d (term %d), has term %d",
				n.id, n.r.Term(), i, ch.committed[i-1].term, t)
			return
		}
	}
}

func (ch *checker) onApply(n *node, e raft.Entry) {
	k := keyOf(e)
	i := e.Index
	switch {
	case i <= uint64(len(ch.committed)):
		if ch.committed[i-1] != k {
			ch.violate("STATE MACHINE SAFETY: n%d applied index %d term %d, but term %d was committed there",
				n.id, i, e.Term, ch.committed[i-1].term)
		}
	case i == uint64(len(ch.committed))+1:
		// The first node to apply an index is the leader that committed it
		// (followers learn commit indexes only from leaders, after the
		// leader has applied), so its term is the commit term.
		ch.committed = append(ch.committed, k)
		ch.commitTerm = append(ch.commitTerm, n.r.Term())
	default:
		ch.violate("n%d applied %d but only %d entries are known committed", n.id, i, len(ch.committed))
	}
}

func (ch *checker) onExecute(_ *node, client, seq, index uint64) {
	k := [2]uint64{client, seq}
	if prev, ok := ch.exec[k]; ok && prev != index {
		ch.violate("EXACTLY-ONCE: command c%d#%d executed at log index %d and again at %d", client, seq, prev, index)
		return
	}
	ch.exec[k] = index
}

func (ch *checker) checkLogMatching() {
	up := ch.c.upIDs()
	for i := 0; i < len(up); i++ {
		for j := i + 1; j < len(up); j++ {
			ch.matchPair(ch.c.nodes[up[i]], ch.c.nodes[up[j]])
		}
	}
}

func (ch *checker) matchPair(a, b *node) {
	lo := max(a.r.SnapIndex(), b.r.SnapIndex()) + 1
	hi := min(a.r.LastIndex(), b.r.LastIndex())
	if lo > hi {
		return
	}
	ea := a.r.EntriesFrom(lo)[:hi-lo+1]
	eb := b.r.EntriesFrom(lo)[:hi-lo+1]
	m := -1
	for i := len(ea) - 1; i >= 0; i-- {
		if ea[i].Term == eb[i].Term {
			m = i
			break
		}
	}
	for i := 0; i <= m; i++ {
		x, y := ea[i], eb[i]
		if x.Term != y.Term || x.Type != y.Type || !bytes.Equal(x.Data, y.Data) {
			ch.violate("LOG MATCHING: n%d and n%d agree on (%d,%d) but differ at index %d (terms %d vs %d)",
				a.id, b.id, ea[m].Index, ea[m].Term, x.Index, x.Term, y.Term)
			return
		}
	}
}

// checkConvergence: after the quiet period, all members agree on the
// applied index and state machine contents.
func (ch *checker) checkConvergence() {
	l := ch.c.leader()
	if l == nil {
		ch.violate("LIVENESS: no leader at end of quiet period")
		return
	}
	ref := l.h.Store.Snapshot()
	for _, id := range l.r.Conf().Voters {
		n := ch.c.nodes[id]
		if !n.up {
			ch.violate("LIVENESS: member n%d is down at end", id)
			continue
		}
		if n.r.Applied() != l.r.Committed() {
			ch.violate("LIVENESS: member n%d applied %d, leader n%d committed %d", id, n.r.Applied(), l.id, l.r.Committed())
			continue
		}
		if !bytes.Equal(n.h.Store.Snapshot(), ref) {
			ch.violate("CONVERGENCE: n%d state machine differs from leader n%d at index %d", id, l.id, n.r.Applied())
		}
	}
}
