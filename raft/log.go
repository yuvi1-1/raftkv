package raft

import "fmt"

// raftLog is the in-memory log. Entries before snapIndex have been compacted
// into a snapshot; entries[i] has Index == snapIndex+1+i.
//
// Slices handed out (in messages or Ready) alias the backing array, so the
// log never mutates an element in place: truncation always reallocates.
type raftLog struct {
	snapIndex uint64
	snapTerm  uint64
	entries   []Entry

	committed uint64
	applied   uint64
	// unstable is the first index not yet handed to the host for persistence.
	unstable uint64
}

func (l *raftLog) lastIndex() uint64 { return l.snapIndex + uint64(len(l.entries)) }

func (l *raftLog) lastTerm() uint64 {
	t, _ := l.term(l.lastIndex())
	return t
}

// term returns the term of entry i, or ok=false if i is compacted or beyond
// the end of the log.
func (l *raftLog) term(i uint64) (uint64, bool) {
	if i == l.snapIndex {
		return l.snapTerm, true
	}
	if i < l.snapIndex || i > l.lastIndex() {
		return 0, false
	}
	return l.entries[i-l.snapIndex-1].Term, true
}

func (l *raftLog) matchTerm(i, t uint64) bool {
	tt, ok := l.term(i)
	return ok && tt == t
}

// isUpToDate implements the election restriction (§5.4.1): a candidate's log
// is at least as up-to-date as ours.
func (l *raftLog) isUpToDate(lastIdx, lastTerm uint64) bool {
	lt := l.lastTerm()
	return lastTerm > lt || (lastTerm == lt && lastIdx >= l.lastIndex())
}

// slice returns entries [lo, hi). lo must be > snapIndex.
func (l *raftLog) slice(lo, hi uint64) []Entry {
	if lo > hi {
		panic(fmt.Sprintf("raft: bad slice [%d,%d)", lo, hi))
	}
	if lo <= l.snapIndex || hi > l.lastIndex()+1 {
		panic(fmt.Sprintf("raft: slice [%d,%d) out of range (snap=%d last=%d)", lo, hi, l.snapIndex, l.lastIndex()))
	}
	return l.entries[lo-l.snapIndex-1 : hi-l.snapIndex-1]
}

// append appends entries whose first index is <= lastIndex+1, truncating any
// existing suffix starting at ents[0].Index. Returns true if a truncation
// happened.
func (l *raftLog) append(ents ...Entry) (truncated bool) {
	if len(ents) == 0 {
		return false
	}
	first := ents[0].Index
	switch {
	case first == l.lastIndex()+1:
		l.entries = append(l.entries, ents...)
	case first <= l.committed:
		panic(fmt.Sprintf("raft: SAFETY: truncating committed entry %d (committed=%d)", first, l.committed))
	case first > l.lastIndex()+1:
		panic(fmt.Sprintf("raft: gap appending %d after %d", first, l.lastIndex()))
	default:
		keep := first - l.snapIndex - 1
		n := make([]Entry, keep, int(keep)+len(ents))
		copy(n, l.entries[:keep])
		l.entries = append(n, ents...)
		truncated = true
	}
	if first < l.unstable {
		l.unstable = first
	}
	return truncated
}

// findConflict returns the index of the first entry in ents that is not in
// the log (either a term mismatch or past the end), or 0 if all are present.
func (l *raftLog) findConflict(ents []Entry) uint64 {
	for _, e := range ents {
		if e.Index <= l.snapIndex {
			continue // compacted entries are committed and therefore match
		}
		if !l.matchTerm(e.Index, e.Term) {
			return e.Index
		}
	}
	return 0
}

// maybeAppend is the follower side of AppendEntries. It returns the index of
// the last new entry and ok=true if the consistency check passed.
func (l *raftLog) maybeAppend(prevIdx, prevTerm, commit uint64, ents []Entry) (lastNew uint64, ok, truncated bool) {
	if !l.matchTerm(prevIdx, prevTerm) {
		return 0, false, false
	}
	lastNew = prevIdx + uint64(len(ents))
	if ci := l.findConflict(ents); ci != 0 {
		truncated = l.append(ents[ci-prevIdx-1:]...)
	}
	l.commitTo(min(commit, lastNew))
	return lastNew, true, truncated
}

func (l *raftLog) commitTo(i uint64) {
	if i <= l.committed {
		return
	}
	if i > l.lastIndex() {
		panic(fmt.Sprintf("raft: commit %d beyond last index %d", i, l.lastIndex()))
	}
	l.committed = i
}

// compact discards entries up to and including i.
func (l *raftLog) compact(i uint64) {
	if i <= l.snapIndex {
		return
	}
	t, ok := l.term(i)
	if !ok {
		panic(fmt.Sprintf("raft: compact %d out of range", i))
	}
	rest := l.entries[i-l.snapIndex:]
	l.entries = append([]Entry(nil), rest...) // release memory
	l.snapIndex, l.snapTerm = i, t
	if l.unstable <= i {
		l.unstable = i + 1
	}
}

// restore resets the log to a snapshot.
func (l *raftLog) restore(s *Snapshot) {
	l.snapIndex, l.snapTerm = s.Index, s.Term
	l.entries = nil
	l.committed = s.Index
	l.unstable = s.Index + 1
}

// firstIndexOfTerm returns the smallest index > snapIndex in the log whose
// term equals that of entry i (used for fast backtracking).
func (l *raftLog) firstIndexOfTerm(i uint64) uint64 {
	t, ok := l.term(i)
	if !ok {
		return i
	}
	for i > l.snapIndex+1 {
		if pt, _ := l.term(i - 1); pt != t {
			break
		}
		i--
	}
	return i
}
