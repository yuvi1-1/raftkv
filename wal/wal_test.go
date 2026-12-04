package wal

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/yuvi1-1/raftkv/raft"
)

func ents(lo, hi, term uint64) []raft.Entry {
	var out []raft.Entry
	for i := lo; i <= hi; i++ {
		out = append(out, raft.Entry{Term: term, Index: i, Data: []byte{byte(i)}})
	}
	return out
}

func open(t *testing.T, dir string) (*WAL, *State) {
	t.Helper()
	fs, err := NewOSFS(dir)
	if err != nil {
		t.Fatal(err)
	}
	w, st, err := Open(fs)
	if err != nil {
		t.Fatal(err)
	}
	return w, st
}

func TestRecoverEntriesAndHardState(t *testing.T) {
	dir := t.TempDir()
	w, _ := open(t, dir)
	hs := raft.HardState{Term: 2, Vote: 1, Commit: 3}
	if err := w.Save(hs, ents(1, 5, 2), true); err != nil {
		t.Fatal(err)
	}
	// Overwrite a conflicting suffix, as a follower does.
	if err := w.Save(raft.HardState{Term: 3, Vote: 2, Commit: 3}, ents(4, 6, 3), true); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	_, st := open(t, dir)
	want := append(ents(1, 3, 2), ents(4, 6, 3)...)
	if !reflect.DeepEqual(st.Entries, want) {
		t.Fatalf("entries = %+v", st.Entries)
	}
	if st.HardState != (raft.HardState{Term: 3, Vote: 2, Commit: 3}) {
		t.Fatalf("hard state = %+v", st.HardState)
	}
}

func TestTornTailIsDiscarded(t *testing.T) {
	dir := t.TempDir()
	w, _ := open(t, dir)
	_ = w.Save(raft.HardState{Term: 1, Commit: 2}, ents(1, 3, 1), true)
	_ = w.Close()
	// Append half a record of garbage to the newest segment.
	matches, _ := filepath.Glob(filepath.Join(dir, "wal-*.log"))
	last := matches[len(matches)-1]
	f, _ := os.OpenFile(last, os.O_APPEND|os.O_WRONLY, 0)
	_, _ = f.Write([]byte{0, 0, 0, 40, 1, 2, 3, 4, 1, 9, 9})
	_ = f.Close()
	_, st := open(t, dir)
	if len(st.Entries) != 3 || st.TornRecords != 1 {
		t.Fatalf("entries=%d torn=%d", len(st.Entries), st.TornRecords)
	}
}

func TestCorruptRecordStopsReplay(t *testing.T) {
	dir := t.TempDir()
	w, _ := open(t, dir)
	_ = w.Save(raft.HardState{Term: 1}, ents(1, 3, 1), true)
	_ = w.Close()
	matches, _ := filepath.Glob(filepath.Join(dir, "wal-*.log"))
	b, _ := os.ReadFile(matches[len(matches)-1])
	b[len(b)-3] ^= 0xff // flip a byte in the last record
	_ = os.WriteFile(matches[len(matches)-1], b, 0o644)
	_, st := open(t, dir)
	if st.TornRecords != 1 {
		t.Fatalf("checksum did not catch corruption (torn=%d)", st.TornRecords)
	}
}

func TestSnapshotCompactionKeepsTail(t *testing.T) {
	dir := t.TempDir()
	w, _ := open(t, dir)
	_ = w.Save(raft.HardState{Term: 1, Commit: 10}, ents(1, 10, 1), true)
	snap := &raft.Snapshot{Index: 7, Term: 1, Conf: raft.ConfState{Voters: []uint64{1}}, Data: []byte("img")}
	if err := w.SaveSnapshot(snap, ents(8, 10, 1), raft.HardState{Term: 1, Commit: 10}); err != nil {
		t.Fatal(err)
	}
	_ = w.Save(raft.HardState{Term: 1, Commit: 11}, ents(11, 11, 1), true)
	_ = w.Close()
	_, st := open(t, dir)
	if st.Snapshot == nil || st.Snapshot.Index != 7 || string(st.Snapshot.Data) != "img" {
		t.Fatalf("snapshot = %+v", st.Snapshot)
	}
	if !reflect.DeepEqual(st.Entries, ents(8, 11, 1)) {
		t.Fatalf("entries = %+v", st.Entries)
	}
	if _, err := os.Stat(filepath.Join(dir, segName(1))); !os.IsNotExist(err) {
		t.Fatalf("pre-snapshot segment not removed (err=%v)", err)
	}
}

func TestInstalledSnapshotDropsDivergentLog(t *testing.T) {
	dir := t.TempDir()
	w, _ := open(t, dir)
	_ = w.Save(raft.HardState{Term: 1, Commit: 2}, ents(1, 6, 1), true)
	// A leader sends a snapshot at index 5, term 3: our entry 5 has term 1,
	// so the whole log is replaced.
	snap := &raft.Snapshot{Index: 5, Term: 3, Data: []byte("x")}
	_ = w.SaveSnapshot(snap, nil, raft.HardState{Term: 3, Commit: 5})
	_ = w.Save(raft.HardState{Term: 3, Commit: 5}, ents(6, 7, 3), true)
	_ = w.Close()
	_, st := open(t, dir)
	if !reflect.DeepEqual(st.Entries, ents(6, 7, 3)) {
		t.Fatalf("entries = %+v", st.Entries)
	}
}
