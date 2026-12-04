package kv

import (
	"bytes"
	"testing"
)

func TestRetriedCommandAppliesOnce(t *testing.T) {
	s := New(0)
	execs := 0
	s.OnExecute = func(_, _, _ uint64) { execs++ }
	put := Command{ClientID: 7, Seq: 1, Op: OpPut, Key: "k", Value: []byte("v1")}.Encode()
	if _, r, _ := s.Apply(1, put); r.Duplicate {
		t.Fatal("first apply marked duplicate")
	}
	// The client timed out and retried; the retry was committed again.
	_, r, _ := s.Apply(2, put)
	if !r.Duplicate || execs != 1 {
		t.Fatalf("retry executed again (dup=%v execs=%d)", r.Duplicate, execs)
	}
	// A CAS retried after its first execution must report the original result.
	cas := Command{ClientID: 7, Seq: 2, Op: OpCAS, Key: "k", Expected: []byte("v1"), Value: []byte("v2")}.Encode()
	_, r1, _ := s.Apply(3, cas)
	_, r2, _ := s.Apply(4, cas)
	if !r1.OK || !r2.OK || !r2.Duplicate {
		t.Fatalf("cas first=%+v retry=%+v", r1, r2)
	}
	if v, _ := s.Get("k"); string(v) != "v2" {
		t.Fatalf("k = %q", v)
	}
}

func TestCASSemantics(t *testing.T) {
	s := New(0)
	apply := func(i uint64, c Command) Result { _, r, _ := s.Apply(i, c.Encode()); return r }
	if r := apply(1, Command{ClientID: 1, Seq: 1, Op: OpCAS, Key: "a", ExpectAbsent: true, Value: []byte("1")}); !r.OK {
		t.Fatal("create-if-absent failed")
	}
	if r := apply(2, Command{ClientID: 1, Seq: 2, Op: OpCAS, Key: "a", ExpectAbsent: true, Value: []byte("2")}); r.OK {
		t.Fatal("create-if-absent succeeded on existing key")
	}
	if r := apply(3, Command{ClientID: 1, Seq: 3, Op: OpCAS, Key: "a", Expected: []byte("x"), Value: []byte("2")}); r.OK || string(r.Value) != "1" {
		t.Fatalf("mismatched CAS = %+v", r)
	}
	if r := apply(4, Command{ClientID: 1, Seq: 4, Op: OpDelete, Key: "a"}); !r.Found {
		t.Fatal("delete did not find key")
	}
}

func TestSnapshotRestore(t *testing.T) {
	a := New(0)
	for i := uint64(1); i <= 20; i++ {
		a.Apply(i, Command{ClientID: i % 3, Seq: i, Op: OpPut, Key: string(rune('a' + i%5)), Value: []byte{byte(i)}}.Encode())
	}
	b := New(0)
	if err := b.Restore(a.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(a.Snapshot(), b.Snapshot()) || b.Applied() != 20 {
		t.Fatal("restored state differs")
	}
	// Sessions survive the snapshot: a retry after restore is still a duplicate.
	_, r, _ := b.Apply(21, Command{ClientID: 20 % 3, Seq: 20, Op: OpPut, Key: "z"}.Encode())
	if !r.Duplicate {
		t.Fatal("session lost across snapshot")
	}
}
