package shardkv

import (
	"testing"

	"github.com/yuvi1-1/raftkv/kv"
)

func counts(c Config) map[uint64]int {
	m := map[uint64]int{}
	for _, g := range c.Shards {
		m[g]++
	}
	return m
}

func TestNextBalancesAndMovesLittle(t *testing.T) {
	c := Next(Config{}, map[uint64][]uint64{1: {1}})
	if counts(c)[1] != NShards {
		t.Fatalf("single group should own everything: %v", c.Shards)
	}
	c2 := Next(c, map[uint64][]uint64{1: {1}, 2: {2}, 3: {3}})
	cs := counts(c2)
	for g := uint64(1); g <= 3; g++ {
		if cs[g] < NShards/3 || cs[g] > NShards/3+1 {
			t.Fatalf("unbalanced: %v", cs)
		}
	}
	moved := 0
	for s := range c2.Shards {
		if c.Shards[s] != c2.Shards[s] {
			moved++
		}
	}
	if moved != NShards-cs[1] {
		t.Fatalf("moved %d shards, want %d", moved, NShards-cs[1])
	}
	c3 := Next(c2, map[uint64][]uint64{1: {1}, 3: {3}}) // group 2 leaves
	for s, g := range c3.Shards {
		if g == 2 {
			t.Fatalf("shard %d still on departed group", s)
		}
		if c2.Shards[s] != 2 && c2.Shards[s] != g {
			t.Fatalf("shard %d moved needlessly", s)
		}
	}
	if d, err := DecodeConfig(c3.Encode()); err != nil || d.Num != c3.Num || d.Shards != c3.Shards || len(d.Groups) != 2 {
		t.Fatalf("config round trip: %+v %v", d, err)
	}
}

func TestHandoff(t *testing.T) {
	a, b := New(1), New(2)
	c1 := Next(Config{}, map[uint64][]uint64{1: {1}})
	c2 := Next(c1, map[uint64][]uint64{1: {1}, 2: {2}})
	idx := uint64(0)
	apply := func(m *Machine, d []byte) kv.Result { idx++; r, _ := m.Apply(idx, d); return r }
	apply(a, EncodeConfig(c1))
	apply(b, EncodeConfig(c1))
	// Find a key whose shard moves to group 2.
	key := ""
	for i := 0; key == ""; i++ {
		k := string(rune('a'+i%26)) + string(rune('a'+i/26))
		if c2.Shards[Shard(k)] == 2 {
			key = k
		}
	}
	put := a.Encode(kv.Command{ClientID: 9, Seq: 1, Op: kv.OpPut, Key: key, Value: []byte("v")})
	if r := apply(a, put); r.WrongGroup {
		t.Fatal("group 1 should serve the key in config 1")
	}
	apply(a, EncodeConfig(c2))
	apply(b, EncodeConfig(c2))
	if r := apply(a, put); !r.WrongGroup {
		t.Fatal("old owner still serving after hand-off")
	}
	if r := b.Get(key); !r.WrongGroup {
		t.Fatal("new owner serving before the data arrived")
	}
	k := Key{Num: c2.Num, Shard: Shard(key)}
	data, ok := a.HandleFetch(k)
	if !ok {
		t.Fatal("frozen copy missing")
	}
	apply(b, EncodeInstall(k, data))
	if r := b.Get(key); string(r.Value) != "v" {
		t.Fatalf("moved value = %+v", r)
	}
	// The write is retried at the new owner: answered from the moved session.
	if r := apply(b, put); !r.Duplicate {
		t.Fatal("retried write re-executed after the move")
	}
	if len(b.GCPending()) != 1 {
		t.Fatal("no GC obligation recorded")
	}
	var proposed []byte
	if a.HandleDelete(k, true, func(d []byte) { proposed = d }) || proposed == nil {
		t.Fatal("delete should be proposed first")
	}
	apply(a, proposed)
	if !a.HandleDelete(k, true, nil) {
		t.Fatal("frozen copy not deleted")
	}
	snap := b.Snapshot()
	r := New(2)
	if err := r.Restore(snap); err != nil || string(r.Snapshot()) != string(snap) {
		t.Fatalf("snapshot round trip: %v", err)
	}
}
