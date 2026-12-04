// Package shardkv partitions the key space into NShards shards spread over
// several Raft groups, and moves shards between groups without breaking
// linearizability or exactly-once semantics.
//
// Protocol (per shard s, when configuration N moves s from group A to B):
//
//  1. A applies Config N through its log: s is frozen (kept as an immutable
//     copy keyed (N, s)) and A stops serving it. Any later client op on s at
//     A gets WrongGroup.
//  2. B applies Config N through its log: s becomes Pulling. B serves
//     nothing for s yet and will not advance to N+1 until s is installed.
//  3. B's leader fetches the frozen copy (N, s) from any replica of A that
//     has applied N — the copy is identical on all of them.
//  4. B proposes Install(N, s, data, sessions); once applied, s is Serving.
//     Client sessions move with the shard, so a write retried at B after it
//     executed at A is answered from the cache, not re-executed.
//  5. B's leader asks A to delete (N, s); A deletes it through its log; B
//     then clears its GC marker.
//
// Configurations themselves come from a controller (any linearizable
// store; in the real cluster an ordinary raftkv group, keys cfg/<N> created
// with compare-and-swap so exactly one config N ever exists).
package shardkv

import (
	"fmt"
	"hash/fnv"
	"sort"

	"github.com/yuvi1-1/raftkv/raft"
)

// NShards is the number of shards.
const NShards = 8

// Shard maps a key to its shard.
func Shard(key string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % NShards)
}

// Config is one numbered assignment of shards to groups.
type Config struct {
	Num    uint64
	Shards [NShards]uint64     // shard -> gid (0 = unassigned)
	Groups map[uint64][]uint64 // gid -> server IDs
}

// Clone deep-copies c.
func (c Config) Clone() Config {
	n := Config{Num: c.Num, Shards: c.Shards, Groups: map[uint64][]uint64{}}
	for g, s := range c.Groups {
		n.Groups[g] = append([]uint64(nil), s...)
	}
	return n
}

// GIDs returns the group IDs in c, sorted.
func (c Config) GIDs() []uint64 {
	out := make([]uint64, 0, len(c.Groups))
	for g := range c.Groups {
		out = append(out, g)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (c Config) String() string { return fmt.Sprintf("cfg#%d%v", c.Num, c.Shards) }

// Encode serializes c deterministically.
func (c Config) Encode() []byte {
	e := &raft.Encoder{}
	c.encode(e)
	return e.B
}

func (c Config) encode(e *raft.Encoder) {
	e.U64(c.Num)
	for _, g := range c.Shards {
		e.U64(g)
	}
	gids := c.GIDs()
	e.U64(uint64(len(gids)))
	for _, g := range gids {
		e.U64(g)
		e.U64(uint64(len(c.Groups[g])))
		for _, s := range c.Groups[g] {
			e.U64(s)
		}
	}
}

// DecodeConfig parses Encode output.
func DecodeConfig(b []byte) (Config, error) {
	d := &raft.Decoder{B: b}
	c := decodeConfig(d)
	return c, d.Err
}

func decodeConfig(d *raft.Decoder) Config {
	c := Config{Num: d.U64(), Groups: map[uint64][]uint64{}}
	for i := range c.Shards {
		c.Shards[i] = d.U64()
	}
	n := d.U64()
	for i := uint64(0); i < n && d.Err == nil; i++ {
		g := d.U64()
		m := d.U64()
		var srv []uint64
		for j := uint64(0); j < m && d.Err == nil; j++ {
			srv = append(srv, d.U64())
		}
		c.Groups[g] = srv
	}
	return c
}

// Next returns the configuration after prev with the given groups,
// rebalanced so shard counts differ by at most one while moving as few
// shards as possible. Deterministic.
func Next(prev Config, groups map[uint64][]uint64) Config {
	c := Config{Num: prev.Num + 1, Shards: prev.Shards, Groups: map[uint64][]uint64{}}
	for g, s := range groups {
		c.Groups[g] = append([]uint64(nil), s...)
	}
	gids := c.GIDs()
	if len(gids) == 0 {
		c.Shards = [NShards]uint64{}
		return c
	}
	owned := map[uint64][]int{}
	var free []int
	for s, g := range c.Shards {
		if _, ok := c.Groups[g]; ok {
			owned[g] = append(owned[g], s)
		} else {
			free = append(free, s)
		}
	}
	lo := NShards / len(gids)
	extra := NShards % len(gids)
	// Groups with the most shards keep the "+1" slots.
	order := append([]uint64(nil), gids...)
	sort.SliceStable(order, func(i, j int) bool { return len(owned[order[i]]) > len(owned[order[j]]) })
	target := map[uint64]int{}
	for i, g := range order {
		target[g] = lo
		if i < extra {
			target[g]++
		}
	}
	for _, g := range order {
		for len(owned[g]) > target[g] {
			n := len(owned[g])
			free = append(free, owned[g][n-1])
			owned[g] = owned[g][:n-1]
		}
	}
	sort.Ints(free)
	for _, g := range gids {
		for len(owned[g]) < target[g] && len(free) > 0 {
			owned[g] = append(owned[g], free[0])
			free = free[1:]
		}
	}
	for g, ss := range owned {
		for _, s := range ss {
			c.Shards[s] = g
		}
	}
	return c
}
