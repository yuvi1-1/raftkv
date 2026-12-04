package sim

import (
	"github.com/yuvi1-1/raftkv/raft"
	"github.com/yuvi1-1/raftkv/shardkv"
)

// ------------------------------------------------------------- controller

// newConfig appends the next configuration for the given groups.
func (w *world) newConfig(groups map[uint64][]uint64) {
	prev := w.ctrl[len(w.ctrl)-1]
	next := shardkv.Next(prev, groups)
	moves := 0
	for s := range next.Shards {
		if prev.Shards[s] != 0 && prev.Shards[s] != next.Shards[s] {
			moves++
		}
	}
	w.ctrl = append(w.ctrl, next)
	w.res.ShardConfigs++
	w.res.ShardMoves += moves
	w.k.tracef("controller: %v (groups %v, %d shard moves)", next, next.GIDs(), moves)
}

// reshard makes a group join or leave, forcing shards to move.
func (w *world) reshard() {
	latest := w.ctrl[len(w.ctrl)-1]
	groups := map[uint64][]uint64{}
	for g, s := range latest.Groups {
		groups[g] = s
	}
	members := latest.GIDs()
	var outside []uint64
	for _, c := range w.groups {
		if _, ok := groups[c.gid]; !ok {
			outside = append(outside, c.gid)
		}
	}
	if len(outside) > 0 && (len(members) == 1 || w.k.chance(0.5)) {
		g := outside[w.k.rng.IntN(len(outside))]
		groups[g] = w.groups[g-1].ids[:w.opts.Nodes]
	} else if len(members) > 1 {
		delete(groups, members[w.k.rng.IntN(len(members))])
	} else {
		return
	}
	w.newConfig(groups)
}

// checkShardsSettled: after the quiet period every group has applied the
// latest configuration, pulled every shard it gained and garbage-collected
// every shard it gave away.
func (w *world) checkShardsSettled() {
	latest := w.ctrl[len(w.ctrl)-1].Num
	for _, c := range w.groups {
		l := c.leader()
		if l == nil {
			w.violate("SHARD LIVENESS: g%d has no leader at end", c.gid)
			continue
		}
		m := l.sm
		switch {
		case m.Config().Num != latest:
			w.violate("SHARD LIVENESS: g%d at config %d, latest is %d", c.gid, m.Config().Num, latest)
		case len(m.Pulling()) > 0:
			w.violate("SHARD LIVENESS: g%d still pulling shards %v in config %d", c.gid, m.Pulling(), latest)
		case len(m.GCPending()) > 0:
			w.violate("SHARD GC: g%d still has %d hand-offs not garbage-collected", c.gid, len(m.GCPending()))
		}
	}
}

// ------------------------------------------------------------------- env

// simEnv implements shardkv.Env for one node incarnation. Every RPC goes
// over the simulated network (latency, loss) and every callback runs as an
// event on the calling node, or never if it crashed meanwhile; a timeout
// guarantees the driver always hears back.
type simEnv struct {
	n   *node
	gen int
}

func (e *simEnv) IsLeader() bool {
	return e.n.up && e.n.gen == e.gen && e.n.r.State() == raft.StateLeader
}

func (e *simEnv) Propose(data []byte) {
	if e.IsLeader() {
		_ = e.n.h.ProposeInternal(data)
		e.n.process()
	}
}

const rpcTimeout = 200 * Millisecond

// call runs handler on target (nil = the controller oracle) after a network
// delay and delivers its result back to e.n.
func (e *simEnv) call(target *node, handler func() interface{}, cb func(interface{}, bool)) {
	k := e.n.c.k
	n, gen := e.n, e.gen
	done := false
	finish := func(r interface{}, ok bool) {
		if done {
			return
		}
		done = true
		n.whenRunnable(gen, func() { cb(r, ok) })
	}
	k.after(rpcTimeout, func() { finish(nil, false) })
	drop := n.c.net.dropRate
	if target != nil {
		drop = max(drop, target.c.net.dropRate)
	}
	if k.chance(drop) {
		return
	}
	k.after(k.between(Millisecond, 5*Millisecond), func() {
		run := func() {
			r := handler()
			k.after(k.between(Millisecond, 5*Millisecond), func() { finish(r, true) })
		}
		if target == nil {
			run()
			return
		}
		target.whenRunnable(target.gen, run)
	})
}

func (e *simEnv) QueryConfig(num uint64, cb func(shardkv.Config, bool)) {
	w := e.n.c.w
	e.call(nil, func() interface{} {
		if num < uint64(len(w.ctrl)) {
			return w.ctrl[num].Clone()
		}
		return nil
	}, func(r interface{}, ok bool) {
		if c, isCfg := r.(shardkv.Config); ok && isCfg {
			cb(c, true)
			return
		}
		cb(shardkv.Config{}, false)
	})
}

func (e *simEnv) target(gid uint64, servers []uint64) *node {
	w := e.n.c.w
	if gid == 0 || int(gid) > len(w.groups) || len(servers) == 0 {
		return nil
	}
	return w.groups[gid-1].nodes[servers[w.k.rng.IntN(len(servers))]]
}

type fetchResp struct {
	data []byte
	ok   bool
}

func (e *simEnv) Fetch(gid uint64, servers []uint64, k shardkv.Key, cb func([]byte, bool)) {
	t := e.target(gid, servers)
	if t == nil {
		e.n.c.k.after(rpcTimeout, func() { e.n.whenRunnable(e.gen, func() { cb(nil, false) }) })
		return
	}
	e.call(t, func() interface{} {
		d, ok := t.sm.HandleFetch(k)
		return fetchResp{d, ok}
	}, func(r interface{}, ok bool) {
		fr, _ := r.(fetchResp)
		cb(fr.data, ok && fr.ok)
	})
}

func (e *simEnv) Delete(gid uint64, servers []uint64, k shardkv.Key, cb func(bool)) {
	t := e.target(gid, servers)
	if t == nil {
		e.n.c.k.after(rpcTimeout, func() { e.n.whenRunnable(e.gen, func() { cb(false) }) })
		return
	}
	e.call(t, func() interface{} {
		done := t.sm.HandleDelete(k, t.r.State() == raft.StateLeader, func(d []byte) { _ = t.h.ProposeInternal(d) })
		t.process()
		return done
	}, func(r interface{}, ok bool) {
		d, _ := r.(bool)
		cb(ok && d)
	})
}
