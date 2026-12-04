package sim

import (
	"fmt"
	"runtime/debug"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/yuvi1-1/raftkv/host"
	"github.com/yuvi1-1/raftkv/lin"
	"github.com/yuvi1-1/raftkv/raft"
	"github.com/yuvi1-1/raftkv/shardkv"
)

const tickInterval = 10 * Millisecond

// Result summarizes a run.
type Result struct {
	Seed       int64
	Events     int
	TraceHash  uint64
	Violations []string

	Elections      int // distinct (group, term) pairs that had a leader
	Ops            int // completed client ops
	PendingOps     int // ops unfinished at the end
	Duplicates     int // retried commands answered from the session cache
	Snapshots      int // snapshots installed from a leader (InstallSnapshot)
	Compactions    int
	Crashes        int
	ConfChanges    int
	MaxLogLen      uint64
	TornRecords    int
	ShardConfigs   int // sharded: configurations created by the controller
	ShardMoves     int // sharded: shard hand-offs between groups
	Linearizable   porcupine.CheckResult
	History        *lin.History
	FinalCommitted uint64
}

// Failed reports whether any invariant was violated.
func (r *Result) Failed() bool { return len(r.Violations) > 0 }

// world is everything shared by the Raft groups of one run: the kernel,
// clients, the history, and (sharded) the configuration controller.
type world struct {
	k       *kernel
	opts    Options
	res     *Result
	hist    *lin.History
	groups  []*cluster // groups[gid-1]
	cls     []*client
	exec    map[[2]uint64][2]uint64 // (client, seq) -> (gid, index) where it executed
	sharded bool
	// ctrl[n] is configuration n. The controller is modelled as a
	// linearizable oracle reached over the network; the real deployment
	// uses an ordinary raftkv group with compare-and-swap.
	ctrl []shardkv.Config

	stopClientsAt Time
	settleAt      Time
	violations    []string
}

// cluster is one Raft group.
type cluster struct {
	w     *world
	gid   uint64
	k     *kernel
	opts  Options
	res   *Result
	net   *network
	nodes map[uint64]*node
	ids   []uint64 // all node IDs, sorted
	chk   *checker
}

func (w *world) violate(format string, args ...interface{}) {
	msg := fmt.Sprintf("t=%.3fms ", float64(w.k.now)/float64(Millisecond)) + fmt.Sprintf(format, args...)
	w.k.tracef("VIOLATION: %s", msg)
	if len(w.violations) < 20 {
		w.violations = append(w.violations, msg)
	}
}

// Run executes one simulation.
func Run(opts Options) (res *Result) {
	res = &Result{Seed: opts.Seed}
	defer func() {
		if p := recover(); p != nil {
			res.Violations = append(res.Violations, fmt.Sprintf("panic: %v\n%s", p, debug.Stack()))
		}
	}()
	if opts.Keys <= 0 {
		opts.Keys = 4
	}
	k := newKernel(opts.Seed, opts.Trace)
	w := &world{k: k, opts: opts, res: res, hist: &lin.History{}, exec: map[[2]uint64][2]uint64{},
		sharded: opts.Groups > 1, settleAt: opts.Duration, stopClientsAt: opts.Duration + opts.Settle/2}
	res.History = w.hist
	ngroups := max(1, opts.Groups)

	initial := raft.ConfState{}
	for i := 1; i <= opts.Nodes; i++ {
		initial.Voters = append(initial.Voters, uint64(i))
	}
	for g := 1; g <= ngroups; g++ {
		c := &cluster{w: w, gid: uint64(g), k: k, opts: opts, res: res, nodes: map[uint64]*node{}}
		c.net = newNetwork(c)
		c.chk = newChecker(c)
		for i := 1; i <= opts.Nodes+opts.Spares; i++ {
			id := uint64(i)
			n := &node{id: id, c: c, disk: newDisk(k, opts.TornWrites)}
			if i <= opts.Nodes {
				n.initialConf = initial.Clone()
			}
			c.nodes[id] = n
			c.ids = append(c.ids, id)
		}
		w.groups = append(w.groups, c)
	}
	if w.sharded {
		w.ctrl = []shardkv.Config{{Groups: map[uint64][]uint64{}}}
		groups := map[uint64][]uint64{}
		for g := 1; g <= max(1, opts.InitialGroups); g++ {
			groups[uint64(g)] = initial.Voters
		}
		w.newConfig(groups)
	}
	for _, c := range w.groups {
		for _, id := range initial.Voters {
			c.nodes[id].start()
		}
	}
	for i := 0; i < opts.Clients; i++ {
		cl := &client{w: w, id: uint64(i + 1), idx: i}
		w.cls = append(w.cls, cl)
		k.after(k.between(0, 50*Millisecond), cl.next)
	}
	k.after(k.between(100*Millisecond, 400*Millisecond), w.nemesis)
	k.at(w.settleAt, w.settle)

	end := opts.Duration + opts.Settle
	for k.step(end) {
		if k.events%4096 == 0 {
			for _, c := range w.groups {
				c.chk.checkLogMatching()
			}
		}
	}
	for _, c := range w.groups {
		c.chk.checkLogMatching()
	}
	w.finish()
	res.Events = k.events
	res.TraceHash = k.hash
	return res
}

func (w *world) onExecute(gid, client, seq, index uint64) {
	key := [2]uint64{client, seq}
	at := [2]uint64{gid, index}
	if prev, ok := w.exec[key]; ok && prev != at {
		w.violate("EXACTLY-ONCE: command c%d#%d executed at g%d/index %d and again at g%d/index %d",
			client, seq, prev[0], prev[1], gid, index)
		return
	}
	w.exec[key] = at
}

// ------------------------------------------------------------------ nemesis

func (w *world) nemesis() {
	if w.k.now >= w.settleAt {
		return
	}
	c := w.groups[0]
	if w.sharded {
		c = w.groups[w.k.rng.IntN(len(w.groups))]
	}
	o := w.opts
	type action struct {
		w  int
		fn func()
	}
	var acts []action
	if o.Partitions {
		acts = append(acts, action{3, c.randomPartition}, action{2, c.isolateOne}, action{4, c.heal})
	}
	if o.Crashes {
		acts = append(acts, action{3, c.crashOne})
	}
	if o.Pauses {
		acts = append(acts, action{2, c.pauseOne})
	}
	if o.Drops {
		acts = append(acts, action{2, func() {
			c.net.dropRate = []float64{0, 0, 0.05, 0.2, 0.4}[c.k.rng.IntN(5)]
			c.k.tracef("nemesis: g%d drop rate %.2f", c.gid, c.net.dropRate)
		}})
	}
	if o.Membership {
		acts = append(acts, action{3, c.changeMembership})
	}
	if w.sharded {
		acts = append(acts, action{4, w.reshard})
	}
	total := 0
	for _, a := range acts {
		total += a.w
	}
	if total > 0 {
		x := w.k.rng.IntN(total)
		for _, a := range acts {
			if x < a.w {
				a.fn()
				break
			}
			x -= a.w
		}
	}
	if o.FastCrashes {
		w.k.after(w.k.between(2*Millisecond, 40*Millisecond), w.nemesis)
		return
	}
	w.k.after(w.k.between(50*Millisecond, 600*Millisecond), w.nemesis)
}
func (c *cluster) upIDs() []uint64 {
	var out []uint64
	for _, id := range c.ids {
		if c.nodes[id].up {
			out = append(out, id)
		}
	}
	return out
}

func (c *cluster) randomPartition() {
	groups := map[uint64]int{}
	for _, id := range c.ids {
		groups[id] = c.k.rng.IntN(2)
	}
	c.net.setGroups(groups)
	c.k.tracef("nemesis: partition %v", c.net.describe())
}

func (c *cluster) isolateOne() {
	groups := map[uint64]int{}
	victim := c.ids[c.k.rng.IntN(len(c.ids))]
	// Prefer isolating the leader: that is where the interesting bugs are.
	if l := c.leader(); l != nil && c.k.chance(0.6) {
		victim = l.id
	}
	for _, id := range c.ids {
		if id == victim {
			groups[id] = 1
		}
	}
	c.net.setGroups(groups)
	c.k.tracef("nemesis: isolate n%d", victim)
}

func (c *cluster) heal() {
	c.net.setGroups(nil)
	c.k.tracef("nemesis: heal")
}

func (c *cluster) crashOne() {
	up := c.upIDs()
	if len(up) == 0 {
		return
	}
	victim := c.nodes[up[c.k.rng.IntN(len(up))]]
	if l := c.leader(); l != nil && c.k.chance(0.3) {
		victim = l
	}
	victim.crash()
	gen := victim.gen
	delay := c.k.between(20*Millisecond, 1500*Millisecond)
	if c.opts.FastCrashes {
		delay = c.k.between(Millisecond, 30*Millisecond)
	}
	c.k.after(delay, func() {
		if !victim.up && victim.gen == gen {
			victim.start()
		}
	})
}

func (c *cluster) pauseOne() {
	up := c.upIDs()
	if len(up) == 0 {
		return
	}
	victim := c.nodes[up[c.k.rng.IntN(len(up))]]
	if l := c.leader(); l != nil && c.k.chance(0.5) {
		victim = l
	}
	d := c.k.between(50*Millisecond, 800*Millisecond)
	victim.pausedUntil = max(victim.pausedUntil, c.k.now+d)
	c.k.tracef("nemesis: pause n%d for %.0fms", victim.id, float64(d)/float64(Millisecond))
}

func (c *cluster) changeMembership() {
	l := c.leader()
	if l == nil {
		return
	}
	conf := l.r.Conf()
	var cc raft.ConfChange
	add := len(conf.Voters) < 3 || (len(conf.Voters) < 5 && c.k.chance(0.5))
	if add {
		var cand []uint64
		for _, id := range c.ids {
			if !conf.Contains(id) {
				cand = append(cand, id)
			}
		}
		if len(cand) == 0 {
			return
		}
		cc = raft.ConfChange{Type: raft.ConfAddNode, NodeID: cand[c.k.rng.IntN(len(cand))]}
		if n := c.nodes[cc.NodeID]; !n.up {
			n.start()
		}
	} else {
		cc = raft.ConfChange{Type: raft.ConfRemoveNode, NodeID: conf.Voters[c.k.rng.IntN(len(conf.Voters))]}
	}
	if err := l.h.ChangeMembership(cc); err != nil {
		c.k.tracef("nemesis: conf change %v n%d rejected: %v", cc.Type, cc.NodeID, err)
		return
	}
	c.res.ConfChanges++
	c.k.tracef("nemesis: n%d proposes conf change %v n%d", l.id, cc.Type, cc.NodeID)
	l.process()
}

// leader returns the live leader with the highest term, if any.
func (c *cluster) leader() *node {
	var best *node
	for _, id := range c.ids {
		n := c.nodes[id]
		if n.up && n.r.State() == raft.StateLeader && (best == nil || n.r.Term() > best.r.Term()) {
			best = n
		}
	}
	return best
}

// settle ends fault injection: heal the network, resume and restart nodes.
func (w *world) settle() {
	w.k.tracef("settle: healing everything")
	for _, c := range w.groups {
		c.net.setGroups(nil)
		c.net.dropRate = 0
		for _, id := range c.ids {
			n := c.nodes[id]
			n.pausedUntil = 0
			if !n.up && n.everStarted {
				n.start()
			}
		}
	}
}

// finish runs end-of-run checks.
func (w *world) finish() {
	o := w.opts
	for _, c := range w.groups {
		for _, id := range c.ids {
			c.nodes[id].collectStats()
		}
	}
	for _, cl := range w.cls {
		if cl.cur != nil {
			w.res.PendingOps++
			cl.abandon()
		}
	}
	if o.CheckLiveness {
		if w.res.PendingOps > 0 {
			w.violate("liveness: %d client ops still pending after %v of quiet", w.res.PendingOps, time.Duration(o.Settle)*time.Microsecond)
		}
		for _, c := range w.groups {
			c.chk.checkConvergence()
		}
		if w.sharded {
			w.checkShardsSettled()
		}
	}
	if o.CheckLinearizability && w.hist.Len() > 0 {
		w.res.Linearizable = w.hist.Check(30*time.Second, nil)
		if w.res.Linearizable == porcupine.Illegal {
			w.violate("linearizability: Porcupine rejected the history of %d ops", w.hist.Len())
		}
	}
	for _, c := range w.groups {
		w.res.Elections += len(c.chk.leaders)
		w.res.FinalCommitted += uint64(len(c.chk.committed))
		w.res.Violations = append(w.res.Violations, c.chk.violations...)
	}
	w.res.Violations = append(w.res.Violations, w.violations...)
}

// -------------------------------------------------------------------- node

// node is a simulated server: a host.Host on a simulated disk, plus the
// bookkeeping the simulator needs (up/down, pauses, clock drift).
type node struct {
	id          uint64
	c           *cluster
	disk        *Disk
	h           *host.Host
	r           *raft.Raft // == h.R, cached for the checkers
	initialConf raft.ConfState

	up          bool
	everStarted bool
	gen         int
	pausedUntil Time
	drift       float64

	wasLeader   bool
	leaderTerm  uint64
	lastApplied uint64

	// sharded mode
	sm    *shardkv.Machine
	drv   *shardkv.Driver
	ticks int
}

func (n *node) start() {
	c := n.c
	n.gen++
	gen := n.gen
	var sm host.StateMachine
	n.sm, n.drv = nil, nil
	if c.w.sharded {
		n.sm = shardkv.New(c.gid)
		n.sm.Bugs = c.opts.ShardBugs
		n.sm.OnExecute = func(client, seq, index uint64) { c.w.onExecute(c.gid, client, seq, index) }
		n.drv = shardkv.NewDriver(n.sm, &simEnv{n: n, gen: gen})
		sm = n.sm
	}
	h, err := host.Open(host.Config{
		SM: sm,
		ID: n.id, FS: n.disk, InitialConf: n.initialConf,
		Raft: raft.Config{
			ElectionTick: 10, HeartbeatTick: 2,
			MaxMsgEntries: c.opts.MaxMsgEntries, MaxInflight: c.opts.MaxInflight,
			PreVote: c.opts.PreVote, CheckQuorum: c.opts.CheckQuorum,
			Rand: func(x int) int { return c.k.rng.IntN(x) },
		},
		SnapshotEvery: c.opts.SnapshotEvery,
		Bugs:          c.opts.Bugs,
		Send: func(msgs []raft.Message) {
			for _, m := range msgs {
				c.net.send(m)
			}
		},
		Reply: func(tok any, rp host.Reply) {
			req := tok.(*request)
			c.k.after(c.k.between(Millisecond, 5*Millisecond), func() { req.cl.onReply(req, rp) })
		},
		OnReady:   func(rd raft.Ready) { c.chk.onReady(n, rd) },
		OnApply:   func(e raft.Entry) { n.onApply(e) },
		OnExecute: func(client, seq, index uint64) { c.w.onExecute(c.gid, client, seq, index) },
		OnSnapshot: func(s *raft.Snapshot) {
			n.lastApplied = s.Index
			c.k.tracef("n%d: installed snapshot (%d,%d)", n.id, s.Index, s.Term)
		},
	})
	if err != nil {
		c.chk.violate("n%d: recovery failed: %v", n.id, err)
		return
	}
	c.res.TornRecords += h.TornRecords
	n.h, n.r = h, h.R
	n.lastApplied = n.r.Applied()
	n.up, n.everStarted = true, true
	n.pausedUntil = 0
	n.wasLeader = false
	n.drift = 1 + (c.k.rng.Float64()-0.5)*0.1 // ±5% clock rate
	c.k.tracef("n%d: start (term=%d commit=%d last=%d snap=%d torn=%d)", n.id, n.r.Term(),
		n.r.Committed(), n.r.LastIndex(), n.r.SnapIndex(), h.TornRecords)
	c.k.after(c.k.between(0, tickInterval), func() { n.tick(gen) })
	n.process()
}

func (n *node) crash() {
	c := n.c
	c.res.Crashes++
	c.k.tracef("n%d: CRASH", n.id)
	n.collectStats()
	n.up = false
	n.gen++
	n.disk.Crash()
	// Requests in flight are simply lost; clients time out.
	n.h, n.r = nil, nil
}

func (n *node) collectStats() {
	if n.h == nil {
		return
	}
	n.c.res.Snapshots += n.h.Installed
	n.c.res.Compactions += n.h.Compactions
	n.c.res.Duplicates += n.h.Duplicates
}

// whenRunnable runs fn now, or when the node resumes from a pause. It is a
// no-op if the node is down or restarted since gen.
func (n *node) whenRunnable(gen int, fn func()) {
	if !n.up || n.gen != gen {
		return
	}
	if n.pausedUntil > n.c.k.now {
		n.c.k.at(n.pausedUntil, func() { n.whenRunnable(gen, fn) })
		return
	}
	fn()
}

func (n *node) tick(gen int) {
	n.whenRunnable(gen, func() {
		n.h.Tick()
		n.ticks++
		if n.drv != nil && n.ticks%5 == 0 {
			n.drv.Poll()
		}
		n.process()
		n.c.k.after(Time(float64(tickInterval)*n.drift), func() { n.tick(gen) })
	})
}

func (n *node) receive(m raft.Message) {
	n.c.k.mix(uint64(m.Type), m.From, m.To, m.Term, m.Index)
	n.c.k.tracef("n%d <- %v", n.id, m)
	n.h.Step(m)
	n.process()
}

func (n *node) handleRequest(req *request) {
	n.h.Submit(req.cmd, req)
	n.process()
}

func (n *node) process() {
	if err := n.h.Process(); err != nil {
		panic(err)
	}
}

func (n *node) onApply(e raft.Entry) {
	if e.Index != n.lastApplied+1 {
		n.c.chk.violate("n%d applied %d after %d", n.id, e.Index, n.lastApplied)
	}
	n.lastApplied = e.Index
	n.c.chk.onApply(n, e)
}
