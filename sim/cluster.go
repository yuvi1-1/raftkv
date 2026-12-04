package sim

import (
	"fmt"
	"runtime/debug"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/yuvi1-1/raftkv/host"
	"github.com/yuvi1-1/raftkv/lin"
	"github.com/yuvi1-1/raftkv/raft"
)

const tickInterval = 10 * Millisecond

// Result summarizes a run.
type Result struct {
	Seed       int64
	Events     int
	TraceHash  uint64
	Violations []string

	Elections      int // distinct terms that had a leader
	Ops            int // completed client ops
	PendingOps     int // ops unfinished at the end
	Duplicates     int // retried commands answered from the session cache
	Snapshots      int // snapshots installed from a leader (InstallSnapshot)
	Compactions    int
	Crashes        int
	ConfChanges    int
	MaxLogLen      uint64
	TornRecords    int
	Linearizable   porcupine.CheckResult
	History        *lin.History
	FinalCommitted uint64
}

// Failed reports whether any invariant was violated.
func (r *Result) Failed() bool { return len(r.Violations) > 0 }

type cluster struct {
	k     *kernel
	opts  Options
	net   *network
	nodes map[uint64]*node
	ids   []uint64 // all node IDs, sorted
	chk   *checker
	cls   []*client
	res   *Result
	hist  *lin.History

	stopClientsAt Time
	settleAt      Time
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
	c := &cluster{k: k, opts: opts, nodes: map[uint64]*node{}, res: res, hist: &lin.History{}}
	c.net = newNetwork(c)
	c.chk = newChecker(c)
	res.History = c.hist
	c.settleAt = opts.Duration
	c.stopClientsAt = opts.Duration + opts.Settle/2

	initial := raft.ConfState{}
	for i := 1; i <= opts.Nodes; i++ {
		initial.Voters = append(initial.Voters, uint64(i))
	}
	for i := 1; i <= opts.Nodes+opts.Spares; i++ {
		id := uint64(i)
		n := &node{id: id, c: c, disk: newDisk(k, opts.TornWrites)}
		if i <= opts.Nodes {
			n.initialConf = initial.Clone()
		}
		c.nodes[id] = n
		c.ids = append(c.ids, id)
	}
	for _, id := range initial.Voters {
		c.nodes[id].start()
	}
	for i := 0; i < opts.Clients; i++ {
		cl := &client{c: c, id: uint64(i + 1), idx: i}
		c.cls = append(c.cls, cl)
		k.after(k.between(0, 50*Millisecond), cl.next)
	}
	k.after(k.between(100*Millisecond, 400*Millisecond), c.nemesis)
	k.at(c.settleAt, c.settle)

	end := opts.Duration + opts.Settle
	for k.step(end) {
		if k.events%4096 == 0 {
			c.chk.checkLogMatching()
		}
	}
	c.chk.checkLogMatching()
	c.finish()
	res.Events = k.events
	res.TraceHash = k.hash
	return res
}

// ------------------------------------------------------------------ nemesis

func (c *cluster) nemesis() {
	if c.k.now >= c.settleAt {
		return
	}
	o := c.opts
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
			c.k.tracef("nemesis: drop rate %.2f", c.net.dropRate)
		}})
	}
	if o.Membership {
		acts = append(acts, action{3, c.changeMembership})
	}
	total := 0
	for _, a := range acts {
		total += a.w
	}
	if total > 0 {
		x := c.k.rng.IntN(total)
		for _, a := range acts {
			if x < a.w {
				a.fn()
				break
			}
			x -= a.w
		}
	}
	if c.opts.FastCrashes {
		c.k.after(c.k.between(2*Millisecond, 40*Millisecond), c.nemesis)
		return
	}
	c.k.after(c.k.between(50*Millisecond, 600*Millisecond), c.nemesis)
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
func (c *cluster) settle() {
	c.k.tracef("settle: healing everything")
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

// finish runs end-of-run checks.
func (c *cluster) finish() {
	o := c.opts
	for _, id := range c.ids {
		c.nodes[id].collectStats()
	}
	for _, cl := range c.cls {
		if cl.cur != nil {
			c.res.PendingOps++
			cl.abandon()
		}
	}
	if o.CheckLiveness {
		if c.res.PendingOps > 0 {
			c.chk.violate("liveness: %d client ops still pending after %v of quiet", c.res.PendingOps, time.Duration(o.Settle)*time.Microsecond)
		}
		c.chk.checkConvergence()
	}
	if o.CheckLinearizability && c.hist.Len() > 0 {
		c.res.Linearizable = c.hist.Check(30*time.Second, nil)
		if c.res.Linearizable == porcupine.Illegal {
			c.chk.violate("linearizability: Porcupine rejected the history of %d ops", c.hist.Len())
		}
	}
	c.res.Elections = len(c.chk.leaders)
	c.res.FinalCommitted = uint64(len(c.chk.committed))
	c.res.Violations = append(c.res.Violations, c.chk.violations...)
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
}

func (n *node) start() {
	c := n.c
	n.gen++
	gen := n.gen
	h, err := host.Open(host.Config{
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
		OnExecute: func(client, seq, index uint64) { c.chk.onExecute(n, client, seq, index) },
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
