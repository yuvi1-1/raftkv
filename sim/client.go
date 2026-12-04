package sim

import (
	"fmt"

	"github.com/yuvi1-1/raftkv/host"
	"github.com/yuvi1-1/raftkv/kv"
	"github.com/yuvi1-1/raftkv/lin"
	"github.com/yuvi1-1/raftkv/shardkv"
)

type request struct {
	cl  *client
	seq uint64
	in  lin.Input
	cmd kv.Command
}

// client issues one operation at a time, retrying with the same (client,
// seq) until it gets an answer — the pattern that requires sessions for
// exactly-once semantics.
type client struct {
	w        *world
	id       uint64
	idx      int
	seq      uint64
	cur      *request
	callAt   Time
	attempt  int
	target   uint64
	lastSeen map[string]string

	// sharded mode
	cfg      shardkv.Config
	leaders  map[uint64]uint64 // gid -> leader guess
	curGroup uint64
}

const clientTimeout = 150 * Millisecond

func (cl *client) next() {
	w := cl.w
	if w.k.now >= w.stopClientsAt {
		return
	}
	if cl.lastSeen == nil {
		cl.lastSeen = map[string]string{}
		cl.leaders = map[uint64]uint64{}
	}
	cl.seq++
	key := fmt.Sprintf("k%d", w.k.rng.IntN(w.opts.Keys))
	val := fmt.Sprintf("%d.%d", cl.id, cl.seq)
	in := lin.Input{Key: key}
	x := w.k.rng.IntN(100)
	switch {
	case x < 40:
		in.Op, in.Value = kv.OpPut, val
	case x < 75:
		in.Op = kv.OpGet
	case x < 90:
		in.Op, in.Value = kv.OpCAS, val
		if v, ok := cl.lastSeen[key]; ok {
			in.Expected = v
		} else {
			in.ExpectAbsent = true
		}
	default:
		in.Op = kv.OpDelete
	}
	cmd := kv.Command{ClientID: cl.id, Seq: cl.seq, Op: in.Op, Key: in.Key, Value: []byte(in.Value)}
	if in.Op == kv.OpCAS {
		cmd.ExpectAbsent = in.ExpectAbsent
		if !in.ExpectAbsent {
			cmd.Expected = []byte(in.Expected)
		}
	}
	cl.cur = &request{cl: cl, seq: cl.seq, in: in, cmd: cmd}
	cl.callAt = w.k.now
	cl.send()
}

// pickTarget chooses the node to ask, or nil if (sharded) the client does
// not yet know which group owns the key.
func (cl *client) pickTarget() *node {
	w := cl.w
	if w.sharded {
		g := cl.cfg.Shards[shardkv.Shard(cl.cur.in.Key)]
		cl.curGroup = g
		if g == 0 {
			return nil
		}
		grp := w.groups[g-1]
		id := cl.leaders[g]
		if id == 0 {
			id = grp.ids[w.k.rng.IntN(len(grp.ids))]
			cl.leaders[g] = id
		}
		return grp.nodes[id]
	}
	c := w.groups[0]
	if cl.cur.in.Op == kv.OpGet && w.opts.Bugs.StaleReads {
		return c.nodes[c.ids[w.k.rng.IntN(len(c.ids))]] // "read from any replica"
	}
	if cl.target == 0 {
		cl.target = c.ids[w.k.rng.IntN(len(c.ids))]
	}
	return c.nodes[cl.target]
}

func (cl *client) send() {
	w := cl.w
	req := cl.cur
	cl.attempt++
	att := cl.attempt
	n := cl.pickTarget()
	timeout := clientTimeout
	if n == nil {
		cl.refreshConfig()
		timeout = 20 * Millisecond
	} else {
		w.k.after(w.k.between(Millisecond, 5*Millisecond), func() {
			n.whenRunnable(n.gen, func() { n.handleRequest(req) })
		})
	}
	g := cl.curGroup
	w.k.after(timeout, func() {
		if cl.cur == req && cl.attempt == att {
			cl.target = 0
			if w.sharded {
				cl.leaders[g] = 0
			}
			cl.send()
		}
	})
}

// refreshConfig asks the controller for the latest configuration.
func (cl *client) refreshConfig() {
	w := cl.w
	w.k.after(w.k.between(Millisecond, 5*Millisecond), func() { cl.cfg = w.ctrl[len(w.ctrl)-1] })
}

func (cl *client) retryAfter(d Time) {
	req, att := cl.cur, cl.attempt
	cl.w.k.after(d, func() {
		if cl.cur == req && cl.attempt == att {
			cl.send()
		}
	})
}

func (cl *client) onReply(req *request, rp host.Reply) {
	c := cl.w
	if cl.cur != req {
		return // answer to an op we already finished
	}
	switch {
	case rp.Status == host.StatusNotLeader:
		cl.target = rp.Leader
		if c.sharded {
			cl.leaders[cl.curGroup] = rp.Leader
		}
		cl.retryAfter(c.k.between(2*Millisecond, 15*Millisecond))
		return
	case rp.Status == host.StatusRetry:
		cl.retryAfter(c.k.between(5*Millisecond, 20*Millisecond))
		return
	case rp.Result.WrongGroup:
		// The shard moved (or has not arrived yet): refresh and retry with
		// the same (client, seq).
		cl.refreshConfig()
		cl.retryAfter(c.k.between(10*Millisecond, 30*Millisecond))
		return
	}
	out := lin.Output{Value: string(rp.Result.Value), Found: rp.Result.Found, OK: rp.Result.OK}
	c.hist.Add(cl.idx, req.in, cl.callAt, out, c.k.now)
	c.res.Ops++
	switch req.in.Op {
	case kv.OpPut:
		cl.lastSeen[req.in.Key] = req.in.Value
	case kv.OpGet:
		if out.Found {
			cl.lastSeen[req.in.Key] = out.Value
		} else {
			delete(cl.lastSeen, req.in.Key)
		}
	case kv.OpCAS:
		if out.OK {
			cl.lastSeen[req.in.Key] = req.in.Value
		} else if out.Found {
			cl.lastSeen[req.in.Key] = out.Value
		}
	case kv.OpDelete:
		delete(cl.lastSeen, req.in.Key)
	}
	c.k.tracef("client %d: %v done", cl.id, lin.Model.DescribeOperation(req.in, out))
	cl.cur = nil
	c.k.after(c.k.between(0, 20*Millisecond), cl.next)
}

// abandon records the current op as indeterminate.
func (cl *client) abandon() {
	cl.w.hist.Add(cl.idx, cl.cur.in, cl.callAt, lin.Output{Unknown: true}, 0)
	cl.cur = nil
}
