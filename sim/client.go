package sim

import (
	"fmt"

	"github.com/yuvi1-1/raftkv/host"
	"github.com/yuvi1-1/raftkv/kv"
	"github.com/yuvi1-1/raftkv/lin"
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
	c        *cluster
	id       uint64
	idx      int
	seq      uint64
	cur      *request
	callAt   Time
	attempt  int
	target   uint64
	lastSeen map[string]string
}

const clientTimeout = 150 * Millisecond

func (cl *client) next() {
	c := cl.c
	if c.k.now >= c.stopClientsAt {
		return
	}
	if cl.lastSeen == nil {
		cl.lastSeen = map[string]string{}
	}
	cl.seq++
	key := fmt.Sprintf("k%d", c.k.rng.IntN(c.opts.Keys))
	val := fmt.Sprintf("%d.%d", cl.id, cl.seq)
	in := lin.Input{Key: key}
	x := c.k.rng.IntN(100)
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
	cl.callAt = c.k.now
	cl.send()
}

func (cl *client) pickTarget() uint64 {
	c := cl.c
	if cl.cur.in.Op == kv.OpGet && c.opts.Bugs.StaleReads {
		return c.ids[c.k.rng.IntN(len(c.ids))] // "read from any replica"
	}
	if cl.target == 0 {
		cl.target = c.ids[c.k.rng.IntN(len(c.ids))]
	}
	return cl.target
}

func (cl *client) send() {
	c := cl.c
	req := cl.cur
	cl.attempt++
	att := cl.attempt
	n := c.nodes[cl.pickTarget()]
	c.k.after(c.k.between(Millisecond, 5*Millisecond), func() {
		n.whenRunnable(n.gen, func() { n.handleRequest(req) })
	})
	c.k.after(clientTimeout, func() {
		if cl.cur == req && cl.attempt == att {
			cl.target = 0
			cl.send()
		}
	})
}

func (cl *client) retryAfter(d Time) {
	req, att := cl.cur, cl.attempt
	cl.c.k.after(d, func() {
		if cl.cur == req && cl.attempt == att {
			cl.send()
		}
	})
}

func (cl *client) onReply(req *request, rp host.Reply) {
	c := cl.c
	if cl.cur != req {
		return // answer to an op we already finished
	}
	switch rp.Status {
	case host.StatusNotLeader:
		cl.target = rp.Leader
		cl.retryAfter(c.k.between(2*Millisecond, 15*Millisecond))
		return
	case host.StatusRetry:
		cl.retryAfter(c.k.between(5*Millisecond, 20*Millisecond))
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
	cl.c.hist.Add(cl.idx, cl.cur.in, cl.callAt, lin.Output{Unknown: true}, 0)
	cl.cur = nil
}
