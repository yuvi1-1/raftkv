// Package sim is a deterministic simulator for the Raft KV store.
//
// Everything — the clock, the network, the disks, the clients and the fault
// injector — is driven by one event queue and one seeded PRNG on a single
// goroutine. A seed therefore fully determines a run: any failure replays
// exactly with `make replay SEED=<n> SCENARIO=<name>`.
package sim

import (
	"container/heap"
	"fmt"
	"io"
	"math/rand/v2"
)

// Time is virtual time in microseconds.
type Time = int64

const (
	Microsecond Time = 1
	Millisecond      = 1000 * Microsecond
	Second           = 1000 * Millisecond
)

type event struct {
	at  Time
	seq uint64
	fn  func()
}

type eventHeap []*event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x interface{}) { *h = append(*h, x.(*event)) }
func (h *eventHeap) Pop() interface{} {
	old := *h
	e := old[len(old)-1]
	*h = old[:len(old)-1]
	return e
}

// kernel is the scheduler + PRNG + trace.
type kernel struct {
	now    Time
	seq    uint64
	q      eventHeap
	rng    *rand.Rand
	events int
	hash   uint64
	trace  io.Writer
}

func newKernel(seed int64, trace io.Writer) *kernel {
	return &kernel{
		rng:   rand.New(rand.NewPCG(uint64(seed), 0x9e3779b97f4a7c15)),
		hash:  14695981039346656037,
		trace: trace,
	}
}

func (k *kernel) at(t Time, fn func()) {
	if t < k.now {
		t = k.now
	}
	k.seq++
	heap.Push(&k.q, &event{at: t, seq: k.seq, fn: fn})
}

func (k *kernel) after(d Time, fn func()) { k.at(k.now+d, fn) }

// step runs the next event; false when the queue is empty or past limit.
func (k *kernel) step(limit Time) bool {
	if len(k.q) == 0 || k.q[0].at > limit {
		return false
	}
	e := heap.Pop(&k.q).(*event)
	k.now = e.at
	k.events++
	k.mix(uint64(e.at))
	e.fn()
	return true
}

// mix folds values into the trace hash (FNV-1a over 64-bit words).
func (k *kernel) mix(vs ...uint64) {
	for _, v := range vs {
		k.hash ^= v
		k.hash *= 1099511628211
	}
}

func (k *kernel) tracef(format string, args ...interface{}) {
	if k.trace == nil {
		return
	}
	_, _ = fmt.Fprintf(k.trace, "%10.3fms  %s\n", float64(k.now)/float64(Millisecond), fmt.Sprintf(format, args...))
}

// between returns a uniform value in [lo, hi].
func (k *kernel) between(lo, hi Time) Time {
	if hi <= lo {
		return lo
	}
	return lo + k.rng.Int64N(hi-lo+1)
}

func (k *kernel) chance(p float64) bool { return p > 0 && k.rng.Float64() < p }
