// Package lin records client histories and checks them for linearizability
// with Porcupine. It is shared by the simulator and the real-cluster chaos
// tester.
package lin

import (
	"fmt"
	"io"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/yuvi1-1/raftkv/kv"
)

// Input is a client operation as issued.
type Input struct {
	Op           kv.OpType
	Key          string
	Value        string
	Expected     string
	ExpectAbsent bool
}

// Output is what the client observed. Unknown means the client never got
// an answer (timeout / crash), so the operation may or may not have taken
// effect at some point after it was invoked.
type Output struct {
	Value   string
	Found   bool
	OK      bool
	Unknown bool
}

type state struct {
	val    string
	exists bool
}

// Model is a per-key register model with put/get/delete/cas.
var Model = (&porcupine.NondeterministicModel{
	Partition: func(h []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, op := range h {
			k := op.Input.(Input).Key
			byKey[k] = append(byKey[k], op)
		}
		keys := make([]string, 0, len(byKey))
		for k := range byKey {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make([][]porcupine.Operation, 0, len(keys))
		for _, k := range keys {
			out = append(out, byKey[k])
		}
		return out
	},
	Init: func() []interface{} { return []interface{}{state{}} },
	Step: func(st, in, out interface{}) []interface{} {
		s := st.(state)
		i := in.(Input)
		o := out.(Output)
		switch i.Op {
		case kv.OpPut:
			return []interface{}{state{val: i.Value, exists: true}}
		case kv.OpGet:
			if o.Unknown || (o.Found == s.exists && (!s.exists || o.Value == s.val)) {
				return []interface{}{s}
			}
			return nil
		case kv.OpDelete:
			if o.Unknown || o.Found == s.exists {
				return []interface{}{state{}}
			}
			return nil
		case kv.OpCAS:
			match := (i.ExpectAbsent && !s.exists) || (!i.ExpectAbsent && s.exists && s.val == i.Expected)
			next := s
			if match {
				next = state{val: i.Value, exists: true}
			}
			if o.Unknown {
				return []interface{}{next}
			}
			if o.OK != match {
				return nil
			}
			return []interface{}{next}
		}
		return nil
	},
	Equal: func(a, b interface{}) bool { return a.(state) == b.(state) },
	DescribeOperation: func(in, out interface{}) string {
		i := in.(Input)
		o := out.(Output)
		res := ""
		switch {
		case o.Unknown:
			res = "?"
		case i.Op == kv.OpGet && !o.Found:
			res = "<nil>"
		case i.Op == kv.OpGet:
			res = o.Value
		case i.Op == kv.OpCAS:
			res = fmt.Sprintf("%v", o.OK)
		default:
			res = "ok"
		}
		switch i.Op {
		case kv.OpPut:
			return fmt.Sprintf("put(%s,%s) -> %s", i.Key, i.Value, res)
		case kv.OpGet:
			return fmt.Sprintf("get(%s) -> %s", i.Key, res)
		case kv.OpDelete:
			return fmt.Sprintf("del(%s) -> %s", i.Key, res)
		default:
			exp := i.Expected
			if i.ExpectAbsent {
				exp = "<nil>"
			}
			return fmt.Sprintf("cas(%s,%s->%s) -> %s", i.Key, exp, i.Value, res)
		}
	},
	DescribeState: func(st interface{}) string {
		s := st.(state)
		if !s.exists {
			return "<nil>"
		}
		return s.val
	},
}).ToModel()

// History is a concurrency-safe recorder of client operations.
type History struct {
	mu  sync.Mutex
	ops []porcupine.Operation
}

// Add records a completed (or abandoned, with Output.Unknown) operation.
// Abandoned reads are dropped since they cannot affect the state.
func (h *History) Add(client int, in Input, call int64, out Output, ret int64) {
	if out.Unknown {
		if in.Op == kv.OpGet {
			return
		}
		ret = math.MaxInt64 / 2
	}
	h.mu.Lock()
	h.ops = append(h.ops, porcupine.Operation{ClientId: client, Input: in, Call: call, Output: out, Return: ret})
	h.mu.Unlock()
}

// Len returns the number of recorded operations.
func (h *History) Len() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.ops)
}

// Ops returns a copy of the recorded operations.
func (h *History) Ops() []porcupine.Operation {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]porcupine.Operation(nil), h.ops...)
}

// Check runs Porcupine. If viz is non-nil and the history is not
// linearizable, an HTML visualization is written to it.
func (h *History) Check(timeout time.Duration, viz io.Writer) porcupine.CheckResult {
	res, info := porcupine.CheckOperationsVerbose(Model, h.Ops(), timeout)
	if res == porcupine.Illegal && viz != nil {
		_ = porcupine.Visualize(Model, info, viz)
	}
	return res
}
