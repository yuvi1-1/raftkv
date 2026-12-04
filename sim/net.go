package sim

import (
	"fmt"
	"strings"

	"github.com/yuvi1-1/raftkv/raft"
)

// network delivers messages with random latency (and therefore reordering),
// random loss, occasional duplication, and partitions. Partitions are
// checked both at send and at delivery time.
type network struct {
	c        *cluster
	groups   map[uint64]int
	dropRate float64

	Sent, Dropped, Duplicated int
}

func newNetwork(c *cluster) *network { return &network{c: c} }

func (nw *network) setGroups(g map[uint64]int) { nw.groups = g }

func (nw *network) connected(a, b uint64) bool { return nw.groups[a] == nw.groups[b] }

func (nw *network) describe() string {
	var a, b []string
	for _, id := range nw.c.ids {
		if nw.groups[id] == 0 {
			a = append(a, fmt.Sprint(id))
		} else {
			b = append(b, fmt.Sprint(id))
		}
	}
	return fmt.Sprintf("{%s} | {%s}", strings.Join(a, ","), strings.Join(b, ","))
}

func (nw *network) send(m raft.Message) {
	k := nw.c.k
	nw.Sent++
	if !nw.connected(m.From, m.To) || k.chance(nw.dropRate) {
		nw.Dropped++
		return
	}
	// Copy the entries slice header contents so later log mutations on the
	// sender can never be observed by the receiver.
	if len(m.Entries) > 0 {
		m.Entries = append([]raft.Entry(nil), m.Entries...)
	}
	copies := 1
	if k.chance(0.01) {
		copies = 2
		nw.Duplicated++
	}
	for i := 0; i < copies; i++ {
		d := k.between(500*Microsecond, 5*Millisecond)
		if k.chance(0.05) {
			d += k.between(10*Millisecond, 60*Millisecond) // latency spike => reordering
		}
		k.after(d, func() {
			if !nw.connected(m.From, m.To) {
				nw.Dropped++
				return
			}
			to := nw.c.nodes[m.To]
			if to == nil {
				return
			}
			to.whenRunnable(to.gen, func() { to.receive(m) })
		})
	}
}
