package shardkv

// Env is how a group's leader talks to the outside world. Calls are
// asynchronous; callbacks must be delivered on the node's own event loop
// (the simulator schedules them as events; the server hops them through a
// channel), because they read and propose against the Machine.
type Env interface {
	IsLeader() bool
	Propose(data []byte)
	// QueryConfig fetches configuration num from the controller.
	QueryConfig(num uint64, cb func(c Config, ok bool))
	// Fetch asks group gid (any of servers) for the frozen copy k.
	Fetch(gid uint64, servers []uint64, k Key, cb func(shard []byte, ok bool))
	// Delete asks group gid to drop its frozen copy k; ok once it is gone.
	Delete(gid uint64, servers []uint64, k Key, cb func(ok bool))
}

// Driver performs a group leader's background reconfiguration work. Poll
// is idempotent: every proposal it makes is re-validated when applied, so
// duplicates and stale proposals (e.g. from a deposed leader) are no-ops.
type Driver struct {
	M   *Machine
	Env Env

	cfgInFlight bool
	fetching    map[Key]bool
	deleting    map[Key]bool
}

// NewDriver returns a driver for m.
func NewDriver(m *Machine, env Env) *Driver {
	return &Driver{M: m, Env: env, fetching: map[Key]bool{}, deleting: map[Key]bool{}}
}

// Poll starts whatever work is outstanding. Call it periodically.
func (d *Driver) Poll() {
	if !d.Env.IsLeader() {
		return
	}
	m := d.M
	if len(m.Pulling()) == 0 && !d.cfgInFlight {
		d.cfgInFlight = true
		want := m.cfg.Num + 1
		d.Env.QueryConfig(want, func(c Config, ok bool) {
			d.cfgInFlight = false
			if ok && c.Num == m.cfg.Num+1 && d.Env.IsLeader() {
				d.Env.Propose(EncodeConfig(c))
			}
		})
	}
	for _, s := range m.Pulling() {
		k := Key{Num: m.cfg.Num, Shard: s}
		if d.fetching[k] {
			continue
		}
		d.fetching[k] = true
		from := m.prev.Shards[s]
		d.Env.Fetch(from, m.prev.Groups[from], k, func(data []byte, ok bool) {
			delete(d.fetching, k)
			if ok && m.cfg.Num == k.Num && m.status[k.Shard] == Pulling && d.Env.IsLeader() {
				d.Env.Propose(EncodeInstall(k, data))
			}
		})
	}
	for _, k := range m.GCPending() {
		if d.deleting[k] {
			continue
		}
		d.deleting[k] = true
		g := m.gc[k]
		d.Env.Delete(g.From, g.Servers, k, func(ok bool) {
			delete(d.deleting, k)
			if ok && d.Env.IsLeader() {
				d.Env.Propose(EncodeGCDone(k))
			}
		})
	}
}

// HandleFetch answers a pull for frozen copy k. Any replica that has applied
// configuration k.Num holds the identical frozen copy, so followers may
// answer too.
func (m *Machine) HandleFetch(k Key) ([]byte, bool) {
	if m.cfg.Num < k.Num {
		return nil, false
	}
	return m.Frozen(k)
}

// HandleDelete reports whether frozen copy k is gone; if not, and this node
// leads, it proposes the deletion.
func (m *Machine) HandleDelete(k Key, isLeader bool, propose func([]byte)) bool {
	if m.cfg.Num < k.Num {
		return false
	}
	if !m.HasFrozen(k) {
		return true
	}
	if isLeader {
		propose(EncodeDelete(k))
	}
	return false
}
