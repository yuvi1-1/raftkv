package shardkv

import (
	"fmt"
	"sort"

	"github.com/yuvi1-1/raftkv/kv"
	"github.com/yuvi1-1/raftkv/raft"
)

// Log entry tags.
const (
	tagOp      uint8 = 1
	tagConfig  uint8 = 2
	tagInstall uint8 = 3
	tagDelete  uint8 = 4
	tagGCDone  uint8 = 5
)

// Status of a shard in this group.
type Status uint8

const (
	Absent  Status = iota // not ours in the current config
	Serving               // ours, data present
	Pulling               // ours, waiting for the previous owner's data
)

type session struct {
	lastSeq uint64
	result  kv.Result
}

// ShardData is a shard's contents plus its client sessions.
type ShardData struct {
	Data     map[string][]byte
	Sessions map[uint64]*session
}

func newShardData() *ShardData {
	return &ShardData{Data: map[string][]byte{}, Sessions: map[uint64]*session{}}
}

// Key identifies a frozen shard copy or a GC obligation: shard S as handed
// over in configuration Num.
type Key struct {
	Num   uint64
	Shard int
}

// GCEntry records that we installed (Num, Shard) and its previous owner
// must delete its frozen copy.
type GCEntry struct {
	From    uint64   // previous owner gid
	Servers []uint64 // its servers as of that configuration
}

// Bugs are deliberately unsafe behaviours for checker tests.
type Bugs struct {
	// ServeAfterHandoff keeps serving a shard after freezing it for the new
	// owner, so writes can land on two groups.
	ServeAfterHandoff bool
	// DropSessions installs a moved shard without its client sessions, so a
	// write retried after the move executes a second time.
	DropSessions bool
}

// Machine is the per-group sharded state machine (host.StateMachine).
type Machine struct {
	GID  uint64
	Bugs Bugs

	cfg, prev Config
	status    [NShards]Status
	shards    [NShards]*ShardData
	frozen    map[Key]*ShardData
	gc        map[Key]GCEntry
	applied   uint64

	// OnExecute is called when a client command really executes (not a
	// session-cache hit); the simulator checks exactly-once across groups.
	OnExecute func(client, seq, index uint64)
	// OnConfig is called when a configuration is applied.
	OnConfig func(c Config)
}

// New returns an empty machine for group gid.
func New(gid uint64) *Machine {
	m := &Machine{GID: gid, frozen: map[Key]*ShardData{}, gc: map[Key]GCEntry{},
		cfg: Config{Groups: map[uint64][]uint64{}}, prev: Config{Groups: map[uint64][]uint64{}}}
	for i := range m.shards {
		m.shards[i] = newShardData()
	}
	return m
}

// Config is the applied configuration.
func (m *Machine) Config() Config { return m.cfg }

// Prev is the configuration before the applied one.
func (m *Machine) Prev() Config { return m.prev }

// ShardStatus reports shard s's status.
func (m *Machine) ShardStatus(s int) Status { return m.status[s] }

// Pulling lists shards waiting for data.
func (m *Machine) Pulling() []int {
	var out []int
	for s, st := range m.status {
		if st == Pulling {
			out = append(out, s)
		}
	}
	return out
}

// GCPending lists installed shards whose old owner has not deleted them.
func (m *Machine) GCPending() []Key {
	out := make([]Key, 0, len(m.gc))
	for k := range m.gc {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Num != out[j].Num {
			return out[i].Num < out[j].Num
		}
		return out[i].Shard < out[j].Shard
	})
	return out
}

// GCInfo returns the GC entry for k.
func (m *Machine) GCInfo(k Key) GCEntry { return m.gc[k] }

// Frozen returns the frozen copy (num, s) encoded for transfer, if present.
// Only meaningful once this group has applied config num.
func (m *Machine) Frozen(k Key) ([]byte, bool) {
	sd, ok := m.frozen[k]
	if !ok {
		return nil, false
	}
	e := &raft.Encoder{}
	encodeShard(e, sd)
	return e.B, true
}

// HasFrozen reports whether a frozen copy exists.
func (m *Machine) HasFrozen(k Key) bool { _, ok := m.frozen[k]; return ok }

// ------------------------------------------------------------- commands

// Encode wraps a client command.
func (m *Machine) Encode(c kv.Command) []byte { return append([]byte{tagOp}, c.Encode()...) }

// EncodeConfig is the log entry that moves this group to c.
func EncodeConfig(c Config) []byte { return append([]byte{tagConfig}, c.Encode()...) }

// EncodeInstall is the log entry installing a pulled shard.
func EncodeInstall(k Key, shard []byte) []byte {
	e := &raft.Encoder{B: []byte{tagInstall}}
	e.U64(k.Num)
	e.U64(uint64(k.Shard))
	return append(e.B, shard...)
}

// EncodeDelete is the log entry deleting a frozen copy after hand-off.
func EncodeDelete(k Key) []byte { return encodeKey(tagDelete, k) }

// EncodeGCDone clears a GC obligation.
func EncodeGCDone(k Key) []byte { return encodeKey(tagGCDone, k) }

func encodeKey(tag uint8, k Key) []byte {
	e := &raft.Encoder{B: []byte{tag}}
	e.U64(k.Num)
	e.U64(uint64(k.Shard))
	return e.B
}

// Apply implements host.StateMachine.
func (m *Machine) Apply(index uint64, data []byte) (kv.Result, bool) {
	m.applied = index
	if len(data) == 0 {
		return kv.Result{}, false
	}
	d := &raft.Decoder{B: data[1:]}
	switch data[0] {
	case tagOp:
		c, err := kv.DecodeCommand(data[1:])
		if err != nil {
			panic(fmt.Sprintf("shardkv: bad op at %d: %v", index, err))
		}
		return m.applyOp(index, c), true
	case tagConfig:
		c := decodeConfig(d)
		m.applyConfig(c)
	case tagInstall:
		k := Key{Num: d.U64(), Shard: int(d.U64())}
		sd := decodeShard(d)
		if d.Err == nil && k.Num == m.cfg.Num && m.status[k.Shard] == Pulling {
			if m.Bugs.DropSessions {
				sd.Sessions = map[uint64]*session{}
			}
			m.shards[k.Shard] = sd
			m.status[k.Shard] = Serving
			from := m.prev.Shards[k.Shard]
			m.gc[k] = GCEntry{From: from, Servers: append([]uint64(nil), m.prev.Groups[from]...)}
		}
	case tagDelete:
		delete(m.frozen, Key{Num: d.U64(), Shard: int(d.U64())})
	case tagGCDone:
		delete(m.gc, Key{Num: d.U64(), Shard: int(d.U64())})
	default:
		panic(fmt.Sprintf("shardkv: unknown tag %d at %d", data[0], index))
	}
	if d.Err != nil {
		panic(fmt.Sprintf("shardkv: decode at %d: %v", index, d.Err))
	}
	return kv.Result{}, false
}

func (m *Machine) applyOp(index uint64, c kv.Command) kv.Result {
	s := Shard(c.Key)
	if m.status[s] != Serving {
		return kv.Result{WrongGroup: true}
	}
	sd := m.shards[s]
	if ss := sd.Sessions[c.ClientID]; ss != nil && c.Seq <= ss.lastSeq {
		r := ss.result
		if c.Seq < ss.lastSeq {
			r = kv.Result{}
		}
		r.Duplicate = true
		return r
	}
	r := kv.Exec(sd.Data, c)
	if m.OnExecute != nil {
		m.OnExecute(c.ClientID, c.Seq, index)
	}
	sd.Sessions[c.ClientID] = &session{lastSeq: c.Seq, result: r}
	return r
}

func (m *Machine) applyConfig(c Config) {
	// Configurations are applied strictly in order, and only once every
	// shard gained in the current one has arrived.
	if c.Num != m.cfg.Num+1 || len(m.Pulling()) > 0 {
		return
	}
	for s := 0; s < NShards; s++ {
		was, now := m.cfg.Shards[s] == m.GID, c.Shards[s] == m.GID
		switch {
		case !was && now:
			if m.cfg.Shards[s] == 0 {
				m.status[s] = Serving // brand new shard: nothing to pull
				m.shards[s] = newShardData()
			} else {
				m.status[s] = Pulling
			}
		case was && !now:
			if m.Bugs.ServeAfterHandoff {
				m.frozen[Key{Num: c.Num, Shard: s}] = cloneShard(m.shards[s])
				continue
			}
			m.frozen[Key{Num: c.Num, Shard: s}] = m.shards[s]
			m.shards[s] = newShardData()
			m.status[s] = Absent
		}
	}
	m.prev, m.cfg = m.cfg, c.Clone()
	if m.OnConfig != nil {
		m.OnConfig(m.cfg)
	}
}

// Get implements host.StateMachine (called after ReadIndex).
func (m *Machine) Get(key string) kv.Result {
	s := Shard(key)
	if m.status[s] != Serving {
		return kv.Result{WrongGroup: true}
	}
	v, ok := m.shards[s].Data[key]
	return kv.Result{Value: v, Found: ok, OK: true}
}

// Applied implements host.StateMachine.
func (m *Machine) Applied() uint64 { return m.applied }

// Len counts keys in served shards.
func (m *Machine) Len() int {
	n := 0
	for s, sd := range m.shards {
		if m.status[s] == Serving {
			n += len(sd.Data)
		}
	}
	return n
}

// ----------------------------------------------------------- snapshots

func encodeShard(e *raft.Encoder, sd *ShardData) {
	keys := make([]string, 0, len(sd.Data))
	for k := range sd.Data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	e.U64(uint64(len(keys)))
	for _, k := range keys {
		e.Bytes([]byte(k))
		e.Bytes(sd.Data[k])
	}
	ids := make([]uint64, 0, len(sd.Sessions))
	for id := range sd.Sessions {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	e.U64(uint64(len(ids)))
	for _, id := range ids {
		ss := sd.Sessions[id]
		e.U64(id)
		e.U64(ss.lastSeq)
		e.Bytes(ss.result.Value)
		e.Bool(ss.result.Found)
		e.Bool(ss.result.OK)
	}
}

func decodeShard(d *raft.Decoder) *ShardData {
	sd := newShardData()
	n := d.U64()
	for i := uint64(0); i < n && d.Err == nil; i++ {
		k := string(d.Bytes())
		sd.Data[k] = d.Bytes()
	}
	m := d.U64()
	for i := uint64(0); i < m && d.Err == nil; i++ {
		id := d.U64()
		ss := &session{lastSeq: d.U64()}
		ss.result.Value = d.Bytes()
		ss.result.Found = d.Bool()
		ss.result.OK = d.Bool()
		sd.Sessions[id] = ss
	}
	return sd
}

// Snapshot implements host.StateMachine (deterministic encoding).
func (m *Machine) Snapshot() []byte {
	e := &raft.Encoder{}
	e.U64(m.applied)
	m.cfg.encode(e)
	m.prev.encode(e)
	for s := 0; s < NShards; s++ {
		e.U8(uint8(m.status[s]))
		encodeShard(e, m.shards[s])
	}
	fk := make([]Key, 0, len(m.frozen))
	for k := range m.frozen {
		fk = append(fk, k)
	}
	sortKeys(fk)
	e.U64(uint64(len(fk)))
	for _, k := range fk {
		e.U64(k.Num)
		e.U64(uint64(k.Shard))
		encodeShard(e, m.frozen[k])
	}
	gk := m.GCPending()
	e.U64(uint64(len(gk)))
	for _, k := range gk {
		g := m.gc[k]
		e.U64(k.Num)
		e.U64(uint64(k.Shard))
		e.U64(g.From)
		e.U64(uint64(len(g.Servers)))
		for _, s := range g.Servers {
			e.U64(s)
		}
	}
	return e.B
}

// Restore implements host.StateMachine.
func (m *Machine) Restore(b []byte) error {
	d := &raft.Decoder{B: b}
	n := New(m.GID)
	n.OnExecute, n.OnConfig, n.Bugs = m.OnExecute, m.OnConfig, m.Bugs
	n.applied = d.U64()
	n.cfg = decodeConfig(d)
	n.prev = decodeConfig(d)
	for s := 0; s < NShards; s++ {
		n.status[s] = Status(d.U8())
		n.shards[s] = decodeShard(d)
	}
	fc := d.U64()
	for i := uint64(0); i < fc && d.Err == nil; i++ {
		k := Key{Num: d.U64(), Shard: int(d.U64())}
		n.frozen[k] = decodeShard(d)
	}
	gc := d.U64()
	for i := uint64(0); i < gc && d.Err == nil; i++ {
		k := Key{Num: d.U64(), Shard: int(d.U64())}
		g := GCEntry{From: d.U64()}
		ns := d.U64()
		for j := uint64(0); j < ns && d.Err == nil; j++ {
			g.Servers = append(g.Servers, d.U64())
		}
		n.gc[k] = g
	}
	if d.Err != nil {
		return d.Err
	}
	*m = *n
	return nil
}

func cloneShard(sd *ShardData) *ShardData {
	c := newShardData()
	for k, v := range sd.Data {
		c.Data[k] = v
	}
	for id, ss := range sd.Sessions {
		cp := *ss
		c.Sessions[id] = &cp
	}
	return c
}

func sortKeys(ks []Key) {
	sort.Slice(ks, func(i, j int) bool {
		if ks[i].Num != ks[j].Num {
			return ks[i].Num < ks[j].Num
		}
		return ks[i].Shard < ks[j].Shard
	})
}
