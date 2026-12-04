package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"sort"
	"strings"

	"github.com/yuvi1-1/raftkv/raft"
)

// On-disk layout (all names flat):
//
//	snap-<index:016x>.snap   snapshot: [u32 crc][encoded raft.Snapshot]
//	wal-<seq:016x>.log       segment: sequence of records
//
// Record: [u32 len][u32 crc32c(type|payload)][u8 type][payload]
//
// Replay reads segments in order and stops at the first torn or corrupt
// record of each segment (an unsynced tail lost in a crash). A reset record
// discards everything before it; it is written when a snapshot replaces the
// log. New segments created by rotation are written as .tmp, synced and
// renamed, so a crash never leaves a half-written rotation visible.

const (
	recEntry     uint8 = 1
	recHardState uint8 = 2
	recReset     uint8 = 3
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ErrCorruptSnapshot is returned when no snapshot file passes its checksum.
var ErrCorruptSnapshot = errors.New("wal: corrupt snapshot")

// State is what Open recovers.
type State struct {
	HardState raft.HardState
	Snapshot  *raft.Snapshot
	Entries   []raft.Entry
	// TornRecords counts records discarded because of a bad checksum or
	// short write (useful in simulation traces).
	TornRecords int
}

// WAL is a write-ahead log. Not safe for concurrent use.
type WAL struct {
	fs     FS
	seg    File
	segSeq uint64
	segs   []string
	snaps  []string
	buf    []byte
}

func segName(seq uint64) string    { return fmt.Sprintf("wal-%016x.log", seq) }
func snapName(index uint64) string { return fmt.Sprintf("snap-%016x.snap", index) }

func parseHex(s, prefix, suffix string) (uint64, bool) {
	if !strings.HasPrefix(s, prefix) || !strings.HasSuffix(s, suffix) {
		return 0, false
	}
	var v uint64
	_, err := fmt.Sscanf(strings.TrimSuffix(strings.TrimPrefix(s, prefix), suffix), "%x", &v)
	return v, err == nil
}

// Open recovers durable state from fs and opens a fresh segment for appends.
func Open(fs FS) (*WAL, *State, error) {
	names, err := fs.List()
	if err != nil {
		return nil, nil, err
	}
	w := &WAL{fs: fs}
	type numbered struct {
		n    uint64
		name string
	}
	var segs, snaps []numbered
	for _, n := range names {
		if strings.HasSuffix(n, ".tmp") {
			_ = fs.Remove(n) // incomplete rotation or snapshot
			continue
		}
		if v, ok := parseHex(n, "wal-", ".log"); ok {
			segs = append(segs, numbered{v, n})
		} else if v, ok := parseHex(n, "snap-", ".snap"); ok {
			snaps = append(snaps, numbered{v, n})
		}
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i].n < segs[j].n })
	sort.Slice(snaps, func(i, j int) bool { return snaps[i].n < snaps[j].n })

	st := &State{}
	// Newest snapshot that passes its checksum.
	for i := len(snaps) - 1; i >= 0; i-- {
		s, err := readSnapshot(fs, snaps[i].name)
		if err == nil {
			st.Snapshot = s
			break
		}
	}
	if st.Snapshot == nil && len(snaps) > 0 {
		return nil, nil, ErrCorruptSnapshot
	}
	for _, s := range snaps {
		w.snaps = append(w.snaps, s.name)
	}

	// Replay segments.
	var base, baseTerm uint64
	var ents []raft.Entry
	for _, s := range segs {
		w.segs = append(w.segs, s.name)
		w.segSeq = s.n
		data, err := fs.ReadFile(s.name)
		if err != nil {
			return nil, nil, err
		}
		for len(data) > 0 {
			if len(data) < 9 {
				st.TornRecords++
				break
			}
			n := binary.BigEndian.Uint32(data[0:4])
			crc := binary.BigEndian.Uint32(data[4:8])
			if uint64(len(data)-8) < uint64(n) || n == 0 {
				st.TornRecords++
				break
			}
			body := data[8 : 8+n]
			if crc32.Checksum(body, crcTable) != crc {
				st.TornRecords++
				break
			}
			data = data[8+n:]
			d := &raft.Decoder{B: body[1:]}
			switch body[0] {
			case recEntry:
				e := d.Entry()
				if d.Err != nil {
					return nil, nil, fmt.Errorf("wal: decode entry: %w", d.Err)
				}
				if e.Index <= base {
					continue
				}
				last := base + uint64(len(ents))
				if e.Index > last+1 {
					return nil, nil, fmt.Errorf("wal: gap: entry %d after %d", e.Index, last)
				}
				ents = append(ents[:e.Index-base-1], e)
			case recHardState:
				st.HardState = raft.HardState{Term: d.U64(), Vote: d.U64(), Commit: d.U64()}
			case recReset:
				base, baseTerm = d.U64(), d.U64()
				ents = nil
			default:
				return nil, nil, fmt.Errorf("wal: unknown record type %d", body[0])
			}
			if d.Err != nil {
				return nil, nil, fmt.Errorf("wal: decode: %w", d.Err)
			}
		}
	}
	_ = baseTerm

	// Reconcile the log with the snapshot.
	if s := st.Snapshot; s != nil {
		if s.Index < base {
			return nil, nil, fmt.Errorf("wal: reset marker %d newer than snapshot %d", base, s.Index)
		}
		keep := false
		if s.Index == base {
			keep = true
		} else if s.Index <= base+uint64(len(ents)) && ents[s.Index-base-1].Term == s.Term {
			keep = true
		}
		if keep {
			ents = ents[s.Index-base:]
		} else {
			// The snapshot replaced a divergent log but the crash happened
			// before the reset record was written; nothing after the
			// snapshot was acknowledged, so drop it.
			ents = nil
		}
		st.HardState.Commit = max(st.HardState.Commit, s.Index)
	} else if base != 0 {
		return nil, nil, fmt.Errorf("wal: reset marker %d without snapshot", base)
	}
	st.Entries = ents
	last := uint64(0)
	if st.Snapshot != nil {
		last = st.Snapshot.Index
	}
	if n := len(ents); n > 0 {
		last = ents[n-1].Index
	}
	st.HardState.Commit = min(st.HardState.Commit, last)

	w.segSeq++
	if err := w.openSegment(); err != nil {
		return nil, nil, err
	}
	return w, st, nil
}

func (w *WAL) openSegment() error {
	f, err := w.fs.Create(segName(w.segSeq))
	if err != nil {
		return err
	}
	if err := w.fs.SyncDir(); err != nil {
		return err
	}
	w.seg = f
	w.segs = append(w.segs, segName(w.segSeq))
	return nil
}

func readSnapshot(fs FS, name string) (*raft.Snapshot, error) {
	b, err := fs.ReadFile(name)
	if err != nil {
		return nil, err
	}
	if len(b) < 4 {
		return nil, ErrCorruptSnapshot
	}
	if crc32.Checksum(b[4:], crcTable) != binary.BigEndian.Uint32(b) {
		return nil, ErrCorruptSnapshot
	}
	d := &raft.Decoder{B: b[4:]}
	s := d.Snapshot()
	if d.Err != nil {
		return nil, ErrCorruptSnapshot
	}
	return s, nil
}

func appendRecord(buf []byte, typ uint8, payload []byte) []byte {
	n := uint32(len(payload) + 1)
	var hdr [8]byte
	binary.BigEndian.PutUint32(hdr[0:4], n)
	crc := crc32.Update(0, crcTable, []byte{typ})
	crc = crc32.Update(crc, crcTable, payload)
	binary.BigEndian.PutUint32(hdr[4:8], crc)
	buf = append(buf, hdr[:]...)
	buf = append(buf, typ)
	return append(buf, payload...)
}

func encodeEntries(buf []byte, ents []raft.Entry) []byte {
	for _, x := range ents {
		e := &raft.Encoder{}
		e.Entry(x)
		buf = appendRecord(buf, recEntry, e.B)
	}
	return buf
}

func encodeHardState(buf []byte, hs raft.HardState) []byte {
	e := &raft.Encoder{}
	e.U64(hs.Term)
	e.U64(hs.Vote)
	e.U64(hs.Commit)
	return appendRecord(buf, recHardState, e.B)
}

// Save appends entries then the hard state, and fsyncs if sync is true.
// Entries are written before the hard state so a torn write never exposes a
// commit index without its entries.
func (w *WAL) Save(hs raft.HardState, ents []raft.Entry, sync bool) error {
	w.buf = encodeEntries(w.buf[:0], ents)
	if !hs.IsEmpty() {
		w.buf = encodeHardState(w.buf, hs)
	}
	if len(w.buf) > 0 {
		if _, err := w.seg.Write(w.buf); err != nil {
			return err
		}
	}
	if sync {
		return w.seg.Sync()
	}
	return nil
}

// Sync fsyncs the current segment.
func (w *WAL) Sync() error { return w.seg.Sync() }

// SaveSnapshot durably writes s, then atomically replaces all segments with
// one holding a reset marker, tail (entries after s.Index that must be
// kept) and hs. Older snapshots and segments are deleted afterwards.
func (w *WAL) SaveSnapshot(s *raft.Snapshot, tail []raft.Entry, hs raft.HardState) error {
	e := &raft.Encoder{B: make([]byte, 4)}
	e.Snapshot(s)
	binary.BigEndian.PutUint32(e.B[0:4], crc32.Checksum(e.B[4:], crcTable))
	sn := snapName(s.Index)
	if err := w.writeAtomic(sn, e.B); err != nil {
		return err
	}

	// Rotate: new segment = reset marker + tail + hard state.
	if err := w.seg.Close(); err != nil {
		return err
	}
	re := &raft.Encoder{}
	re.U64(s.Index)
	re.U64(s.Term)
	buf := appendRecord(nil, recReset, re.B)
	buf = encodeEntries(buf, tail)
	buf = encodeHardState(buf, hs)
	w.segSeq++
	name := segName(w.segSeq)
	if err := w.writeAtomic(name, buf); err != nil {
		return err
	}
	// Reopen for append: we cannot reopen in append mode through Create,
	// so start yet another (empty) segment for subsequent writes.
	oldSegs := w.segs
	w.segs = []string{name}
	w.segSeq++
	if err := w.openSegment(); err != nil {
		return err
	}
	for _, o := range oldSegs {
		if err := w.fs.Remove(o); err != nil {
			return err
		}
	}
	for _, o := range w.snaps {
		if o != sn {
			if err := w.fs.Remove(o); err != nil {
				return err
			}
		}
	}
	w.snaps = []string{sn}
	return w.fs.SyncDir()
}

func (w *WAL) writeAtomic(name string, data []byte) error {
	tmp := name + ".tmp"
	f, err := w.fs.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := w.fs.Rename(tmp, name); err != nil {
		return err
	}
	return w.fs.SyncDir()
}

// Close closes the current segment.
func (w *WAL) Close() error { return w.seg.Close() }
