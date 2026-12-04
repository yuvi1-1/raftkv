package sim

import (
	"os"
	"sort"

	"github.com/yuvi1-1/raftkv/wal"
)

// Disk is a simulated disk implementing wal.FS.
//
// File contents are append-only between Create calls. Each file tracks how
// many bytes have been fsynced. On Crash, every file keeps its synced bytes
// plus (if torn writes are enabled) a random prefix of the unsynced tail,
// possibly with a corrupted byte — modelling a power cut in the middle of a
// write. Metadata operations (create, rename, remove) are modelled as
// immediately durable.
type Disk struct {
	k     *kernel
	files map[string]*simFile
	torn  bool

	Syncs       int
	LostBytes   int
	Corruptions int
}

type simFile struct {
	data   []byte
	synced int
}

func newDisk(k *kernel, torn bool) *Disk {
	return &Disk{k: k, files: map[string]*simFile{}, torn: torn}
}

type simHandle struct {
	d      *Disk
	f      *simFile
	closed bool
}

func (h *simHandle) Write(p []byte) (int, error) {
	if h.closed {
		return 0, os.ErrClosed
	}
	h.f.data = append(h.f.data, p...)
	return len(p), nil
}

func (h *simHandle) Sync() error {
	if h.closed {
		return os.ErrClosed
	}
	h.f.synced = len(h.f.data)
	h.d.Syncs++
	return nil
}

func (h *simHandle) Close() error { h.closed = true; return nil }

func (d *Disk) Create(name string) (wal.File, error) {
	f := &simFile{}
	d.files[name] = f
	return &simHandle{d: d, f: f}, nil
}

func (d *Disk) ReadFile(name string) ([]byte, error) {
	f, ok := d.files[name]
	if !ok {
		return nil, os.ErrNotExist
	}
	return append([]byte(nil), f.data...), nil
}

func (d *Disk) Rename(o, n string) error {
	f, ok := d.files[o]
	if !ok {
		return os.ErrNotExist
	}
	delete(d.files, o)
	d.files[n] = f
	return nil
}

func (d *Disk) Remove(name string) error {
	delete(d.files, name)
	return nil
}

func (d *Disk) List() ([]string, error) {
	out := make([]string, 0, len(d.files))
	for n := range d.files {
		out = append(out, n)
	}
	sort.Strings(out)
	return out, nil
}

func (d *Disk) SyncDir() error { return nil }

// Crash discards unsynced data.
func (d *Disk) Crash() {
	names, _ := d.List() // sorted: deterministic
	for _, n := range names {
		f := d.files[n]
		unsynced := len(f.data) - f.synced
		if unsynced == 0 {
			continue
		}
		keep := 0
		if d.torn {
			keep = d.k.rng.IntN(unsynced + 1)
		}
		d.LostBytes += unsynced - keep
		nd := append([]byte(nil), f.data[:f.synced+keep]...)
		if d.torn && keep > 0 && d.k.chance(0.2) {
			nd[f.synced+d.k.rng.IntN(keep)] ^= 0xff
			d.Corruptions++
		}
		f.data = nd
		f.synced = len(nd)
	}
}

var _ wal.FS = (*Disk)(nil)
