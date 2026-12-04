// Package wal implements a checksummed write-ahead log plus snapshot files
// for Raft durable state, on top of a small filesystem interface so the same
// code runs against the simulator's crashable disk and a real directory.
package wal

import (
	"errors"
	"os"
	"path/filepath"
	"sort"
)

// File is an append-only handle.
type File interface {
	Write(p []byte) (int, error)
	Sync() error
	Close() error
}

// FS is the minimal filesystem the WAL needs. Names are flat (no directories).
type FS interface {
	// Create creates or truncates name for appending.
	Create(name string) (File, error)
	ReadFile(name string) ([]byte, error)
	Rename(oldName, newName string) error
	Remove(name string) error
	List() ([]string, error)
	// SyncDir makes creates/renames/removes durable.
	SyncDir() error
}

// OSFS is an FS rooted at a real directory.
type OSFS struct{ Dir string }

// NewOSFS creates dir if needed.
func NewOSFS(dir string) (*OSFS, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &OSFS{Dir: dir}, nil
}

func (f *OSFS) path(n string) string { return filepath.Join(f.Dir, n) }

func (f *OSFS) Create(name string) (File, error) {
	return os.OpenFile(f.path(name), os.O_CREATE|os.O_TRUNC|os.O_WRONLY|os.O_APPEND, 0o644)
}

func (f *OSFS) ReadFile(name string) ([]byte, error) { return os.ReadFile(f.path(name)) }

func (f *OSFS) Rename(o, n string) error { return os.Rename(f.path(o), f.path(n)) }

func (f *OSFS) Remove(name string) error {
	err := os.Remove(f.path(name))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (f *OSFS) List() ([]string, error) {
	ents, err := os.ReadDir(f.Dir)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range ents {
		if !e.IsDir() {
			out = append(out, e.Name())
		}
	}
	sort.Strings(out)
	return out, nil
}

func (f *OSFS) SyncDir() error {
	d, err := os.Open(f.Dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}
