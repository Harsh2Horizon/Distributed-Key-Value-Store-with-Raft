// Package storage provides a durable, crash-safe implementation of
// raft.Storage backed by the local filesystem.
package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"raftkv/raft"
)

// FileStorage persists Raft hard state and snapshots as two files in a data
// directory. Every write goes to a temporary file that is fsync'd and then
// atomically renamed over the destination, so a crash can never expose a torn
// or partially written file — a reader always sees either the old contents or
// the new contents in full.
//
// When both state and snapshot change together (log compaction), the snapshot
// is written first. If a crash interrupts the pair, recovery sees a snapshot
// that is at least as new as the (un-truncated) log, never a truncated log
// missing entries — preserving Raft's durability guarantee.
type FileStorage struct {
	mu       sync.Mutex
	dir      string
	stateF   string
	snapF    string
}

var _ raft.Storage = (*FileStorage)(nil)

// Open creates (if necessary) and returns a FileStorage rooted at dir.
func Open(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("storage: creating %s: %w", dir, err)
	}
	return &FileStorage{
		dir:    dir,
		stateF: filepath.Join(dir, "state.bin"),
		snapF:  filepath.Join(dir, "snapshot.bin"),
	}, nil
}

func (f *FileStorage) SaveState(state []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.atomicWrite(f.stateF, state)
}

func (f *FileStorage) SaveStateAndSnapshot(state, snapshot []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.atomicWrite(f.snapF, snapshot); err != nil {
		return err
	}
	return f.atomicWrite(f.stateF, state)
}

func (f *FileStorage) ReadState() ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return readOrEmpty(f.stateF)
}

func (f *FileStorage) ReadSnapshot() ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return readOrEmpty(f.snapF)
}

func readOrEmpty(path string) ([]byte, error) {
	b, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	return b, err
}

// atomicWrite writes data to path durably: temp file -> fsync -> rename ->
// fsync(dir). The directory fsync ensures the rename itself is durable.
func (f *FileStorage) atomicWrite(path string, data []byte) error {
	tmp, err := os.CreateTemp(f.dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) // no-op once the rename succeeds

	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	return syncDir(f.dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
