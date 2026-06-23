package raft

import "sync"

// Storage durably persists the two pieces of state Raft must not lose across a
// crash: the encoded "hard state" (currentTerm, votedFor, log) and the latest
// snapshot. The implementation is responsible for writing atomically — a torn
// write that loses already-acknowledged state would violate Raft's safety
// guarantees.
//
// SaveState persists hard state only (the common case on every term change or
// log append). SaveStateAndSnapshot persists both atomically, used when the log
// is compacted so that the truncated log and its snapshot can never disagree.
type Storage interface {
	SaveState(state []byte) error
	SaveStateAndSnapshot(state, snapshot []byte) error
	ReadState() ([]byte, error)
	ReadSnapshot() ([]byte, error)
}

// MemoryStorage is a volatile, race-safe Storage used in tests. It keeps the
// most recent state and snapshot in memory; restarting a node backed by the
// same MemoryStorage instance simulates a crash/recover with a persistent disk.
type MemoryStorage struct {
	mu       sync.Mutex
	state    []byte
	snapshot []byte
}

// NewMemoryStorage returns an empty in-memory Storage.
func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{} }

func (m *MemoryStorage) SaveState(state []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = clone(state)
	return nil
}

func (m *MemoryStorage) SaveStateAndSnapshot(state, snapshot []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = clone(state)
	m.snapshot = clone(snapshot)
	return nil
}

func (m *MemoryStorage) ReadState() ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return clone(m.state), nil
}

func (m *MemoryStorage) ReadSnapshot() ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return clone(m.snapshot), nil
}

func clone(b []byte) []byte {
	if b == nil {
		return nil
	}
	c := make([]byte, len(b))
	copy(c, b)
	return c
}
