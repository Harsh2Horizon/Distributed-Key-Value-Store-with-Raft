package kv

import (
	"bytes"
	"encoding/gob"
)

// Store is the deterministic state machine behind the replicated log. It holds
// the key-value map plus per-client dedup metadata. It is NOT safe for
// concurrent use; the KVServer applies operations from a single goroutine, which
// is what makes the state machine deterministic across replicas.
type Store struct {
	data    map[string]string
	lastSeq map[string]uint64   // clientID -> highest applied mutating Seq
	lastRes map[string]OpResult // clientID -> result of that Seq, for duplicate replies
}

// NewStore returns an empty Store.
func NewStore() *Store {
	return &Store{
		data:    make(map[string]string),
		lastSeq: make(map[string]uint64),
		lastRes: make(map[string]OpResult),
	}
}

// Apply executes op against the state machine and returns its result. Mutating
// operations are deduplicated by (ClientID, Seq): a replayed request returns the
// remembered result without mutating state again. Read operations are pure and
// always execute. Apply is deterministic — given the same starting state and op
// sequence every replica produces identical results.
func (s *Store) Apply(op Op) OpResult {
	if op.Type.isMutating() && op.ClientID != "" {
		if op.Seq <= s.lastSeq[op.ClientID] {
			return s.lastRes[op.ClientID] // duplicate: return the cached outcome
		}
	}

	var res OpResult
	switch op.Type {
	case OpGet:
		v, ok := s.data[op.Key]
		res = OpResult{Value: v, Found: ok}
	case OpPut:
		s.data[op.Key] = op.Value
		res = OpResult{Found: true}
	case OpDelete:
		_, ok := s.data[op.Key]
		delete(s.data, op.Key)
		res = OpResult{Found: ok}
	case OpCAS:
		cur, ok := s.data[op.Key]
		if ok && cur == op.Compare {
			s.data[op.Key] = op.Value
			res = OpResult{Value: op.Value, Found: true}
		} else {
			res = OpResult{Value: cur, Found: false}
		}
	default:
		res = OpResult{Err: "unknown op type"}
	}

	if op.Type.isMutating() && op.ClientID != "" {
		s.lastSeq[op.ClientID] = op.Seq
		s.lastRes[op.ClientID] = res
	}
	return res
}

// snapshotData is the serializable form of the entire state machine, including
// the dedup tables so that exactly-once semantics survive log compaction.
type snapshotData struct {
	Data    map[string]string
	LastSeq map[string]uint64
	LastRes map[string]OpResult
}

// Snapshot serializes the full state machine for Raft to persist and ship to
// lagging followers.
func (s *Store) Snapshot() []byte {
	var buf bytes.Buffer
	_ = gob.NewEncoder(&buf).Encode(snapshotData{
		Data:    s.data,
		LastSeq: s.lastSeq,
		LastRes: s.lastRes,
	})
	return buf.Bytes()
}

// Restore replaces the state machine's contents with a previously taken
// snapshot. A nil/empty snapshot resets to empty state.
func (s *Store) Restore(b []byte) {
	s.data = make(map[string]string)
	s.lastSeq = make(map[string]uint64)
	s.lastRes = make(map[string]OpResult)
	if len(b) == 0 {
		return
	}
	var sd snapshotData
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&sd); err != nil {
		return
	}
	if sd.Data != nil {
		s.data = sd.Data
	}
	if sd.LastSeq != nil {
		s.lastSeq = sd.LastSeq
	}
	if sd.LastRes != nil {
		s.lastRes = sd.LastRes
	}
}
