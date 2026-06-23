// Package kv implements a linearizable, replicated key-value store on top of the
// raft package. Client operations are encoded as commands, replicated through
// Raft, and applied to a deterministic in-memory state machine in log order.
package kv

import (
	"bytes"
	"encoding/gob"
)

// OpType enumerates the supported state-machine operations.
type OpType uint8

const (
	OpGet OpType = iota
	OpPut
	OpDelete
	OpCAS // compare-and-swap: set Key to Value only if it currently equals Compare
)

// Op is a single client operation. It is the unit replicated through Raft.
//
// ClientID and Seq provide exactly-once semantics: a client stamps each
// mutating request with a stable ID and a strictly increasing sequence number,
// so the state machine can detect and ignore a duplicate that arises when a
// client retries a request whose response was lost (e.g. across a leader
// change). Without this, a retried Put after a failover could be applied twice.
type Op struct {
	Type     OpType
	Key      string
	Value    string
	Compare  string // expected current value for OpCAS
	ClientID string
	Seq      uint64
}

// OpResult is the outcome of applying an Op to the state machine.
type OpResult struct {
	Value  string // current/last value for Get; for CAS the value at time of apply
	Found  bool   // whether the key existed (Get) / CAS succeeded
	Err    string // non-empty on application-level error
}

func encodeOp(op Op) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(op); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodeOp(b []byte) (Op, error) {
	var op Op
	err := gob.NewDecoder(bytes.NewReader(b)).Decode(&op)
	return op, err
}

func (t OpType) isMutating() bool { return t != OpGet }
