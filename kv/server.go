package kv

import (
	"errors"
	"sync"
	"time"

	"raftkv/raft"
)

// Errors returned by the KVServer to clients.
var (
	// ErrNotLeader indicates this node is not the leader; the caller should
	// retry against LeaderHint (which may be empty if unknown).
	ErrNotLeader = errors.New("not leader")
	// ErrTimeout indicates the operation did not commit in time; it may or may
	// not eventually commit, so clients must retry idempotently (which the
	// ClientID/Seq dedup makes safe).
	ErrTimeout = errors.New("operation timed out")
)

const applyWaitTimeout = 3 * time.Second

// KVServer is a single replica of the key-value service. It owns a Raft node and
// the deterministic Store, funnels client operations through the log, and waits
// for them to be applied before replying.
type KVServer struct {
	rf      *raft.Raft
	store   *Store
	storage raft.Storage
	applyCh chan raft.ApplyMsg

	maxRaftState int // snapshot when the persisted Raft state exceeds this (0 = never)

	mu          sync.Mutex
	lastApplied int
	// waiters maps a log index to the channel awaiting that entry's application.
	// Only the leader registers waiters (only it serves client requests).
	waiters map[int]chan applyResult
}

type applyResult struct {
	op  Op
	res OpResult
}

// Config configures a KVServer.
type Config struct {
	Raft         *raft.Raft
	Storage      raft.Storage
	ApplyCh      chan raft.ApplyMsg
	MaxRaftState int
}

// New creates a KVServer. It restores the state machine from any persisted
// snapshot BEFORE consuming the apply stream, so that entries replayed after the
// snapshot boundary are applied on top of correct state. The caller must have
// created cfg.Raft with the same cfg.ApplyCh and cfg.Storage.
func New(cfg Config) (*KVServer, error) {
	kv := &KVServer{
		rf:           cfg.Raft,
		store:        NewStore(),
		storage:      cfg.Storage,
		applyCh:      cfg.ApplyCh,
		maxRaftState: cfg.MaxRaftState,
		waiters:      make(map[int]chan applyResult),
	}
	snap, err := cfg.Storage.ReadSnapshot()
	if err != nil {
		return nil, err
	}
	if len(snap) > 0 {
		kv.store.Restore(snap)
		kv.lastApplied = cfg.Raft.LastApplied()
	}
	go kv.applyLoop()
	return kv, nil
}

// Get reads a key linearizably by routing the read through the log, so it
// reflects every write committed before it. (A leader-lease / ReadIndex
// optimization could avoid the log write; routing through the log is the
// simplest provably-correct approach.)
func (kv *KVServer) Get(key string) (value string, found bool, err error) {
	res, err := kv.propose(Op{Type: OpGet, Key: key})
	if err != nil {
		return "", false, err
	}
	return res.Value, res.Found, nil
}

// Put sets key to value. clientID/seq enable exactly-once application across
// retries; pass an empty clientID for fire-and-forget (at-least-once) writes.
func (kv *KVServer) Put(key, value, clientID string, seq uint64) error {
	_, err := kv.propose(Op{Type: OpPut, Key: key, Value: value, ClientID: clientID, Seq: seq})
	return err
}

// Delete removes key.
func (kv *KVServer) Delete(key, clientID string, seq uint64) error {
	_, err := kv.propose(Op{Type: OpDelete, Key: key, ClientID: clientID, Seq: seq})
	return err
}

// CAS sets key to value only if its current value equals compare. It reports
// whether the swap happened.
func (kv *KVServer) CAS(key, compare, value, clientID string, seq uint64) (bool, error) {
	res, err := kv.propose(Op{Type: OpCAS, Key: key, Value: value, Compare: compare, ClientID: clientID, Seq: seq})
	if err != nil {
		return false, err
	}
	return res.Found, nil
}

// LeaderHint returns the ID of the believed leader, for client redirection.
func (kv *KVServer) LeaderHint() raft.NodeID { return kv.rf.LeaderID() }

// propose submits op to Raft and blocks until the entry at its assigned index is
// applied (or times out / leadership is lost). It verifies that the entry which
// actually committed at that index is the very op submitted; if a leadership
// change replaced it, the client is told to retry.
func (kv *KVServer) propose(op Op) (OpResult, error) {
	cmd, err := encodeOp(op)
	if err != nil {
		return OpResult{}, err
	}
	index, _, isLeader := kv.rf.Start(cmd)
	if !isLeader {
		return OpResult{}, ErrNotLeader
	}

	ch := make(chan applyResult, 1)
	kv.mu.Lock()
	kv.waiters[index] = ch
	kv.mu.Unlock()

	defer func() {
		kv.mu.Lock()
		delete(kv.waiters, index)
		kv.mu.Unlock()
	}()

	select {
	case applied := <-ch:
		if !sameRequest(applied.op, op) {
			// A different command committed at this index: we lost leadership
			// between Start and commit. Safe to retry (dedup guards re-apply).
			return OpResult{}, ErrNotLeader
		}
		return applied.res, nil
	case <-time.After(applyWaitTimeout):
		return OpResult{}, ErrTimeout
	}
}

// sameRequest reports whether two ops are the same client request. For mutating
// ops the ClientID/Seq pair is authoritative; reads carry no identity, so they
// are matched structurally.
func sameRequest(a, b Op) bool {
	if a.Type != b.Type {
		return false
	}
	if a.Type.isMutating() && a.ClientID != "" {
		return a.ClientID == b.ClientID && a.Seq == b.Seq
	}
	return a.Key == b.Key && a.Value == b.Value && a.Compare == b.Compare
}

// applyLoop consumes committed entries and snapshots from Raft in order,
// applies them to the state machine, wakes any waiting client, and triggers log
// compaction once the persisted state grows too large.
func (kv *KVServer) applyLoop() {
	for msg := range kv.applyCh {
		switch {
		case msg.SnapshotValid:
			kv.mu.Lock()
			kv.store.Restore(msg.Snapshot)
			kv.lastApplied = msg.SnapshotIndex
			kv.mu.Unlock()

		case msg.CommandValid:
			op, err := decodeOp(msg.Command)
			kv.mu.Lock()
			if msg.CommandIndex <= kv.lastApplied {
				kv.mu.Unlock()
				continue // already applied (e.g. snapshot covered it)
			}
			var res OpResult
			if err == nil {
				res = kv.store.Apply(op)
			} else {
				res = OpResult{Err: "decode error"}
			}
			kv.lastApplied = msg.CommandIndex
			if ch, ok := kv.waiters[msg.CommandIndex]; ok {
				ch <- applyResult{op: op, res: res}
			}
			kv.mu.Unlock()

			kv.maybeSnapshot(msg.CommandIndex)
		}
	}
}

// maybeSnapshot asks Raft to compact the log if the persisted state has grown
// past the configured threshold.
func (kv *KVServer) maybeSnapshot(index int) {
	if kv.maxRaftState <= 0 || kv.rf.RaftStateSize() < kv.maxRaftState {
		return
	}
	kv.mu.Lock()
	snapshot := kv.store.Snapshot()
	kv.mu.Unlock()
	kv.rf.Snapshot(index, snapshot)
}
