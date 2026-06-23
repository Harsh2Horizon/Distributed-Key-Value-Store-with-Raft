package raft

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// State is the role a Raft node currently plays.
type State int

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// Default timing parameters. Election timeouts are randomized in
// [ElectionTimeoutMin, ElectionTimeoutMax] to avoid split votes; the heartbeat
// interval must be comfortably smaller than the minimum election timeout so a
// healthy leader keeps followers from timing out.
const (
	DefaultHeartbeatInterval  = 100 * time.Millisecond
	DefaultElectionTimeoutMin = 400 * time.Millisecond
	DefaultElectionTimeoutMax = 800 * time.Millisecond
	tickInterval              = 15 * time.Millisecond
	rpcTimeout                = 1 * time.Second
)

// Config bundles everything a Raft node needs to start. Peers must include this
// node's own ID. ApplyCh receives committed entries and installed snapshots in
// log order and must be drained by the application, or replication stalls.
type Config struct {
	ID                 NodeID
	Peers              []NodeID
	Storage            Storage
	Transport          Transport
	ApplyCh            chan ApplyMsg
	HeartbeatInterval  time.Duration
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	Logger             *log.Logger
}

// Raft is a single node participating in a Raft cluster. All mutable state is
// guarded by mu; helper methods whose names imply they hold the lock are
// documented as such. Network RPCs are always issued from goroutines that do
// not hold mu, so a slow or hung peer can never block the state machine.
type Raft struct {
	mu        sync.Mutex
	id        NodeID
	peers     []NodeID
	storage   Storage
	transport Transport
	applyCh   chan ApplyMsg
	logger    *log.Logger

	// Persistent state (must survive restarts; flushed via persist()).
	currentTerm int
	votedFor    NodeID // "" means "not yet voted this term"
	log         *raftLog

	// Volatile state on all servers.
	state       State
	commitIndex int
	lastApplied int
	leaderID    NodeID

	// Volatile state on leaders, reset on each election win.
	nextIndex  map[NodeID]int
	matchIndex map[NodeID]int

	// Latest snapshot bytes, cached so the leader can serve InstallSnapshot
	// without a Storage read on every send.
	snapshot []byte

	// Snapshot pending delivery to the application via the applier goroutine.
	pendingSnapshot      []byte
	pendingSnapshotIndex int
	pendingSnapshotTerm  int

	// Timing.
	electionDeadline  time.Time
	lastLeaderContact time.Time // last time a valid leader RPC was received
	heartbeatInterval time.Duration
	electionMin       time.Duration
	electionMax       time.Duration
	rng               *rand.Rand

	applyCond *sync.Cond
	dead      int32
}

// New creates and starts a Raft node. It restores any previously persisted
// state from cfg.Storage, then launches the election, heartbeat, and apply
// goroutines. The node begins as a follower.
func New(cfg Config) (*Raft, error) {
	if cfg.ID == "" {
		return nil, fmt.Errorf("raft: Config.ID must be set")
	}
	if len(cfg.Peers) == 0 {
		return nil, fmt.Errorf("raft: Config.Peers must include at least this node")
	}
	if cfg.Storage == nil || cfg.Transport == nil || cfg.ApplyCh == nil {
		return nil, fmt.Errorf("raft: Storage, Transport and ApplyCh are required")
	}
	logger := cfg.Logger
	if logger == nil {
		logger = log.New(io.Discard, "", 0)
	}
	rf := &Raft{
		id:                cfg.ID,
		peers:             append([]NodeID(nil), cfg.Peers...),
		storage:           cfg.Storage,
		transport:         cfg.Transport,
		applyCh:           cfg.ApplyCh,
		logger:            logger,
		state:             Follower,
		votedFor:          "",
		log:               newLog(),
		nextIndex:         make(map[NodeID]int),
		matchIndex:        make(map[NodeID]int),
		heartbeatInterval: orDefault(cfg.HeartbeatInterval, DefaultHeartbeatInterval),
		electionMin:       orDefault(cfg.ElectionTimeoutMin, DefaultElectionTimeoutMin),
		electionMax:       orDefault(cfg.ElectionTimeoutMax, DefaultElectionTimeoutMax),
		rng:               rand.New(rand.NewSource(seed(cfg.ID))),
	}
	rf.applyCond = sync.NewCond(&rf.mu)

	if err := rf.readPersist(); err != nil {
		return nil, fmt.Errorf("raft: restoring persisted state: %w", err)
	}

	rf.mu.Lock()
	rf.resetElectionDeadline()
	rf.mu.Unlock()

	go rf.electionTicker()
	go rf.heartbeatTicker()
	go rf.applier()
	return rf, nil
}

// Start proposes a command for replication. If this node is the leader the
// command is appended to its log and replication begins immediately; the call
// returns the index the command will occupy if committed, the current term, and
// true. If this node is not the leader it returns (-1, term, false) and the
// caller should retry against the leader. A successful return does NOT mean the
// command is committed — the application learns that when the entry arrives on
// ApplyCh at the returned index.
func (rf *Raft) Start(command []byte) (index int, term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.state != Leader {
		return -1, rf.currentTerm, false
	}
	index = rf.log.lastIndex() + 1
	rf.log.append(LogEntry{Term: rf.currentTerm, Index: index, Command: command})
	rf.matchIndex[rf.id] = index
	rf.persist()
	rf.logger.Printf("%s: appended command at index %d term %d", rf.id, index, rf.currentTerm)
	rf.broadcastAppendEntries() // replicate without waiting for the next heartbeat
	return index, rf.currentTerm, true
}

// GetState reports the node's current term and whether it believes it is leader.
func (rf *Raft) GetState() (term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == Leader
}

// LeaderID returns the node's best guess at the current leader's ID, or "" if
// unknown. Useful for redirecting clients.
func (rf *Raft) LeaderID() NodeID {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.leaderID
}

// ID returns this node's identifier.
func (rf *Raft) ID() NodeID { return rf.id }

// RaftStateSize returns the size in bytes of the currently persisted hard
// state. Applications use it to decide when the log has grown large enough to
// warrant taking a snapshot.
func (rf *Raft) RaftStateSize() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return len(rf.encodeState())
}

// LastApplied returns the highest log index delivered to the application.
func (rf *Raft) LastApplied() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.lastApplied
}

// Kill stops the node's background goroutines. It is safe to call more than
// once. After Kill the node ignores all RPCs and proposals.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	rf.mu.Lock()
	rf.applyCond.Broadcast() // wake the applier so it can exit
	rf.mu.Unlock()
}

func (rf *Raft) killed() bool { return atomic.LoadInt32(&rf.dead) == 1 }

// becomeFollower steps down to follower at the given term. If term is higher
// than currentTerm it clears the vote and persists. The caller holds mu.
func (rf *Raft) becomeFollower(term int) {
	rf.state = Follower
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = ""
		rf.persist()
	}
}

// becomeLeader promotes a winning candidate to leader and initializes the
// per-peer replication bookkeeping. The caller holds mu.
func (rf *Raft) becomeLeader() {
	rf.state = Leader
	rf.leaderID = rf.id
	last := rf.log.lastIndex()
	for _, p := range rf.peers {
		rf.nextIndex[p] = last + 1 // optimistically assume the peer is caught up
		rf.matchIndex[p] = 0
	}
	rf.matchIndex[rf.id] = last
	rf.logger.Printf("%s: became leader for term %d (lastIndex=%d)", rf.id, rf.currentTerm, last)
	rf.broadcastAppendEntries() // assert leadership immediately
}

// resetElectionDeadline schedules the next election timeout at a random point
// in [electionMin, electionMax]. The caller holds mu.
func (rf *Raft) resetElectionDeadline() {
	d := rf.electionMin + time.Duration(rf.rng.Int63n(int64(rf.electionMax-rf.electionMin+1)))
	rf.electionDeadline = time.Now().Add(d)
}

// electionTicker fires elections whenever a non-leader has not heard from a
// leader (or granted a vote) before its randomized deadline.
func (rf *Raft) electionTicker() {
	for !rf.killed() {
		time.Sleep(tickInterval)
		rf.mu.Lock()
		if rf.state != Leader && time.Now().After(rf.electionDeadline) {
			rf.startElection()
		}
		rf.mu.Unlock()
	}
}

// heartbeatTicker periodically re-asserts leadership and drives catch-up
// replication for lagging followers.
func (rf *Raft) heartbeatTicker() {
	for !rf.killed() {
		time.Sleep(rf.heartbeatInterval)
		rf.mu.Lock()
		if rf.state == Leader {
			rf.broadcastAppendEntries()
		}
		rf.mu.Unlock()
	}
}

// applier delivers committed entries and installed snapshots to the application
// in strict log order. Running delivery in a single goroutine guarantees the
// application sees a totally ordered, gap-free stream and never observes a
// command before the snapshot that supersedes it.
func (rf *Raft) applier() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	for !rf.killed() {
		switch {
		case rf.pendingSnapshot != nil:
			msg := ApplyMsg{
				SnapshotValid: true,
				Snapshot:      rf.pendingSnapshot,
				SnapshotIndex: rf.pendingSnapshotIndex,
				SnapshotTerm:  rf.pendingSnapshotTerm,
			}
			rf.pendingSnapshot = nil
			idx := msg.SnapshotIndex
			rf.mu.Unlock()
			rf.applyCh <- msg
			rf.mu.Lock()
			if rf.lastApplied < idx {
				rf.lastApplied = idx
			}
			if rf.commitIndex < idx {
				rf.commitIndex = idx
			}
		case rf.lastApplied < rf.commitIndex && rf.lastApplied >= rf.log.base():
			rf.lastApplied++
			e := rf.log.at(rf.lastApplied)
			msg := ApplyMsg{
				CommandValid: true,
				Command:      e.Command,
				CommandIndex: e.Index,
				CommandTerm:  e.Term,
			}
			rf.mu.Unlock()
			rf.applyCh <- msg
			rf.mu.Lock()
		default:
			rf.applyCond.Wait()
		}
	}
}

// persist flushes hard state (currentTerm, votedFor, log) to Storage. The
// caller holds mu.
func (rf *Raft) persist() {
	if err := rf.storage.SaveState(rf.encodeState()); err != nil {
		rf.logger.Printf("%s: persist failed: %v", rf.id, err)
	}
}

// persistWithSnapshot atomically flushes hard state together with a new
// snapshot. The caller holds mu.
func (rf *Raft) persistWithSnapshot(snapshot []byte) {
	if err := rf.storage.SaveStateAndSnapshot(rf.encodeState(), snapshot); err != nil {
		rf.logger.Printf("%s: persist+snapshot failed: %v", rf.id, err)
	}
}

type persistentState struct {
	CurrentTerm int
	VotedFor    NodeID
	Entries     []LogEntry
}

func (rf *Raft) encodeState() []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	_ = enc.Encode(persistentState{
		CurrentTerm: rf.currentTerm,
		VotedFor:    rf.votedFor,
		Entries:     rf.log.entries,
	})
	return buf.Bytes()
}

// readPersist restores state saved by a previous incarnation of this node.
func (rf *Raft) readPersist() error {
	state, err := rf.storage.ReadState()
	if err != nil {
		return err
	}
	snapshot, err := rf.storage.ReadSnapshot()
	if err != nil {
		return err
	}
	rf.snapshot = snapshot

	if len(state) == 0 {
		return nil // fresh node
	}
	var ps persistentState
	if err := gob.NewDecoder(bytes.NewReader(state)).Decode(&ps); err != nil {
		return err
	}
	rf.currentTerm = ps.CurrentTerm
	rf.votedFor = ps.VotedFor
	if len(ps.Entries) > 0 {
		rf.log.entries = ps.Entries
	}
	// Everything up to the snapshot boundary is already durable and was applied
	// before the snapshot was taken; start applying from there.
	rf.commitIndex = rf.log.base()
	rf.lastApplied = rf.log.base()
	rf.logger.Printf("%s: restored term=%d votedFor=%q base=%d lastIndex=%d",
		rf.id, rf.currentTerm, rf.votedFor, rf.log.base(), rf.log.lastIndex())
	return nil
}

func orDefault(d, def time.Duration) time.Duration {
	if d <= 0 {
		return def
	}
	return d
}

func seed(id NodeID) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(id))
	return int64(h.Sum64()) ^ time.Now().UnixNano()
}

// rpcContext returns a context with the standard per-RPC timeout.
func rpcContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), rpcTimeout)
}
