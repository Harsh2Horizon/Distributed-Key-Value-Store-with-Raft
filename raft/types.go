// Package raft implements the Raft consensus algorithm (Ongaro & Ousterhout,
// "In Search of an Understandable Consensus Algorithm", 2014).
//
// The implementation is deliberately decoupled from I/O: a Raft node talks to
// its peers through the Transport interface and persists state through the
// Storage interface. This makes the consensus core fully testable with an
// in-memory network that can drop, delay, and partition messages, while the
// same code runs over real TCP in production.
//
// Committed log entries are delivered to the application state machine in order
// on the ApplyCh channel. The application treats each command as an opaque byte
// slice; Raft never inspects command contents.
package raft

// NodeID uniquely identifies a node within a cluster. It is an opaque string so
// callers may use logical names ("node-1") or network addresses; the Transport
// is responsible for resolving an ID to a concrete endpoint.
type NodeID string

// LogEntry is a single record in the replicated log. Index is the entry's
// absolute position in the log (1-based; index 0 is reserved for the empty
// sentinel / snapshot boundary). Storing the index inside every entry keeps the
// snapshot-offset arithmetic local and self-describing.
type LogEntry struct {
	Term    int
	Index   int
	Command []byte // opaque application command; nil for the index-0 sentinel
}

// ApplyMsg is delivered on the ApplyCh when an entry is committed, or when a
// snapshot installed from the leader should replace the state machine's state.
// Exactly one of CommandValid / SnapshotValid is true.
type ApplyMsg struct {
	// Committed command.
	CommandValid bool
	Command      []byte
	CommandIndex int
	CommandTerm  int

	// Snapshot to install (received via InstallSnapshot from the leader).
	SnapshotValid bool
	Snapshot      []byte
	SnapshotIndex int
	SnapshotTerm  int
}

// RequestVoteArgs are the arguments for the RequestVote RPC (§5.2, §5.4).
//
// PreVote distinguishes a pre-election straw poll from a real vote. During a
// pre-vote the candidate has NOT incremented its term and Term carries the term
// it *would* contest; a voter answers hypothetically without mutating its own
// term or vote. This prevents a node that was partitioned (and has been racking
// up failed elections) from disrupting a healthy leader when it rejoins. See
// Ongaro's thesis §9.6 (Preventing disruptions when a server rejoins).
type RequestVoteArgs struct {
	Term         int
	CandidateID  NodeID
	LastLogIndex int
	LastLogTerm  int
	PreVote      bool
}

// RequestVoteReply is the response to a RequestVote RPC.
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// AppendEntriesArgs are the arguments for the AppendEntries RPC (§5.3). An
// empty Entries slice serves as a heartbeat.
type AppendEntriesArgs struct {
	Term         int
	LeaderID     NodeID
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

// AppendEntriesReply is the response to an AppendEntries RPC. ConflictIndex and
// ConflictTerm implement the fast log-backtracking optimization described in
// the Raft paper's §5.3 discussion, letting the leader skip a whole term's
// worth of conflicting entries per round trip instead of decrementing by one.
type AppendEntriesReply struct {
	Term    int
	Success bool

	ConflictIndex int
	ConflictTerm  int
}

// InstallSnapshotArgs are the arguments for the InstallSnapshot RPC (§7). This
// implementation sends the snapshot in a single message rather than chunking.
type InstallSnapshotArgs struct {
	Term              int
	LeaderID          NodeID
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

// InstallSnapshotReply is the response to an InstallSnapshot RPC.
type InstallSnapshotReply struct {
	Term int
}
