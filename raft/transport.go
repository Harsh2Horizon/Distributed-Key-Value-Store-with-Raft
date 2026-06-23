package raft

import "context"

// Transport is the outbound side of inter-node communication: it sends an RPC
// to a peer identified by NodeID and returns the peer's reply. A non-nil error
// means the RPC did not complete (peer unreachable, timed out, or the link is
// partitioned) and the reply must be ignored. Implementations are expected to
// apply their own per-call timeout; Raft treats a slow peer the same as a dead
// one and simply retries on the next heartbeat.
type Transport interface {
	SendRequestVote(ctx context.Context, target NodeID, args *RequestVoteArgs) (*RequestVoteReply, error)
	SendAppendEntries(ctx context.Context, target NodeID, args *AppendEntriesArgs) (*AppendEntriesReply, error)
	SendInstallSnapshot(ctx context.Context, target NodeID, args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
}

// RPCHandler is the inbound side: it processes RPCs arriving from peers. *Raft
// implements this interface, and a server-side Transport (e.g. the TCP listener
// or the in-memory test network) dispatches decoded requests to it.
type RPCHandler interface {
	HandleRequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error
	HandleAppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error
	HandleInstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) error
}
