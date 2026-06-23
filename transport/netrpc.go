// Package transport implements raft.Transport and the matching server side over
// TCP using the standard library's net/rpc with gob encoding. The Raft core
// depends only on the raft.Transport interface, so this package can be swapped
// for the in-memory test network without touching consensus code.
package transport

import (
	"context"
	"fmt"
	"net"
	"net/rpc"
	"sync"
	"time"

	"raftkv/raft"
)

// Service is the net/rpc receiver that adapts incoming calls to a
// raft.RPCHandler. net/rpc requires exported methods with the signature
// func(args, *reply) error, which these thin wrappers provide.
type Service struct{ h raft.RPCHandler }

func (s *Service) RequestVote(args *raft.RequestVoteArgs, reply *raft.RequestVoteReply) error {
	return s.h.HandleRequestVote(args, reply)
}

func (s *Service) AppendEntries(args *raft.AppendEntriesArgs, reply *raft.AppendEntriesReply) error {
	return s.h.HandleAppendEntries(args, reply)
}

func (s *Service) InstallSnapshot(args *raft.InstallSnapshotArgs, reply *raft.InstallSnapshotReply) error {
	return s.h.HandleInstallSnapshot(args, reply)
}

// Server accepts inbound Raft RPCs on a TCP listener and dispatches them to the
// registered handler.
type Server struct {
	ln     net.Listener
	rpcSrv *rpc.Server
}

// Serve starts listening on addr and routing Raft RPCs to h. It returns once
// the listener is open; connections are served in the background until Close.
func Serve(addr string, h raft.RPCHandler) (*Server, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("transport: listen %s: %w", addr, err)
	}
	return ServeOn(ln, h)
}

// ServeOn serves Raft RPCs on an already-bound listener. This lets a cluster
// bind all listeners first (to discover ephemeral ports), wire up peer
// addresses, and only then start accepting — convenient for tests.
func ServeOn(ln net.Listener, h raft.RPCHandler) (*Server, error) {
	rpcSrv := rpc.NewServer()
	if err := rpcSrv.RegisterName("Raft", &Service{h: h}); err != nil {
		return nil, err
	}
	s := &Server{ln: ln, rpcSrv: rpcSrv}
	go s.acceptLoop()
	return s, nil
}

// Addr returns the actual listening address (useful when addr requested port 0).
func (s *Server) Addr() string { return s.ln.Addr().String() }

func (s *Server) acceptLoop() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return // listener closed
		}
		go s.rpcSrv.ServeConn(conn)
	}
}

func (s *Server) Close() error { return s.ln.Close() }

// Transport is the outbound side: it dials peers on demand, caches one
// connection per peer, and reconnects after a failure. Peer NodeIDs are
// resolved to TCP addresses via the supplied map.
type Transport struct {
	mu      sync.Mutex
	addrs   map[raft.NodeID]string
	clients map[raft.NodeID]*rpc.Client
	timeout time.Duration
}

var _ raft.Transport = (*Transport)(nil)

// NewTransport creates a Transport that resolves peers using addrs.
func NewTransport(addrs map[raft.NodeID]string) *Transport {
	cp := make(map[raft.NodeID]string, len(addrs))
	for k, v := range addrs {
		cp[k] = v
	}
	return &Transport{
		addrs:   cp,
		clients: make(map[raft.NodeID]*rpc.Client),
		timeout: 1 * time.Second,
	}
}

func (t *Transport) SendRequestVote(ctx context.Context, target raft.NodeID, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	reply := &raft.RequestVoteReply{}
	return reply, t.call(ctx, target, "Raft.RequestVote", args, reply)
}

func (t *Transport) SendAppendEntries(ctx context.Context, target raft.NodeID, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	reply := &raft.AppendEntriesReply{}
	return reply, t.call(ctx, target, "Raft.AppendEntries", args, reply)
}

func (t *Transport) SendInstallSnapshot(ctx context.Context, target raft.NodeID, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	reply := &raft.InstallSnapshotReply{}
	return reply, t.call(ctx, target, "Raft.InstallSnapshot", args, reply)
}

// call performs one RPC, honoring ctx cancellation/timeout. net/rpc has no
// native context support, so we run the call asynchronously and race it against
// the context. A failed call drops the cached client so the next attempt
// redials.
func (t *Transport) call(ctx context.Context, target raft.NodeID, method string, args, reply any) error {
	client, err := t.clientFor(target)
	if err != nil {
		return err
	}
	call := client.Go(method, args, reply, make(chan *rpc.Call, 1))
	select {
	case <-ctx.Done():
		return ctx.Err()
	case done := <-call.Done:
		if done.Error != nil {
			t.drop(target, client)
			return done.Error
		}
		return nil
	}
}

func (t *Transport) clientFor(target raft.NodeID) (*rpc.Client, error) {
	t.mu.Lock()
	if c, ok := t.clients[target]; ok {
		t.mu.Unlock()
		return c, nil
	}
	addr, ok := t.addrs[target]
	t.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("transport: unknown peer %q", target)
	}

	conn, err := net.DialTimeout("tcp", addr, t.timeout)
	if err != nil {
		return nil, err
	}
	c := rpc.NewClient(conn)

	t.mu.Lock()
	defer t.mu.Unlock()
	// Another goroutine may have dialed concurrently; keep the first winner.
	if existing, ok := t.clients[target]; ok {
		c.Close()
		return existing, nil
	}
	t.clients[target] = c
	return c, nil
}

func (t *Transport) drop(target raft.NodeID, client *rpc.Client) {
	t.mu.Lock()
	if t.clients[target] == client {
		delete(t.clients, target)
	}
	t.mu.Unlock()
	client.Close()
}

// Close shuts down all cached peer connections.
func (t *Transport) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for id, c := range t.clients {
		c.Close()
		delete(t.clients, id)
	}
}
