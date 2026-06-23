package raft

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"math/rand"
	"sync"
)

// inmemNetwork is an in-process message fabric used by tests. It routes RPCs
// between RPCHandlers and can sever connectivity to model crashes and network
// partitions. Every message is gob round-tripped, which both models real
// serialization and catches accidental aliasing between a sender's live state
// and the slices it puts on the wire.
type inmemNetwork struct {
	mu       sync.Mutex
	handlers map[NodeID]RPCHandler
	present  map[NodeID]bool // false => node isolated from the network
	group    map[NodeID]int  // nodes in different groups cannot communicate
	rng      *rand.Rand
}

func newInmemNetwork() *inmemNetwork {
	return &inmemNetwork{
		handlers: make(map[NodeID]RPCHandler),
		present:  make(map[NodeID]bool),
		group:    make(map[NodeID]int),
		rng:      rand.New(rand.NewSource(1)),
	}
}

func (n *inmemNetwork) register(id NodeID, h RPCHandler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[id] = h
	n.present[id] = true
	n.group[id] = 0
}

// setPresent toggles whether a node can reach or be reached by the network,
// modeling a clean partition of a single node.
func (n *inmemNetwork) setPresent(id NodeID, up bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.present[id] = up
	n.group[id] = 0
}

// partition assigns nodes to communication groups; only nodes in the same group
// can exchange messages. Any node not listed stays in group 0.
func (n *inmemNetwork) partition(groups ...[]NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for id := range n.group {
		n.group[id] = 0
	}
	for gi, g := range groups {
		for _, id := range g {
			n.group[id] = gi + 1
		}
	}
}

func (n *inmemNetwork) heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	for id := range n.group {
		n.group[id] = 0
		n.present[id] = true
	}
}

func (n *inmemNetwork) isPresent(id NodeID) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.present[id]
}

func (n *inmemNetwork) reachable(from, to NodeID) (RPCHandler, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.present[from] || !n.present[to] || n.group[from] != n.group[to] {
		return nil, false
	}
	return n.handlers[to], true
}

func (n *inmemNetwork) transport(self NodeID) Transport {
	return &inmemTransport{net: n, self: self}
}

type inmemTransport struct {
	net  *inmemNetwork
	self NodeID
}

var errUnreachable = fmt.Errorf("inmem: peer unreachable")

func (t *inmemTransport) SendRequestVote(ctx context.Context, target NodeID, args *RequestVoteArgs) (*RequestVoteReply, error) {
	h, ok := t.net.reachable(t.self, target)
	if !ok {
		return nil, errUnreachable
	}
	reply := &RequestVoteReply{}
	if err := h.HandleRequestVote(wireCopy(args), reply); err != nil {
		return nil, err
	}
	return wireCopy(reply), nil
}

func (t *inmemTransport) SendAppendEntries(ctx context.Context, target NodeID, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	h, ok := t.net.reachable(t.self, target)
	if !ok {
		return nil, errUnreachable
	}
	reply := &AppendEntriesReply{}
	if err := h.HandleAppendEntries(wireCopy(args), reply); err != nil {
		return nil, err
	}
	return wireCopy(reply), nil
}

func (t *inmemTransport) SendInstallSnapshot(ctx context.Context, target NodeID, args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	h, ok := t.net.reachable(t.self, target)
	if !ok {
		return nil, errUnreachable
	}
	reply := &InstallSnapshotReply{}
	if err := h.HandleInstallSnapshot(wireCopy(args), reply); err != nil {
		return nil, err
	}
	return wireCopy(reply), nil
}

// wireCopy deep-copies a gob-serializable value, modeling the wire boundary so
// that handlers can never observe (or mutate) the sender's live memory.
func wireCopy[T any](v *T) *T {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		panic(err)
	}
	out := new(T)
	if err := gob.NewDecoder(&buf).Decode(out); err != nil {
		panic(err)
	}
	return out
}
