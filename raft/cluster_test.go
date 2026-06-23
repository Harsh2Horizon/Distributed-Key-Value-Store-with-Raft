package raft

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
	"time"
)

// cluster wires up n Raft nodes over an inmemNetwork and tracks what each node
// applies, so tests can assert on leadership and agreement. It mirrors the
// shape of the MIT 6.824 test harness but is an independent implementation.
type cluster struct {
	t   *testing.T
	n   int
	ids []NodeID
	net *inmemNetwork

	mu       sync.Mutex
	nodes    map[NodeID]*Raft
	storages map[NodeID]*MemoryStorage
	applyChs map[NodeID]chan ApplyMsg
	// applied[id][index] = command applied by that node at that log index.
	applied map[NodeID]map[int][]byte
	// committed[index] = the single command the cluster has agreed on at index.
	committed map[int][]byte
}

func newCluster(t *testing.T, n int) *cluster {
	ids := make([]NodeID, n)
	for i := range ids {
		ids[i] = NodeID(fmt.Sprintf("n%d", i))
	}
	c := &cluster{
		t:         t,
		n:         n,
		ids:       ids,
		net:       newInmemNetwork(),
		nodes:     make(map[NodeID]*Raft),
		storages:  make(map[NodeID]*MemoryStorage),
		applyChs:  make(map[NodeID]chan ApplyMsg),
		applied:   make(map[NodeID]map[int][]byte),
		committed: make(map[int][]byte),
	}
	for _, id := range ids {
		c.storages[id] = NewMemoryStorage()
		c.applied[id] = make(map[int][]byte)
	}
	for _, id := range ids {
		c.startNode(id)
	}
	return c
}

// startNode (re)creates the Raft node for id using its persistent storage,
// modeling a fresh boot or a restart after a crash.
func (c *cluster) startNode(id NodeID) {
	applyCh := make(chan ApplyMsg, 256)
	rf, err := New(Config{
		ID:                 id,
		Peers:              c.ids,
		Storage:            c.storages[id],
		Transport:          c.net.transport(id),
		ApplyCh:            applyCh,
		HeartbeatInterval:  40 * time.Millisecond,
		ElectionTimeoutMin: 150 * time.Millisecond,
		ElectionTimeoutMax: 300 * time.Millisecond,
	})
	if err != nil {
		c.t.Fatalf("New(%s): %v", id, err)
	}
	c.mu.Lock()
	c.nodes[id] = rf
	c.applyChs[id] = applyCh
	c.mu.Unlock()
	c.net.register(id, rf)
	go c.collect(id, applyCh)
}

// collect drains a node's ApplyCh, recording applied commands and asserting
// that no two nodes ever apply different commands at the same index — the core
// agreement (State Machine Safety) property.
func (c *cluster) collect(id NodeID, ch chan ApplyMsg) {
	for msg := range ch {
		if !msg.CommandValid {
			continue // snapshot install; nothing to cross-check here
		}
		c.mu.Lock()
		if prev, ok := c.committed[msg.CommandIndex]; ok && !bytes.Equal(prev, msg.Command) {
			c.mu.Unlock()
			c.t.Errorf("apply conflict at index %d: %q (by %s) != %q (agreed)",
				msg.CommandIndex, msg.Command, id, prev)
			return
		}
		c.committed[msg.CommandIndex] = msg.Command
		c.applied[id][msg.CommandIndex] = msg.Command
		c.mu.Unlock()
	}
}

func (c *cluster) cleanup() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, rf := range c.nodes {
		if rf != nil {
			rf.Kill()
		}
	}
}

// crash stops a node's goroutines but preserves its storage, so it can be
// restarted to verify recovery of persistent state.
func (c *cluster) crash(id NodeID) {
	c.mu.Lock()
	rf := c.nodes[id]
	c.nodes[id] = nil
	ch := c.applyChs[id]
	c.mu.Unlock()
	if rf != nil {
		rf.Kill()
	}
	c.net.setPresent(id, false)
	if ch != nil {
		close(ch) // let the old collector goroutine exit
	}
}

func (c *cluster) restart(id NodeID) {
	c.net.setPresent(id, true)
	c.startNode(id)
}

// leader returns the id of the single current leader, or "" if there is not
// exactly one. It only counts leaders that are network-present.
func (c *cluster) leader() NodeID {
	c.mu.Lock()
	nodes := make(map[NodeID]*Raft, len(c.nodes))
	for id, rf := range c.nodes {
		nodes[id] = rf
	}
	c.mu.Unlock()

	leadersByTerm := make(map[int][]NodeID)
	for id, rf := range nodes {
		if rf == nil || !c.net.isPresent(id) {
			continue // a node isolated from the network is not a usable leader
		}
		if term, isLeader := rf.GetState(); isLeader {
			leadersByTerm[term] = append(leadersByTerm[term], id)
		}
	}
	// The leader of the highest term is the live one; lower-term "leaders" are
	// stale nodes isolated in a minority partition.
	best := -1
	var winner NodeID
	for term, ids := range leadersByTerm {
		if len(ids) > 1 {
			c.t.Fatalf("term %d has multiple leaders: %v", term, ids)
		}
		if term > best {
			best = term
			winner = ids[0]
		}
	}
	return winner
}

// waitLeader polls until a leader emerges, failing the test on timeout.
func (c *cluster) waitLeader() NodeID {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if l := c.leader(); l != "" {
			return l
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("no leader elected within timeout")
	return ""
}

// nCommitted reports how many nodes have applied a command at the given index
// and the command they agreed on.
func (c *cluster) nCommitted(index int) (int, []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	count := 0
	var cmd []byte
	for _, id := range c.ids {
		if v, ok := c.applied[id][index]; ok {
			count++
			cmd = v
		}
	}
	return count, cmd
}

func (c *cluster) node(id NodeID) *Raft {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

// startOn proposes cmd on a specific node, returning the assigned index and
// whether that node accepted it as leader.
func (c *cluster) startOn(id NodeID, cmd []byte) (int, bool) {
	rf := c.node(id)
	if rf == nil {
		return -1, false
	}
	index, _, ok := rf.Start(cmd)
	return index, ok
}

// one proposes cmd to the current highest-term leader and waits until at least
// expected nodes have applied it at the same index. It retries across leader
// changes, matching how a real client would behave.
func (c *cluster) one(cmd []byte, expected int) int {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		lid := c.leader()
		if lid == "" {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		index, ok := c.startOn(lid, cmd)
		if !ok {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		t1 := time.Now()
		for time.Since(t1) < 2*time.Second {
			if n, got := c.nCommitted(index); n >= expected && bytes.Equal(got, cmd) {
				return index
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	c.t.Fatalf("one(%q): no agreement after timeout", cmd)
	return -1
}

func cmd(i int) []byte { return []byte(fmt.Sprintf("cmd-%d", i)) }
