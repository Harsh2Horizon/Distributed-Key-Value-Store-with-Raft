package kv

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"raftkv/raft"
	"raftkv/transport"
)

// kvCluster spins up n full KV replicas wired together over the real TCP
// transport with in-memory storage. It exercises the entire stack — transport,
// raft consensus, and the KV state machine — end to end.
type kvCluster struct {
	t   *testing.T
	ids []raft.NodeID

	mu      sync.Mutex
	rafts   map[raft.NodeID]*raft.Raft
	servers map[raft.NodeID]*KVServer
	rpcs    map[raft.NodeID]*transport.Server
	trs     map[raft.NodeID]*transport.Transport
	seq     uint64
}

func newKVCluster(t *testing.T, n int) *kvCluster {
	c := &kvCluster{
		t:       t,
		rafts:   make(map[raft.NodeID]*raft.Raft),
		servers: make(map[raft.NodeID]*KVServer),
		rpcs:    make(map[raft.NodeID]*transport.Server),
		trs:     make(map[raft.NodeID]*transport.Transport),
	}

	// Bind all listeners first so we can resolve ephemeral ports into the peer
	// address map before any node starts talking.
	addrs := make(map[raft.NodeID]string)
	listeners := make(map[raft.NodeID]net.Listener)
	for i := 0; i < n; i++ {
		id := raft.NodeID(fmt.Sprintf("n%d", i))
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		c.ids = append(c.ids, id)
		listeners[id] = ln
		addrs[id] = ln.Addr().String()
	}

	for _, id := range c.ids {
		tr := transport.NewTransport(addrs)
		applyCh := make(chan raft.ApplyMsg, 256)
		store := raft.NewMemoryStorage()
		rf, err := raft.New(raft.Config{
			ID:                 id,
			Peers:              c.ids,
			Storage:            store,
			Transport:          tr,
			ApplyCh:            applyCh,
			HeartbeatInterval:  50 * time.Millisecond,
			ElectionTimeoutMin: 200 * time.Millisecond,
			ElectionTimeoutMax: 400 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		srv, err := New(Config{Raft: rf, Storage: store, ApplyCh: applyCh})
		if err != nil {
			t.Fatal(err)
		}
		rpcSrv, err := transport.ServeOn(listeners[id], rf)
		if err != nil {
			t.Fatal(err)
		}
		c.rafts[id] = rf
		c.servers[id] = srv
		c.rpcs[id] = rpcSrv
		c.trs[id] = tr
	}
	return c
}

func (c *kvCluster) cleanup() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range c.ids {
		if rf := c.rafts[id]; rf != nil {
			rf.Kill()
		}
		if s := c.rpcs[id]; s != nil {
			s.Close()
		}
		if tr := c.trs[id]; tr != nil {
			tr.Close()
		}
	}
}

// leaderServer returns the KVServer of the current leader, or nil.
func (c *kvCluster) leaderServer() *KVServer {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range c.ids {
		rf := c.rafts[id]
		if rf == nil {
			continue
		}
		if _, isLeader := rf.GetState(); isLeader {
			return c.servers[id]
		}
	}
	return nil
}

func (c *kvCluster) waitLeader() *KVServer {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if s := c.leaderServer(); s != nil {
			return s
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader elected")
	return nil
}

func (c *kvCluster) killLeader() raft.NodeID {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range c.ids {
		rf := c.rafts[id]
		if rf == nil {
			continue
		}
		if _, isLeader := rf.GetState(); isLeader {
			rf.Kill()
			c.rpcs[id].Close()
			c.rafts[id] = nil
			return id
		}
	}
	return ""
}

// kvClient models a single logical client: a stable id and a per-client
// monotonic sequence number. Ops from one client are issued sequentially (seq
// N+1 only after N returns), which is the contract the dedup table relies on.
// Concurrency is expressed with multiple clients, never a shared one.
type kvClient struct {
	c   *kvCluster
	id  string
	seq uint64
}

func (c *kvCluster) client() *kvClient {
	n := atomic.AddUint64(&c.seq, 1)
	return &kvClient{c: c, id: fmt.Sprintf("client-%d", n)}
}

func (k *kvClient) put(key, value string) {
	k.seq++
	s := k.seq
	k.c.retry(func(srv *KVServer) error { return srv.Put(key, value, k.id, s) })
}

func (k *kvClient) del(key string) {
	k.seq++
	s := k.seq
	k.c.retry(func(srv *KVServer) error { return srv.Delete(key, k.id, s) })
}

func (k *kvClient) get(key string) (string, bool) {
	var val string
	var found bool
	k.c.retry(func(srv *KVServer) error {
		v, f, err := srv.Get(key)
		if err != nil {
			return err
		}
		val, found = v, f
		return nil
	})
	return val, found
}

// retry runs fn against the current leader until it succeeds or the deadline
// passes, transparently chasing leadership changes the way a real client would.
func (c *kvCluster) retry(fn func(*KVServer) error) {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		s := c.leaderServer()
		if s == nil {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		err := fn(s)
		if err == nil {
			return
		}
		if errors.Is(err, ErrNotLeader) || errors.Is(err, ErrTimeout) {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		c.t.Fatalf("unexpected error: %v", err)
	}
	c.t.Fatal("operation never succeeded before deadline")
}

func TestKVBasic(t *testing.T) {
	c := newKVCluster(t, 3)
	defer c.cleanup()
	c.waitLeader()
	cl := c.client()

	cl.put("name", "raft")
	if v, ok := cl.get("name"); !ok || v != "raft" {
		t.Fatalf("get(name) = %q,%v; want raft,true", v, ok)
	}

	cl.put("name", "updated")
	if v, _ := cl.get("name"); v != "updated" {
		t.Fatalf("update not reflected: %q", v)
	}

	cl.del("name")
	if _, ok := cl.get("name"); ok {
		t.Fatal("key still present after delete")
	}
}

// TestKVLinearizableAcrossLeaderChange writes a value, kills the leader, and
// confirms the surviving cluster elects a new leader and still serves the
// committed write — durability and linearizability across failover.
func TestKVLinearizableAcrossLeaderChange(t *testing.T) {
	c := newKVCluster(t, 3)
	defer c.cleanup()
	c.waitLeader()
	cl := c.client()

	for i := 0; i < 5; i++ {
		cl.put(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
	}

	c.killLeader()
	c.waitLeader() // a new leader must emerge from the remaining two

	for i := 0; i < 5; i++ {
		if v, ok := cl.get(fmt.Sprintf("k%d", i)); !ok || v != fmt.Sprintf("v%d", i) {
			t.Fatalf("after failover k%d = %q,%v", i, v, ok)
		}
	}
	// And the cluster still accepts new writes.
	cl.put("after", "failover")
	if v, _ := cl.get("after"); v != "failover" {
		t.Fatalf("post-failover write lost: %q", v)
	}
}

func TestKVConcurrentClients(t *testing.T) {
	c := newKVCluster(t, 3)
	defer c.cleanup()
	c.waitLeader()

	const writers = 8
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			// Each goroutine is its own logical client with its own seq space.
			cl := c.client()
			cl.put(fmt.Sprintf("w%d", w), fmt.Sprintf("value-%d", w))
		}(w)
	}
	wg.Wait()

	reader := c.client()
	for w := 0; w < writers; w++ {
		if v, ok := reader.get(fmt.Sprintf("w%d", w)); !ok || v != fmt.Sprintf("value-%d", w) {
			t.Fatalf("writer %d value = %q,%v", w, v, ok)
		}
	}
}
