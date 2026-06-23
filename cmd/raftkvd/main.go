// Command raftkvd runs a single node of the replicated key-value store. A
// cluster is formed by starting one raftkvd per entry in a shared cluster
// config file, each with a distinct -id.
//
// Example (3-node local cluster):
//
//	raftkvd -id n1 -config cluster.json -data ./data/n1 &
//	raftkvd -id n2 -config cluster.json -data ./data/n2 &
//	raftkvd -id n3 -config cluster.json -data ./data/n3 &
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"raftkv/kv"
	"raftkv/raft"
	"raftkv/storage"
	"raftkv/transport"
)

// NodeSpec describes one node's network identity within the cluster.
type NodeSpec struct {
	ID   string `json:"id"`
	Raft string `json:"raft"` // address for inter-node Raft RPC
	HTTP string `json:"http"` // address for the client REST API
}

// ClusterConfig is the shared topology every node loads.
type ClusterConfig struct {
	Nodes []NodeSpec `json:"nodes"`
}

func main() {
	var (
		id       = flag.String("id", "", "this node's id (must match an entry in -config)")
		cfgPath  = flag.String("config", "cluster.json", "path to cluster config JSON")
		dataDir  = flag.String("data", "", "directory for persistent state (default ./data/<id>)")
		maxRaft  = flag.Int("maxraft", 0, "snapshot when persisted raft state exceeds this many bytes (0=never)")
		verbose  = flag.Bool("v", false, "verbose raft logging")
	)
	flag.Parse()

	if *id == "" {
		log.Fatal("-id is required")
	}
	cluster, err := loadConfig(*cfgPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	self, peers, raftAddrs, httpBases := resolve(cluster, *id)
	if self == nil {
		log.Fatalf("node id %q not found in %s", *id, *cfgPath)
	}
	dir := *dataDir
	if dir == "" {
		dir = fmt.Sprintf("./data/%s", *id)
	}

	store, err := storage.Open(dir)
	if err != nil {
		log.Fatalf("storage: %v", err)
	}

	var logger *log.Logger
	if *verbose {
		logger = log.New(os.Stderr, "raft ", log.Ltime|log.Lmicroseconds)
	}

	tr := transport.NewTransport(raftAddrs)
	applyCh := make(chan raft.ApplyMsg, 256)

	rf, err := raft.New(raft.Config{
		ID:        raft.NodeID(*id),
		Peers:     peers,
		Storage:   store,
		Transport: tr,
		ApplyCh:   applyCh,
		Logger:    logger,
	})
	if err != nil {
		log.Fatalf("raft: %v", err)
	}

	rpcSrv, err := transport.Serve(self.Raft, rf)
	if err != nil {
		log.Fatalf("raft rpc server: %v", err)
	}

	kvServer, err := kv.New(kv.Config{
		Raft:         rf,
		Storage:      store,
		ApplyCh:      applyCh,
		MaxRaftState: *maxRaft,
	})
	if err != nil {
		log.Fatalf("kv: %v", err)
	}

	httpHandler := kv.NewHTTPHandler(kvServer, httpBases)
	httpSrv := &http.Server{Addr: self.HTTP, Handler: httpHandler}
	go func() {
		log.Printf("node %s: client API on http://%s, raft on %s", *id, self.HTTP, self.Raft)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http: %v", err)
		}
	}()

	// Graceful shutdown.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	log.Printf("node %s: shutting down", *id)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(ctx)
	_ = rpcSrv.Close()
	rf.Kill()
	tr.Close()
}

func loadConfig(path string) (*ClusterConfig, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c ClusterConfig
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, err
	}
	if len(c.Nodes) == 0 {
		return nil, fmt.Errorf("config has no nodes")
	}
	return &c, nil
}

// resolve extracts this node's spec plus the lookup maps the runtime needs:
// the full peer list, peer Raft addresses, and peer client-API base URLs.
func resolve(c *ClusterConfig, id string) (self *NodeSpec, peers []raft.NodeID, raftAddrs map[raft.NodeID]string, httpBases map[raft.NodeID]string) {
	raftAddrs = make(map[raft.NodeID]string)
	httpBases = make(map[raft.NodeID]string)
	for i := range c.Nodes {
		n := &c.Nodes[i]
		nid := raft.NodeID(n.ID)
		peers = append(peers, nid)
		raftAddrs[nid] = n.Raft
		httpBases[nid] = "http://" + n.HTTP
		if n.ID == id {
			self = n
		}
	}
	return self, peers, raftAddrs, httpBases
}
