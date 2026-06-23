# raftkv — a distributed key–value store on Raft

A strongly-consistent, replicated key–value database in Go. Writes are committed
through the **Raft consensus algorithm** before they are acknowledged, so the
cluster keeps serving correct, linearizable data through leader crashes, network
partitions, and node restarts.

Raft is implemented **from scratch** (no `hashicorp/raft` or other consensus
dependency) — the consensus engine is the point of the project. The whole thing
is standard-library only.

```
        clients (HTTP / raftctl)
                 │
                 ▼  (followers 307-redirect to the leader)
        ┌─────────────────┐     AppendEntries / RequestVote / InstallSnapshot
        │   leader node   │◀───────────────────────────────────────────┐
        │ ┌─────────────┐ │                                             │
        │ │  KV server  │ │   replicated log                            │
        │ │  (state     │ │   ┌───┬───┬───┬───┐                         │
        │ │   machine)  │◀┼───│ 1 │ 2 │ 3 │ 4 │  ── Raft ──►  followers ┘
        │ └─────────────┘ │   └───┴───┴───┴───┘                  (replicas)
        │   Raft  +  disk │   committed once a majority store it
        └─────────────────┘
```

## Features

- **From-scratch Raft**: leader election, log replication, and the full safety
  rules (election restriction, current-term commit rule, log matching).
- **Fault tolerant**: a cluster of `2f+1` nodes tolerates `f` failures. Leader
  loss triggers automatic re-election; committed data is never lost.
- **Durable & crash-safe**: persistent state is written atomically (temp file →
  fsync → rename → dir fsync), so a crash never exposes a torn write.
- **Snapshotting / log compaction**: bounded log growth via state-machine
  snapshots, with `InstallSnapshot` to catch up nodes that fall too far behind.
- **PreVote + leader stickiness**: a node returning from a partition can't
  disrupt a healthy leader (Ongaro thesis §9.6).
- **Exactly-once writes**: per-client request dedup makes client retries safe
  across leader changes; the dedup state is included in snapshots.
- **Linearizable reads**: reads are sequenced through the log, so they reflect
  every write committed before them.
- **Clean interfaces**: consensus is decoupled from I/O (`Transport`, `Storage`),
  enabling deterministic tests over an in-memory network that drops and
  partitions messages — the same code path that runs over TCP in production.

## Quick start

Requires Go 1.23+.

```bash
make build            # builds ./bin/raftkvd and ./bin/raftctl

# Start a local 3-node cluster (logs in ./run/, data in ./run/data/):
make run-cluster      # or: scripts/run-cluster.sh

# In another terminal, talk to the cluster (any node; followers redirect):
PEERS=http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003
bin/raftctl -peers $PEERS put  name  raft
bin/raftctl -peers $PEERS get  name           # -> raft
bin/raftctl -peers $PEERS cas  name  raft  KV # compare-and-swap
bin/raftctl -peers $PEERS del  name
bin/raftctl -peers $PEERS status              # role/term/leader of each node
```

Kill the leader (`make run-cluster` prints pids; or `pkill -f 'raftkvd -id n2'`)
and watch a new leader take over within a second — reads and writes keep working,
and previously committed keys are still there.

## HTTP API

Each node serves a small REST API on its configured `http` address. Writes
accept optional `X-Client-Id` and `X-Seq` headers; supplying a stable client id
with a strictly increasing sequence number gives exactly-once semantics across
retries. A follower answers with `307` redirecting to the current leader.

| Method & path            | Body  | Result                                            |
|--------------------------|-------|---------------------------------------------------|
| `GET /kv/{key}`          | —     | `200` + value, or `404`                           |
| `PUT /kv/{key}`          | value | `204`                                             |
| `PUT /kv/{key}?cas=OLD`  | value | `204` if current==OLD and swapped, else `409`     |
| `DELETE /kv/{key}`       | —     | `204`                                             |
| `GET /status`            | —     | JSON `{id, term, isLeader, leader}`               |

```bash
curl -X PUT  --data-binary 'world' http://127.0.0.1:8001/kv/hello
curl         http://127.0.0.1:8001/kv/hello          # -> world (after redirect)
curl -X PUT  --data-binary 'v2' 'http://127.0.0.1:8001/kv/hello?cas=world'
```

## Configuration

A cluster shares one JSON file listing every node's id and addresses
(`cluster.json`):

```json
{
  "nodes": [
    {"id": "n1", "raft": "127.0.0.1:9001", "http": "127.0.0.1:8001"},
    {"id": "n2", "raft": "127.0.0.1:9002", "http": "127.0.0.1:8002"},
    {"id": "n3", "raft": "127.0.0.1:9003", "http": "127.0.0.1:8003"}
  ]
}
```

Each node runs one process with a distinct `-id`:

```bash
raftkvd -id n1 -config cluster.json -data ./data/n1 [-maxraft BYTES] [-v]
```

- `-raft` address: inter-node Raft RPC (net/rpc over TCP).
- `-http` address: client REST API.
- `-data`: directory for `state.bin` and `snapshot.bin` (defaults to `./data/<id>`).
- `-maxraft`: snapshot when persisted Raft state exceeds this many bytes
  (`0` = never).
- `-v`: verbose Raft logging.

## How it works

### Write path
1. A client `PUT` hits some node. If it isn't the leader, it returns a redirect
   to the leader.
2. The leader appends the command to its log (`raft.Start`) and replicates it via
   `AppendEntries` to followers in parallel.
3. Once a **majority** have persisted the entry, the leader marks it committed and
   the deterministic state machine applies it — only then does the client get a
   `204`. The same entry is applied, in the same order, on every replica.

### Leader election & safety
Election timeouts are randomized to avoid split votes. A would-be candidate first
runs a **PreVote** straw poll and only increments its term if a majority say
they'd vote for it; combined with the rule that followers ignore vote requests
while a leader is fresh, this prevents a flapping/partitioned node from deposing a
healthy leader. The **election restriction** (a candidate must have an
up-to-date log) plus the **current-term commit rule** give Raft's State Machine
Safety: two nodes never apply different commands at the same log index — an
invariant the test harness asserts continuously.

### Persistence, recovery & snapshots
`currentTerm`, `votedFor`, and the log are flushed atomically before any RPC that
depends on them is answered. On restart a node replays from disk and rejoins. To
keep the log from growing without bound, the KV layer periodically snapshots the
state machine and asks Raft to compact; a follower that has fallen behind the
snapshot is caught up with `InstallSnapshot` instead of log shipping. The dedup
table lives inside the snapshot, so exactly-once semantics survive compaction.

## Project layout

| Package        | Responsibility                                                  |
|----------------|-----------------------------------------------------------------|
| `raft/`        | Consensus core: election, replication, persistence, snapshots. Pure — talks to the world only through `Transport` and `Storage` interfaces. |
| `storage/`     | Crash-safe file-backed `raft.Storage` (atomic writes + fsync).  |
| `transport/`   | `net/rpc` TCP implementation of `raft.Transport` + the server side. |
| `kv/`          | Deterministic KV state machine, client dedup, and the HTTP API. |
| `cmd/raftkvd/` | Server node binary.                                             |
| `cmd/raftctl/` | Client CLI (leader-following, retrying).                        |

## Testing

```bash
make test     # go test -race ./...
```

The consensus core is exercised over an **in-memory network** that can crash
nodes and split the cluster into partitions, so safety and liveness are tested
deterministically and fast. Coverage includes: initial election, re-election
after leader failure, agreement, progress with a failed follower, **no progress
without a majority** (and convergence after healing), persistence across a full
restart, and snapshot-based catch-up. A separate suite stands up a real cluster
over **TCP** and checks linearizability across a leader kill and many concurrent
clients. `kv/` and `storage/` add focused unit tests (dedup, CAS, snapshot
round-trip, atomic-write durability).

## Limitations & future work

- **Static membership.** The node set is fixed by config. Dynamic membership
  changes (single-server add/remove, §4 of the Raft paper) are a natural next
  step.
- **Reads go through the log.** Correct and simple, but a `ReadIndex` or
  leader-lease optimization would serve linearizable reads without a log append.
- **Snapshots are sent whole**, not chunked — fine for modest state sizes.
- No TLS/auth on the wire; intended for trusted networks or as a learning/
  portfolio artifact.

## References

- D. Ongaro & J. Ousterhout, *In Search of an Understandable Consensus Algorithm
  (Extended Version)*, 2014.
- D. Ongaro, *Consensus: Bridging Theory and Practice* (PhD thesis), 2014 — §9.6
  on preventing disruptions (PreVote), §4 on membership changes.
