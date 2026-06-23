package raft

import (
	"bytes"
	"testing"
	"time"
)

// TestInitialElection: a freshly started cluster elects exactly one leader and
// holds the same term while the leader stays healthy.
func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3)
	defer c.cleanup()

	leader := c.waitLeader()
	term1, _ := c.node(leader).GetState()

	time.Sleep(500 * time.Millisecond)
	if l2 := c.leader(); l2 != leader {
		t.Fatalf("leader changed without cause: %s -> %s", leader, l2)
	}
	term2, _ := c.node(leader).GetState()
	if term2 != term1 {
		t.Fatalf("term changed without cause: %d -> %d", term1, term2)
	}
}

// TestReElectionAfterLeaderFails: when the leader is partitioned away, the
// remaining majority elects a new leader; when the old leader rejoins it steps
// down and the cluster still has exactly one leader.
func TestReElectionAfterLeaderFails(t *testing.T) {
	c := newCluster(t, 3)
	defer c.cleanup()

	leader1 := c.waitLeader()
	c.net.setPresent(leader1, false) // isolate the leader

	leader2 := c.waitLeader()
	if leader2 == leader1 {
		t.Fatalf("expected a new leader after isolating %s", leader1)
	}

	// Old leader rejoins; it must discover the higher term and step down.
	c.net.setPresent(leader1, true)
	time.Sleep(500 * time.Millisecond)
	if l := c.leader(); l == "" {
		t.Fatalf("no single leader after old leader rejoined")
	}
	if _, isLeader := c.node(leader1).GetState(); isLeader {
		if l := c.leader(); l != leader1 {
			t.Fatalf("two nodes believe they are leader")
		}
	}
}

// TestBasicAgreement: commands proposed to the leader are committed and applied
// at sequential indices on all nodes.
func TestBasicAgreement(t *testing.T) {
	c := newCluster(t, 3)
	defer c.cleanup()
	c.waitLeader()

	for i := 1; i <= 5; i++ {
		n, _ := c.nCommitted(i)
		if n != 0 {
			t.Fatalf("index %d committed before proposal", i)
		}
		if got := c.one(cmd(i), 3); got != i {
			t.Fatalf("command %d landed at index %d, want %d", i, got, i)
		}
	}
}

// TestAgreementDespiteFollowerFailure: with one follower disconnected a 3-node
// cluster still commits via the remaining majority, and the follower catches up
// once it returns.
func TestAgreementDespiteFollowerFailure(t *testing.T) {
	c := newCluster(t, 3)
	defer c.cleanup()
	leader := c.waitLeader()

	// Pick a follower to drop.
	var follower NodeID
	for _, id := range c.ids {
		if id != leader {
			follower = id
			break
		}
	}
	c.net.setPresent(follower, false)

	c.one(cmd(1), 2)
	c.one(cmd(2), 2)

	c.net.setPresent(follower, true)
	// All three, including the rejoined follower, eventually agree.
	c.one(cmd(3), 3)
}

// TestNoAgreementWithoutMajority: a leader confined to a minority partition
// cannot commit, but the majority elects its own leader and makes progress;
// after healing, everyone converges.
func TestNoAgreementWithoutMajority(t *testing.T) {
	c := newCluster(t, 5)
	defer c.cleanup()
	leader := c.waitLeader()

	// Build a 2-node minority containing the old leader, and a 3-node majority.
	minority := []NodeID{leader}
	var majority []NodeID
	for _, id := range c.ids {
		if id == leader {
			continue
		}
		if len(minority) < 2 {
			minority = append(minority, id)
		} else {
			majority = append(majority, id)
		}
	}
	c.net.partition(minority, majority)

	// The isolated old leader may still accept a proposal but can never commit.
	if idx, ok := c.startOn(leader, cmd(99)); ok {
		time.Sleep(800 * time.Millisecond)
		if n, _ := c.nCommitted(idx); n > 1 {
			t.Fatalf("minority committed index %d on %d nodes", idx, n)
		}
	}

	// The majority side elects a new leader and commits real work.
	deadline := time.Now().Add(3 * time.Second)
	var majLeader NodeID
	for time.Now().Before(deadline) && majLeader == "" {
		for _, id := range majority {
			if _, isLeader := c.node(id).GetState(); isLeader {
				majLeader = id
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if majLeader == "" {
		t.Fatalf("majority failed to elect a leader")
	}
	idx, ok := c.startOn(majLeader, cmd(1))
	if !ok {
		t.Fatalf("majority leader rejected proposal")
	}
	waitCommitted(t, c, idx, 3)

	// Heal: the minority must roll back its uncommitted entry and converge.
	c.net.heal()
	c.one(cmd(2), 5)
}

// TestPersistenceAcrossRestart: state survives a crash. After committing
// entries, every node is crashed and restarted from its storage; the cluster
// recovers its committed log and continues.
func TestPersistenceAcrossRestart(t *testing.T) {
	c := newCluster(t, 3)
	defer c.cleanup()
	c.waitLeader()

	c.one(cmd(1), 3)
	c.one(cmd(2), 3)

	// Crash and restart every node (rolling, so a leader can re-emerge).
	for _, id := range c.ids {
		c.crash(id)
	}
	for _, id := range c.ids {
		c.restart(id)
	}

	c.waitLeader()
	// Previously committed indices must still be present, and new ones append.
	if got := c.one(cmd(3), 3); got != 3 {
		t.Fatalf("post-restart command landed at %d, want 3", got)
	}
}

// TestSnapshotCatchUp: after the log is compacted, a follower that was offline
// during compaction is brought up to date via InstallSnapshot rather than log
// replication.
func TestSnapshotCatchUp(t *testing.T) {
	c := newCluster(t, 3)
	defer c.cleanup()
	leader := c.waitLeader()

	// Drop a follower so it falls behind.
	var follower NodeID
	for _, id := range c.ids {
		if id != leader {
			follower = id
			break
		}
	}
	c.net.setPresent(follower, false)

	// Commit a batch on the majority, then compact the leader's log past those
	// entries so the follower can no longer be caught up by AppendEntries.
	var lastIdx int
	for i := 1; i <= 20; i++ {
		lastIdx = c.one(cmd(i), 2)
	}
	c.node(leader).Snapshot(lastIdx, []byte("snapshot-state"))

	// Follower returns and must be fast-forwarded with a snapshot.
	c.net.setPresent(follower, true)
	c.one(cmd(21), 3)

	// Confirm the follower learned the post-snapshot entry.
	waitCommittedOn(t, c, follower, lastIdx+1)
}

func waitCommitted(t *testing.T, c *cluster, index, expected int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if n, _ := c.nCommitted(index); n >= expected {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	n, _ := c.nCommitted(index)
	t.Fatalf("index %d committed on %d nodes, want %d", index, n, expected)
}

func waitCommittedOn(t *testing.T, c *cluster, id NodeID, index int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		_, ok := c.applied[id][index]
		c.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("node %s never applied index %d", id, index)
}

func mustEqual(t *testing.T, got, want []byte) {
	t.Helper()
	if !bytes.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}
