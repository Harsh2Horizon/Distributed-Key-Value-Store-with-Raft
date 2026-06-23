package raft

import "time"

// broadcastAppendEntries kicks off replication to every peer. The caller holds
// mu. Each peer is handled independently so a slow follower never delays the
// others. replicate decides per peer whether to send log entries or, if the
// peer has fallen behind the leader's snapshot, an InstallSnapshot.
func (rf *Raft) broadcastAppendEntries() {
	for _, peer := range rf.peers {
		if peer != rf.id {
			rf.replicate(peer)
		}
	}
}

// replicate issues a single replication RPC to one peer based on the current
// nextIndex bookkeeping. The caller holds mu; the network call itself runs in a
// detached goroutine. The reply handler may call replicate again to keep
// pushing a lagging follower forward without waiting for the heartbeat tick.
func (rf *Raft) replicate(peer NodeID) {
	if rf.state != Leader {
		return
	}
	ni := rf.nextIndex[peer]

	// If the next entry we owe this peer has already been compacted into our
	// snapshot, we cannot construct a PrevLog reference for it — ship the
	// snapshot instead and resume log replication afterward.
	if ni <= rf.log.base() {
		args := &InstallSnapshotArgs{
			Term:              rf.currentTerm,
			LeaderID:          rf.id,
			LastIncludedIndex: rf.log.base(),
			LastIncludedTerm:  rf.log.baseTerm(),
			Data:              rf.snapshot,
		}
		go rf.sendInstallSnapshot(peer, args)
		return
	}

	prevIndex := ni - 1
	args := &AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderID:     rf.id,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  rf.log.term(prevIndex),
		Entries:      rf.log.sliceFrom(ni),
		LeaderCommit: rf.commitIndex,
	}
	go rf.sendAppendEntries(peer, args)
}

func (rf *Raft) sendAppendEntries(peer NodeID, args *AppendEntriesArgs) {
	ctx, cancel := rpcContext()
	defer cancel()
	reply, err := rf.transport.SendAppendEntries(ctx, peer, args)
	if err != nil {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()

	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		rf.resetElectionDeadline()
		return
	}
	// Drop replies that are no longer relevant (we stepped down or moved on).
	if rf.state != Leader || rf.currentTerm != args.Term {
		return
	}

	if reply.Success {
		// matchIndex is derived from what we actually sent, not from local
		// state that may have advanced, so duplicate/old replies are harmless.
		match := args.PrevLogIndex + len(args.Entries)
		if match > rf.matchIndex[peer] {
			rf.matchIndex[peer] = match
		}
		rf.nextIndex[peer] = rf.matchIndex[peer] + 1
		rf.maybeAdvanceCommit()
		return
	}

	// Rejected: roll nextIndex back using the conflict hint and try again
	// immediately. Each retry strictly decreases nextIndex (or escalates to a
	// snapshot), so this cannot loop forever.
	rf.nextIndex[peer] = rf.nextIndexAfterConflict(reply)
	rf.replicate(peer)
}

// nextIndexAfterConflict computes the next nextIndex for a peer that rejected an
// AppendEntries, using the fast-backtracking hints (§5.3). The caller holds mu.
func (rf *Raft) nextIndexAfterConflict(reply *AppendEntriesReply) int {
	floor := rf.log.base() + 1

	// ConflictTerm == 0 means the follower's log was simply too short: jump
	// straight to the first index it is missing.
	if reply.ConflictTerm == 0 {
		return max(reply.ConflictIndex, floor)
	}

	// Otherwise the follower disagrees about ConflictTerm. If the leader also
	// has entries in that term, resume just past the leader's last one;
	// otherwise back off to the follower's first index for that term.
	for i := rf.log.lastIndex(); i > rf.log.base(); i-- {
		t := rf.log.term(i)
		if t == reply.ConflictTerm {
			return i + 1
		}
		if t < reply.ConflictTerm {
			break
		}
	}
	return max(reply.ConflictIndex, floor)
}

// maybeAdvanceCommit advances commitIndex to the highest index replicated on a
// majority of nodes, subject to the §5.4.2 restriction that a leader may only
// commit an entry from its current term by counting replicas. Older-term
// entries are committed indirectly, once a current-term entry above them
// commits. The caller holds mu.
func (rf *Raft) maybeAdvanceCommit() {
	for n := rf.log.lastIndex(); n > rf.commitIndex; n-- {
		if rf.log.term(n) != rf.currentTerm {
			// Terms are non-decreasing, so nothing below n is current-term.
			break
		}
		count := 0
		for _, peer := range rf.peers {
			if rf.matchIndex[peer] >= n {
				count++
			}
		}
		if count >= len(rf.peers)/2+1 {
			rf.commitIndex = n
			rf.applyCond.Signal()
			rf.logger.Printf("%s: commitIndex advanced to %d", rf.id, n)
			return
		}
	}
}

// HandleAppendEntries processes an incoming AppendEntries RPC (§5.3): it
// enforces log matching, appends/overwrites entries, and advances the
// follower's commit index. On rejection it fills in ConflictIndex/ConflictTerm
// to let the leader back up quickly.
func (rf *Raft) HandleAppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Success = false
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return nil
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	}
	// Valid current-term leader: (re)assert follower role and stay alive.
	rf.state = Follower
	rf.leaderID = args.LeaderID
	rf.lastLeaderContact = time.Now()
	rf.resetElectionDeadline()
	reply.Term = rf.currentTerm

	// Entries at or below our snapshot boundary are already durably applied;
	// trim the request so PrevLog refers to a live (or sentinel) index.
	if args.PrevLogIndex < rf.log.base() {
		skip := rf.log.base() - args.PrevLogIndex
		if skip > len(args.Entries) {
			// Everything offered is already covered by our snapshot.
			reply.Success = true
			rf.advanceFollowerCommit(args.LeaderCommit)
			return nil
		}
		args.PrevLogIndex = rf.log.base()
		args.PrevLogTerm = rf.log.baseTerm()
		args.Entries = args.Entries[skip:]
	}

	// Log consistency check: our log must contain PrevLogIndex with PrevLogTerm.
	if args.PrevLogIndex > rf.log.lastIndex() {
		reply.ConflictIndex = rf.log.lastIndex() + 1
		reply.ConflictTerm = 0 // "log too short"
		return nil
	}
	if rf.log.term(args.PrevLogIndex) != args.PrevLogTerm {
		ct := rf.log.term(args.PrevLogIndex)
		reply.ConflictTerm = ct
		i := args.PrevLogIndex
		for i > rf.log.base()+1 && rf.log.term(i-1) == ct {
			i--
		}
		reply.ConflictIndex = i
		return nil
	}

	// PrevLog matches. Merge the incoming entries: keep the common prefix, and
	// truncate + append only at the first point of divergence. Truncating
	// eagerly would wrongly discard committed entries when this is a stale or
	// reordered AppendEntries.
	for i, e := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx <= rf.log.lastIndex() {
			if rf.log.term(idx) != e.Term {
				rf.log.truncateFrom(idx)
				rf.log.append(args.Entries[i:]...)
				break
			}
		} else {
			rf.log.append(args.Entries[i:]...)
			break
		}
	}
	rf.persist()
	rf.advanceFollowerCommit(args.LeaderCommit)
	reply.Success = true
	return nil
}

// advanceFollowerCommit moves a follower's commit index forward to the leader's,
// bounded by the follower's own last index. The caller holds mu.
func (rf *Raft) advanceFollowerCommit(leaderCommit int) {
	if leaderCommit > rf.commitIndex {
		rf.commitIndex = min(leaderCommit, rf.log.lastIndex())
		rf.applyCond.Signal()
	}
}
