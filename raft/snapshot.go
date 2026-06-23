package raft

import "time"

// Snapshot is called by the application to inform Raft that it has persisted a
// snapshot of its state machine reflecting all commands up to and including
// `index`. Raft compacts its log by discarding entries at or below `index`,
// bounding log growth. `snapshot` is the application-encoded state machine.
//
// The call is ignored if it would not advance the snapshot boundary or if it
// references an index past what has been committed (which would discard
// un-applied entries).
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if index <= rf.log.base() || index > rf.commitIndex {
		return
	}
	term := rf.log.term(index)
	rf.log.compact(index, term)
	rf.snapshot = snapshot
	rf.persistWithSnapshot(snapshot)
	rf.logger.Printf("%s: snapshot taken up to index %d (term %d); log base now %d",
		rf.id, index, term, rf.log.base())
}

func (rf *Raft) sendInstallSnapshot(peer NodeID, args *InstallSnapshotArgs) {
	ctx, cancel := rpcContext()
	defer cancel()
	reply, err := rf.transport.SendInstallSnapshot(ctx, peer, args)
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
	if rf.state != Leader || rf.currentTerm != args.Term {
		return
	}

	// The follower now holds everything through LastIncludedIndex.
	if args.LastIncludedIndex > rf.matchIndex[peer] {
		rf.matchIndex[peer] = args.LastIncludedIndex
	}
	rf.nextIndex[peer] = args.LastIncludedIndex + 1
	rf.replicate(peer) // continue with any log entries beyond the snapshot
}

// HandleInstallSnapshot processes an incoming InstallSnapshot RPC (§7). It
// adopts the leader's snapshot when it is newer than the follower's state,
// preserving any log suffix that is consistent with the snapshot and discarding
// the log entirely otherwise. The snapshot is queued for delivery to the
// application via the applier so ordering with committed commands is preserved.
func (rf *Raft) HandleInstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		return nil
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	}
	rf.state = Follower
	rf.leaderID = args.LeaderID
	rf.lastLeaderContact = time.Now()
	rf.resetElectionDeadline()
	reply.Term = rf.currentTerm

	// Ignore a snapshot we already subsume.
	if args.LastIncludedIndex <= rf.log.base() || args.LastIncludedIndex <= rf.commitIndex {
		return nil
	}

	if rf.log.has(args.LastIncludedIndex) && rf.log.term(args.LastIncludedIndex) == args.LastIncludedTerm {
		// Our log agrees up to the snapshot point; keep the consistent suffix.
		rf.log.compact(args.LastIncludedIndex, args.LastIncludedTerm)
	} else {
		// Divergent or unknown: replace the whole log with the snapshot point.
		rf.log.resetToSnapshot(args.LastIncludedIndex, args.LastIncludedTerm)
	}

	rf.snapshot = args.Data
	rf.persistWithSnapshot(args.Data)

	rf.pendingSnapshot = args.Data
	rf.pendingSnapshotIndex = args.LastIncludedIndex
	rf.pendingSnapshotTerm = args.LastIncludedTerm
	if rf.commitIndex < args.LastIncludedIndex {
		rf.commitIndex = args.LastIncludedIndex
	}
	rf.applyCond.Signal()
	rf.logger.Printf("%s: installed snapshot through index %d (term %d)",
		rf.id, args.LastIncludedIndex, args.LastIncludedTerm)
	return nil
}
