package raft

import "time"

// startElection begins the *pre-vote* phase of an election. The node does NOT
// increment its term or change to candidate yet; it merely asks peers whether
// they would vote for it at term+1. Only if a majority say yes does it escalate
// to a real election. This keeps a partitioned node — which may have spun its
// term far ahead during fruitless solo elections — from forcing a term bump and
// deposing a perfectly good leader when it reconnects. The caller holds mu.
func (rf *Raft) startElection() {
	rf.resetElectionDeadline()

	term := rf.currentTerm
	args := &RequestVoteArgs{
		Term:         term + 1, // the term we would contest, if granted
		CandidateID:  rf.id,
		LastLogIndex: rf.log.lastIndex(),
		LastLogTerm:  rf.log.lastTerm(),
		PreVote:      true,
	}
	rf.logger.Printf("%s: pre-vote for term %d", rf.id, term+1)

	grants := 1
	majority := len(rf.peers)/2 + 1
	for _, peer := range rf.peers {
		if peer == rf.id {
			continue
		}
		go func(peer NodeID) {
			ctx, cancel := rpcContext()
			defer cancel()
			reply, err := rf.transport.SendRequestVote(ctx, peer, args)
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
			// Drop if we already moved on (e.g. escalated, or adopted a leader).
			if rf.currentTerm != term || rf.state == Leader {
				return
			}
			if reply.VoteGranted {
				grants++
				if grants == majority {
					// Escalation increments currentTerm, so any further grant
					// callbacks above will see term != saved term and bail.
					rf.campaign()
				}
			}
		}(peer)
	}
}

// campaign runs a real election: it advances the term, votes for itself, and
// solicits real votes. The caller holds mu (reached only via a successful
// pre-vote majority).
func (rf *Raft) campaign() {
	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = rf.id
	rf.leaderID = ""
	rf.resetElectionDeadline()
	rf.persist()

	term := rf.currentTerm
	args := &RequestVoteArgs{
		Term:         term,
		CandidateID:  rf.id,
		LastLogIndex: rf.log.lastIndex(),
		LastLogTerm:  rf.log.lastTerm(),
	}
	rf.logger.Printf("%s: campaigning for term %d", rf.id, term)

	votes := 1
	majority := len(rf.peers)/2 + 1
	for _, peer := range rf.peers {
		if peer == rf.id {
			continue
		}
		go func(peer NodeID) {
			ctx, cancel := rpcContext()
			defer cancel()
			reply, err := rf.transport.SendRequestVote(ctx, peer, args)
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
			if rf.state != Candidate || rf.currentTerm != term {
				return
			}
			if reply.VoteGranted {
				votes++
				if votes == majority {
					rf.becomeLeader()
				}
			}
		}(peer)
	}
}

// HandleRequestVote processes both pre-vote and real RequestVote RPCs.
func (rf *Raft) HandleRequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if args.Term < rf.currentTerm {
		return nil
	}

	// Leader stickiness (§9.6): if we still believe in a leader we heard from
	// within the last minimum election timeout, refuse to vote — and crucially
	// do not adopt the caller's term. A healthy leader's followers thereby
	// ignore a disruptive candidate, while a genuinely dead leader's followers
	// fall through once the timeout lapses.
	if rf.leaderID != "" && time.Since(rf.lastLeaderContact) < rf.electionMin {
		return nil
	}

	upToDate := rf.candidateUpToDate(args.LastLogIndex, args.LastLogTerm)

	if args.PreVote {
		// Answer hypothetically: would we grant a real vote for this term? No
		// state changes — the candidate hasn't actually advanced its term.
		if upToDate && args.Term > rf.currentTerm {
			reply.VoteGranted = true
		}
		return nil
	}

	// Real vote: adopt a higher term first, then apply the one-vote-per-term
	// and log-freshness rules (§5.2, §5.4.1).
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
		reply.Term = rf.currentTerm
	}
	if (rf.votedFor == "" || rf.votedFor == args.CandidateID) && upToDate {
		rf.votedFor = args.CandidateID
		rf.persist()
		rf.resetElectionDeadline()
		reply.VoteGranted = true
		rf.logger.Printf("%s: granted vote to %s for term %d", rf.id, args.CandidateID, rf.currentTerm)
	}
	return nil
}

// candidateUpToDate implements the §5.4.1 log-comparison rule: a log is "more
// up-to-date" if its last entry has a higher term, or the same term and a
// higher-or-equal index. The caller holds mu.
func (rf *Raft) candidateUpToDate(lastIndex, lastTerm int) bool {
	myTerm := rf.log.lastTerm()
	myIndex := rf.log.lastIndex()
	if lastTerm != myTerm {
		return lastTerm > myTerm
	}
	return lastIndex >= myIndex
}
