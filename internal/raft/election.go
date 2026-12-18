package raft

import (
	"log/slog"
	"time"

	"raftkv/internal/kv"
)

// round identifies the role and term for which outbound RPCs are sent.
type round struct {
	role      Role
	term      uint64
	lastIndex uint64
	lastTerm  uint64
}

func (n *Node) pollElection() (round, time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.storageErr == nil && n.role != Leader && !n.now().Before(n.electionDeadline) {
		n.startElectionLocked()
	}
	index, term := n.lastLogLocked()
	return round{
		role: n.role, term: n.persistent.CurrentTerm,
		lastIndex: index, lastTerm: term,
	}, n.electionDeadline.Sub(n.now())
}

func (n *Node) startElectionLocked() {
	next := n.persistent
	next.CurrentTerm++
	next.VotedFor = n.id
	if n.persistLocked(next) != nil {
		return
	}
	n.leaderID = ""
	n.votes = map[NodeID]struct{}{n.id: {}}
	n.electionCount++
	n.resetElectionLocked()
	n.setRoleLocked(Candidate)
	n.recordEventLocked("election_started", slog.Uint64("electionCount", n.electionCount), slog.Int("quorum", n.quorum()))
}

func (n *Node) recordVote(term uint64, peer NodeID, response RequestVoteResponse) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.observeTermLocked(response.Term) {
		return
	}
	if n.role != Candidate || n.persistent.CurrentTerm != term ||
		response.Term != term || !response.VoteGranted {
		return
	}
	n.votes[peer] = struct{}{}
	if len(n.votes) >= n.quorum() {
		lastIndex, _ := n.lastLogLocked()
		if _, err := n.appendLocked(kv.Command{Operation: kv.Noop}); err != nil {
			return
		}
		n.replicas = make(map[NodeID]*replicaProgress, len(n.members)-1)
		for _, member := range n.members {
			if member != n.id {
				n.replicas[member] = &replicaProgress{nextIndex: lastIndex + 1, wake: make(chan struct{}, 1)}
			}
		}
		n.leaderID = n.id
		n.setRoleLocked(Leader)
		n.recordEventLocked("leader_elected", slog.Int("votes", len(n.votes)), slog.Int("quorum", n.quorum()))
	}
}

// observeTermLocked updates the local term even if the RPC cannot otherwise be
// accepted. A follower keeps its deadline until it votes or hears from a leader.
func (n *Node) observeTermLocked(term uint64) bool {
	if term <= n.persistent.CurrentTerm {
		return false
	}
	if n.persistLocked(stateInTerm(n.persistent, term)) == nil {
		n.followHigherTermLocked()
	}
	return true
}

func stateInTerm(state PersistentState, term uint64) PersistentState {
	if term > state.CurrentTerm {
		state.CurrentTerm = term
		state.VotedFor = ""
	}
	return state
}

func (n *Node) followHigherTermLocked() {
	wasLeader := n.role == Leader
	n.leaderID = ""
	n.votes = nil
	n.setRoleLocked(Follower)
	if wasLeader {
		n.resetElectionLocked()
	}
}

func (n *Node) HandleRequestVote(request RequestVoteRequest) RequestVoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	response := RequestVoteResponse{Term: n.persistent.CurrentTerm}
	if n.stopped || n.storageErr != nil || request.Term == 0 || request.Term < response.Term || !n.isPeer(request.CandidateID) {
		return response
	}
	next := stateInTerm(n.persistent, request.Term)
	grant := n.canGrantVoteLocked(request, next.VotedFor)
	if grant {
		next.VotedFor = request.CandidateID
	}
	if next.CurrentTerm != response.Term || next.VotedFor != n.persistent.VotedFor {
		if n.persistLocked(next) != nil {
			return response
		}
		if next.CurrentTerm > response.Term {
			n.followHigherTermLocked()
		}
	}
	if grant {
		n.resetElectionLocked()
	}
	return RequestVoteResponse{Term: next.CurrentTerm, VoteGranted: grant}
}

func (n *Node) canGrantVoteLocked(request RequestVoteRequest, votedFor NodeID) bool {
	if (request.LastLogIndex == 0) != (request.LastLogTerm == 0) || request.LastLogTerm > request.Term {
		return false
	}
	if votedFor != "" && votedFor != request.CandidateID {
		return false
	}
	index, term := n.lastLogLocked()
	return request.LastLogTerm > term || (request.LastLogTerm == term && request.LastLogIndex >= index)
}
