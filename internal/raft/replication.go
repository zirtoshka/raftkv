package raft

import (
	"log/slog"
	"slices"

	"raftkv/internal/kv"
)

type replicaProgress struct {
	nextIndex  uint64
	matchIndex uint64
	wake       chan struct{}
}

func (n *Node) HandleAppendEntries(request AppendEntriesRequest) AppendEntriesResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.stopped || n.storageErr != nil || request.Term == 0 || !n.isPeer(request.LeaderID) {
		return AppendEntriesResponse{Term: n.persistent.CurrentTerm}
	}
	n.observeTermLocked(request.Term)
	response := AppendEntriesResponse{Term: n.persistent.CurrentTerm}
	if n.storageErr != nil || request.Term < response.Term || (request.PrevLogIndex == 0) != (request.PrevLogTerm == 0) ||
		request.PrevLogTerm > request.Term {
		return response
	}
	// Contact with the current leader resets the timer even during prefix repair.
	n.leaderID = request.LeaderID
	n.votes = nil
	n.setRoleLocked(Follower)
	n.resetElectionLocked()

	index, term := request.PrevLogIndex, request.PrevLogTerm
	log := n.persistent.Log
	if index > uint64(len(log)) || (index != 0 && log[index-1].Term != term) {
		return response
	}
	for _, entry := range request.Entries {
		if entry.Index != index+1 || entry.Term == 0 || entry.Term < term || entry.Term > request.Term ||
			!entry.Command.ValidLogCommand() {
			return response
		}
		index, term = entry.Index, entry.Term
	}
	for i, entry := range request.Entries {
		truncated := false
		if entry.Index <= uint64(len(log)) {
			local := log[entry.Index-1]
			if local.Term == entry.Term {
				if local.Command != entry.Command {
					return response
				}
				continue
			}
			if entry.Index <= n.commitIndex {
				return response
			}
			// Force allocation so a failed save leaves the old suffix intact.
			log = log[: entry.Index-1 : entry.Index-1]
			truncated = true
		}
		next := n.persistent
		next.Log = append(log, request.Entries[i:]...)
		if n.persistLocked(next) != nil {
			return response
		}
		if truncated {
			n.recordEventLocked("log_truncated", slog.Uint64("fromIndex", entry.Index))
		}
		n.recordEventLocked("log_replicated", slog.String("leaderId", string(request.LeaderID)),
			slog.Uint64("fromIndex", entry.Index), slog.Uint64("lastIndex", index))
		break
	}
	// A batch or heartbeat only proves the prefix through its last matched index.
	n.commitLocked(min(request.LeaderCommit, index))
	response.Success = true
	return response
}

func (n *Node) appendLocked(command kv.Command) (uint64, error) {
	index := uint64(len(n.persistent.Log)) + 1
	next := n.persistent
	next.Log = append(next.Log, LogEntry{Index: index, Term: n.persistent.CurrentTerm, Command: command})
	if err := n.persistLocked(next); err != nil {
		return 0, err
	}
	n.wakeReplicasLocked()
	return index, nil
}

func (n *Node) wakeReplicasLocked() {
	for _, peer := range n.replicas {
		select {
		case peer.wake <- struct{}{}:
		default:
		}
	}
}

func (n *Node) appendRequest(term uint64, peer NodeID) (AppendEntriesRequest, <-chan struct{}, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.role != Leader || n.persistent.CurrentTerm != term {
		return AppendEntriesRequest{}, nil, false
	}
	progress := n.replicas[peer]
	select {
	case <-progress.wake:
	default:
	}
	log := n.persistent.Log
	prev := progress.nextIndex - 1
	request := AppendEntriesRequest{
		Term: term, LeaderID: n.id, PrevLogIndex: prev, LeaderCommit: n.commitIndex, Entries: []LogEntry{},
	}
	if prev > 0 {
		request.PrevLogTerm = log[prev-1].Term
	}
	// ponytail: one entry per RPC keeps request sizes bounded. Batch by bytes if throughput matters.
	if prev < uint64(len(log)) {
		request.Entries = []LogEntry{log[prev]}
	}
	return request, progress.wake, true
}

func (n *Node) recordAppendResponse(peer NodeID, request AppendEntriesRequest, response AppendEntriesResponse) (retry, active bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.observeTermLocked(response.Term)
	if n.role != Leader || n.persistent.CurrentTerm != request.Term {
		return false, false
	}
	if response.Term != request.Term {
		return false, true
	}
	progress := n.replicas[peer]
	if !response.Success {
		if progress.nextIndex > progress.matchIndex+1 {
			progress.nextIndex--
			return true, true
		}
		return false, true
	}
	match := request.PrevLogIndex + uint64(len(request.Entries))
	progress.matchIndex = max(progress.matchIndex, match)
	progress.nextIndex = progress.matchIndex + 1
	n.advanceCommitLocked()
	return progress.nextIndex <= uint64(len(n.persistent.Log)), true
}

func (n *Node) advanceCommitLocked() {
	matches := []uint64{uint64(len(n.persistent.Log))}
	for _, progress := range n.replicas {
		matches = append(matches, progress.matchIndex)
	}
	slices.Sort(matches)
	index := matches[len(matches)-n.quorum()]
	if index > n.commitIndex && n.persistent.Log[index-1].Term == n.persistent.CurrentTerm {
		n.commitLocked(index)
		n.wakeReplicasLocked()
	}
}

func (n *Node) commitLocked(index uint64) {
	if index <= n.commitIndex {
		return
	}
	n.commitIndex = index
	for n.lastApplied < n.commitIndex {
		entry := n.persistent.Log[n.lastApplied]
		result := n.machine.Apply(entry.Command)
		n.lastApplied = entry.Index
		if waiter, found := n.pending[entry.Index]; found {
			waiter <- result
			delete(n.pending, entry.Index)
		}
	}
	n.recordEventLocked("commit_advanced", slog.Uint64("commitIndex", index))
}
