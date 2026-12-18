package raft

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

// Run drives elections and replication until ctx is canceled. It can be called
// once per node and returns after all its RPC workers have stopped.
func (n *Node) Run(ctx context.Context, transport Transport, timing Timing, logger *slog.Logger) error {
	if transport == nil {
		return errors.New("Raft transport is required")
	}
	if err := timing.Validate(); err != nil {
		return err
	}
	n.mu.Lock()
	if n.started {
		n.mu.Unlock()
		return errors.New("Raft node has already been started")
	}
	n.started = true
	n.timing = timing
	if logger != nil {
		n.logger = logger
	}
	n.resetElectionLocked()
	n.mu.Unlock()

	var workers sync.WaitGroup
	var active round
	cancelRound := func() {}

	for ctx.Err() == nil {
		current, wait := n.pollElection()
		if n.StorageError() != nil {
			break
		}
		if current.role != active.role || current.term != active.term {
			cancelRound()
			active = current
			var roundCtx context.Context
			roundCtx, cancelRound = context.WithCancel(ctx)
			n.startWorkers(roundCtx, &workers, transport, timing, current)
		}
		if current.role == Leader {
			select {
			case <-ctx.Done():
			case <-n.changed:
			}
		} else {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
			case <-n.changed:
			case <-timer.C:
			}
			timer.Stop()
		}
	}
	cancelRound()
	workers.Wait()
	n.mu.Lock()
	defer n.mu.Unlock()
	n.stopped = true
	n.leaderID = ""
	n.setRoleLocked(Follower)
	return n.storageErr
}

func (n *Node) startWorkers(ctx context.Context, workers *sync.WaitGroup, transport Transport, timing Timing, current round) {
	if current.role == Follower {
		return
	}
	for _, peer := range n.members {
		if peer == n.id {
			continue
		}
		workers.Add(1)
		go func(peer NodeID) {
			defer workers.Done()
			if current.role == Candidate {
				n.requestVote(ctx, transport, timing.RPCTimeout, peer, current)
			} else {
				n.replicate(ctx, transport, timing, peer, current.term)
			}
		}(peer)
	}
}

func (n *Node) requestVote(ctx context.Context, transport Transport, timeout time.Duration, peer NodeID, current round) {
	rpcCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	response, err := transport.RequestVote(rpcCtx, peer, RequestVoteRequest{
		Term: current.term, CandidateID: n.id,
		LastLogIndex: current.lastIndex, LastLogTerm: current.lastTerm,
	})
	if err == nil {
		n.recordVote(current.term, peer, response)
	}
}

func (n *Node) replicate(ctx context.Context, transport Transport, timing Timing, peer NodeID, term uint64) {
	ticker := time.NewTicker(timing.HeartbeatInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		request, wake, active := n.appendRequest(term, peer)
		if !active {
			return
		}
		rpcCtx, cancel := context.WithTimeout(ctx, timing.RPCTimeout)
		response, err := transport.AppendEntries(rpcCtx, peer, request)
		cancel()
		if err == nil {
			retry, active := n.recordAppendResponse(peer, request, response)
			if !active {
				return
			}
			if retry {
				continue
			}
		} else {
			// Retry an unavailable peer at heartbeat cadence.
			wake = nil
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-wake:
		}
	}
}
