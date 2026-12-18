package raft

import (
	"context"
	"errors"
	"fmt"

	"raftkv/internal/kv"
)

var ErrInvalidCommand = errors.New("invalid client command")

type NotLeaderError struct {
	LeaderID NodeID
}

func (e *NotLeaderError) Error() string { return "node is not the leader" }

// Submit waits for this attempt to be committed and applied. Canceling the
// wait leaves the log entry available for Raft to commit or replace.
func (n *Node) Submit(ctx context.Context, command kv.Command) (kv.Result, error) {
	if err := command.ValidateClient(); err != nil {
		return kv.Result{}, fmt.Errorf("%w: %w", ErrInvalidCommand, err)
	}

	n.mu.Lock()
	if n.storageErr != nil {
		err := n.storageErr
		n.mu.Unlock()
		return kv.Result{}, err
	}
	if err := ctx.Err(); err != nil {
		n.mu.Unlock()
		return kv.Result{}, err
	}
	if n.role != Leader {
		err := &NotLeaderError{LeaderID: n.leaderID}
		n.mu.Unlock()
		return kv.Result{}, err
	}
	index, err := n.appendLocked(command)
	if err != nil {
		n.mu.Unlock()
		return kv.Result{}, err
	}
	waiter := make(chan kv.Result, 1)
	n.pending[index] = waiter
	n.mu.Unlock()

	select {
	case result, applied := <-waiter:
		if !applied {
			if err := n.StorageError(); err != nil {
				return kv.Result{}, err
			}
		}
		if err := ctx.Err(); err != nil {
			return kv.Result{}, err
		}
		if !applied {
			return kv.Result{}, &NotLeaderError{LeaderID: n.Status().LeaderID}
		}
		return result, nil
	case <-ctx.Done():
		n.mu.Lock()
		if n.pending[index] == waiter {
			delete(n.pending, index)
		}
		n.mu.Unlock()
		return kv.Result{}, ctx.Err()
	}
}
