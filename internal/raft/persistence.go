package raft

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
)

var ErrStorageUnavailable = errors.New("Raft storage unavailable")

// RestoreNode loads a provisioned node before it starts processing RPCs.
func RestoreNode(ctx context.Context, id NodeID, members []NodeID, store Store) (*Node, error) {
	if store == nil {
		return nil, errors.New("Raft storage is required")
	}
	node, err := NewNode(id, members)
	if err != nil {
		return nil, err
	}
	state, err := store.Load(ctx)
	if err != nil {
		return nil, err
	}
	if state.VotedFor != "" && (state.CurrentTerm == 0 || !slices.Contains(node.members, state.VotedFor)) {
		return nil, errors.New("invalid vote in persisted Raft state")
	}
	var term uint64
	for i, entry := range state.Log {
		if entry.Index != uint64(i)+1 || entry.Term == 0 || entry.Term < term ||
			entry.Term > state.CurrentTerm || !entry.Command.ValidLogCommand() {
			return nil, fmt.Errorf("invalid persisted log entry at position %d", i+1)
		}
		term = entry.Term
	}
	node.store = store
	node.persistent = state
	// Disk state alone provides no commit boundary. A leader must establish it.
	return node, nil
}

func (n *Node) StorageError() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.storageErr
}

func (n *Node) persistLocked(next PersistentState) error {
	if n.storageErr != nil {
		return n.storageErr
	}
	if n.store != nil {
		// Once started, this write belongs to Raft, even if a client disconnects.
		if err := n.store.Save(context.Background(), next); err != nil {
			n.storageErr = fmt.Errorf("%w: %w", ErrStorageUnavailable, err)
			n.leaderID = ""
			n.votes = nil
			n.setRoleLocked(Follower)
			n.recordEventLocked("storage_failed", slog.String("error", err.Error()))
			n.notifyLocked()
			return n.storageErr
		}
	}
	previousTerm := n.persistent.CurrentTerm
	n.persistent = next
	if previousTerm != next.CurrentTerm {
		n.recordEventLocked("term_changed", slog.Uint64("previousTerm", previousTerm))
	}
	return nil
}
