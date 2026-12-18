package raft

import (
	"context"

	"raftkv/internal/kv"
)

// Transport sends RPCs to configured peers. Implementations respect context
// cancellation and deadlines.
type Transport interface {
	RequestVote(ctx context.Context, target NodeID, request RequestVoteRequest) (RequestVoteResponse, error)
	AppendEntries(ctx context.Context, target NodeID, request AppendEntriesRequest) (AppendEntriesResponse, error)
}

// Store manages the durable Raft state for one node.
type Store interface {
	// Load returns an error for missing, unreadable, or corrupt state.
	Load(ctx context.Context) (PersistentState, error)
	// Save atomically replaces the persisted state. A nil error means the state
	// is durable. The implementation must not retain references to the input.
	Save(ctx context.Context, state PersistentState) error
}

// StateMachine applies committed commands in log order. Replicas must produce
// the same result from the same sequence of entries.
type StateMachine interface {
	Apply(command kv.Command) kv.Result
	Snapshot() map[string]string
}
