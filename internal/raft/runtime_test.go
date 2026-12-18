package raft

import (
	"context"
	"testing"
	"time"

	"raftkv/internal/kv"
)

type blockingTransport struct {
	voteStarted chan struct{}
	voteStopped chan struct{}
	heartbeats  chan AppendEntriesRequest
}

func (b *blockingTransport) RequestVote(ctx context.Context, peer NodeID, request RequestVoteRequest) (RequestVoteResponse, error) {
	if peer == "c" {
		close(b.voteStarted)
		<-ctx.Done()
		close(b.voteStopped)
		return RequestVoteResponse{}, ctx.Err()
	}
	select {
	case <-b.voteStarted:
		return RequestVoteResponse{Term: request.Term, VoteGranted: true}, nil
	case <-ctx.Done():
		return RequestVoteResponse{}, ctx.Err()
	}
}

func (b *blockingTransport) AppendEntries(ctx context.Context, _ NodeID, request AppendEntriesRequest) (AppendEntriesResponse, error) {
	b.heartbeats <- request
	<-ctx.Done()
	return AppendEntriesResponse{}, ctx.Err()
}

func TestRunCancelsWorkersOnRoleChangeAndShutdown(t *testing.T) {
	node, err := NewNode("a", []NodeID{"a", "b", "c"})
	if err != nil {
		t.Fatal(err)
	}
	transport := &blockingTransport{
		voteStarted: make(chan struct{}), voteStopped: make(chan struct{}),
		heartbeats: make(chan AppendEntriesRequest, 2),
	}
	timing := Timing{
		HeartbeatInterval: 5 * time.Millisecond, ElectionTimeoutMin: 50 * time.Millisecond,
		ElectionTimeoutMax: 60 * time.Millisecond, RPCTimeout: time.Hour,
	}
	ctx, cancel := context.WithCancel(context.Background())
	var runErr error
	done := make(chan struct{})
	go func() {
		runErr = node.Run(ctx, transport, timing, nil)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("Run did not stop after cancellation")
		}
	})

	for i := 0; i < 2; i++ {
		select {
		case request := <-transport.heartbeats:
			if request.Term != 1 || request.LeaderID != "a" || len(request.Entries) != 1 ||
				request.Entries[0].Command.Operation != kv.Noop {
				t.Fatalf("unexpected initial AppendEntries: %+v", request)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("leader did not start a heartbeat worker for every peer")
		}
	}
	select {
	case <-transport.voteStopped:
	case <-time.After(2 * time.Second):
		t.Fatal("becoming leader did not cancel the outstanding vote RPC")
	}
	status := make(chan Status, 1)
	go func() { status <- node.Status() }()
	select {
	case result := <-status:
		if result.Role != Leader {
			t.Fatalf("unexpected status: %+v", result)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("an outstanding heartbeat blocked access to Raft state")
	}

	cancel()
	select {
	case <-done:
		if runErr != nil {
			t.Fatal(runErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not cancel and join its heartbeat workers")
	}
}
