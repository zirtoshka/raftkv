package fault

import (
	"context"
	"errors"
	"testing"
	"time"

	"raftkv/internal/raft"
)

type recordingTransport struct {
	calls int
}

func (t *recordingTransport) RequestVote(context.Context, raft.NodeID, raft.RequestVoteRequest) (raft.RequestVoteResponse, error) {
	t.calls++
	return raft.RequestVoteResponse{VoteGranted: true}, nil
}

func (t *recordingTransport) AppendEntries(context.Context, raft.NodeID, raft.AppendEntriesRequest) (raft.AppendEntriesResponse, error) {
	t.calls++
	return raft.AppendEntriesResponse{Success: true}, nil
}

func TestFaultsBlockVotesAndAppendEntriesInBothConfiguredDirections(t *testing.T) {
	sink := &recordingTransport{}
	for _, peer := range []raft.NodeID{"a", "b"} {
		transport := NewTransport(sink, map[raft.NodeID]string{peer: "unused", "c": "unused"})
		if err := transport.Replace(map[raft.NodeID]Rule{peer: {Blocked: true}}); err != nil {
			t.Fatal(err)
		}
		if _, err := transport.RequestVote(context.Background(), peer, raft.RequestVoteRequest{}); !errors.Is(err, ErrDropped) {
			t.Fatalf("vote to %s was not blocked: %v", peer, err)
		}
		if _, err := transport.AppendEntries(context.Background(), peer, raft.AppendEntriesRequest{}); !errors.Is(err, ErrDropped) {
			t.Fatalf("AppendEntries to %s was not blocked: %v", peer, err)
		}
		if _, err := transport.AppendEntries(context.Background(), "c", raft.AppendEntriesRequest{}); err != nil {
			t.Fatalf("unaffected link failed: %v", err)
		}
		if err := transport.Replace(nil); err != nil {
			t.Fatal(err)
		}
		if _, err := transport.RequestVote(context.Background(), peer, raft.RequestVoteRequest{}); err != nil {
			t.Fatalf("reset did not restore link: %v", err)
		}
	}
	if sink.calls != 4 {
		t.Fatalf("forwarded %d calls, want 4", sink.calls)
	}
}

func TestFaultDelayRespectsDeadlineAndDropProbability(t *testing.T) {
	sink := &recordingTransport{}
	transport := NewTransport(sink, map[raft.NodeID]string{"b": "unused"})
	if err := transport.Replace(map[raft.NodeID]Rule{"b": {DelayMS: 1000}}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := transport.RequestVote(ctx, "b", raft.RequestVoteRequest{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("delayed call ignored the RPC deadline: %v", err)
	}
	if err := transport.Replace(map[raft.NodeID]Rule{"b": {DropProbability: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := transport.Replace(map[raft.NodeID]Rule{"unknown": {Blocked: true}}); err == nil {
		t.Fatal("invalid update passed validation")
	}
	if _, err := transport.AppendEntries(context.Background(), "b", raft.AppendEntriesRequest{}); !errors.Is(err, ErrDropped) {
		t.Fatalf("drop probability of 1 did not drop call: %v", err)
	}
	if sink.calls != 0 {
		t.Fatalf("unexpected forwarded calls: %d", sink.calls)
	}
}
