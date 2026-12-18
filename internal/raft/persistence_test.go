package raft

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"raftkv/internal/kv"
)

type testStore struct {
	state  PersistentState
	before func(PersistentState) error
}

func (s *testStore) Load(context.Context) (PersistentState, error) {
	state := s.state
	state.Log = slices.Clone(state.Log)
	return state, nil
}

func (s *testStore) Save(_ context.Context, state PersistentState) error {
	if s.before != nil {
		if err := s.before(state); err != nil {
			return err
		}
	}
	state.Log = slices.Clone(state.Log)
	s.state = state
	return nil
}

func restoreTestNode(t *testing.T, store Store) *Node {
	t.Helper()
	node, err := RestoreNode(context.Background(), "a", []NodeID{"a", "b", "c"}, store)
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func TestVoteIsDurableBeforeReplyAndRemainsGrantedAfterRestart(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	store := &testStore{before: func(next PersistentState) error {
		close(entered)
		<-release
		return nil
	}}
	node := restoreTestNode(t, store)
	done := make(chan RequestVoteResponse, 1)
	go func() {
		done <- node.HandleRequestVote(RequestVoteRequest{Term: 8, CandidateID: "b"})
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("vote did not reach storage")
	}
	select {
	case <-done:
		close(release)
		t.Fatal("vote was acknowledged before storage returned")
	default:
	}
	close(release)
	if reply := <-done; !reply.VoteGranted || reply.Term != 8 {
		t.Fatalf("vote reply = %+v", reply)
	}
	newNode := restoreTestNode(t, store)
	status := newNode.Status()
	if status.CurrentTerm != 8 || status.VotedFor != "b" {
		t.Fatalf("term or vote was lost: %+v", status)
	}
	if reply := newNode.HandleRequestVote(RequestVoteRequest{Term: 8, CandidateID: "c"}); reply.VoteGranted {
		t.Fatal("restarted node voted twice in one term")
	}
}

func TestDiskFailurePreventsElectionVoteAndReplication(t *testing.T) {
	diskErr := errors.New("injected disk failure")
	fail := func(PersistentState) error { return diskErr }
	t.Run("self vote", func(t *testing.T) {
		node := restoreTestNode(t, &testStore{before: fail})
		current, _ := node.pollElection()
		if current.role != Follower || current.term != 0 || !errors.Is(node.StorageError(), diskErr) {
			t.Fatalf("node advanced an election after failed save: %+v", current)
		}
		// Run must terminate after a fatal storage error, including one before its first round.
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := node.Run(ctx, memoryTransport{}, defaultTiming, nil); !errors.Is(err, ErrStorageUnavailable) {
			t.Fatalf("Run error = %v", err)
		}
	})
	t.Run("peer vote", func(t *testing.T) {
		node := restoreTestNode(t, &testStore{before: fail})
		if reply := node.HandleRequestVote(RequestVoteRequest{Term: 1, CandidateID: "b"}); reply.VoteGranted {
			t.Fatal("node granted a vote it could not save")
		}
		if state := node.Status(); state.CurrentTerm != 0 || state.VotedFor != "" {
			t.Fatalf("node published an unsaved term or vote: %+v", state)
		}
	})
	t.Run("follower append", func(t *testing.T) {
		before := LogEntry{Index: 1, Term: 1, Command: kv.Command{Operation: kv.Noop}}
		store := &testStore{state: PersistentState{CurrentTerm: 2, Log: []LogEntry{before}}, before: fail}
		node := restoreTestNode(t, store)
		replacement := LogEntry{Index: 1, Term: 2, Command: kv.Command{Operation: kv.Noop}}
		if reply := node.HandleAppendEntries(AppendEntriesRequest{
			Term: 2, LeaderID: "b", Entries: []LogEntry{replacement}, LeaderCommit: 1,
		}); reply.Success || node.Status().LastApplied != 0 || !slices.Equal(node.DebugLog(), []LogEntry{before}) {
			t.Fatal("failed suffix replacement was acknowledged, applied, or changed the old log")
		}
		if reply := node.HandleAppendEntries(AppendEntriesRequest{
			Term: 2, LeaderID: "b", Entries: []LogEntry{before}, LeaderCommit: 1,
		}); reply.Success || node.Status().LastApplied != 0 {
			t.Fatal("fatal disk failure did not prevent subsequent acknowledgments")
		}
	})
	t.Run("leader append", func(t *testing.T) {
		store := &testStore{}
		node := restoreTestNode(t, store)
		election, _ := node.pollElection()
		node.recordVote(election.term, "b", RequestVoteResponse{Term: election.term, VoteGranted: true})
		if node.Status().Role != Leader {
			t.Fatal("test did not elect the node")
		}
		store.before = fail
		_, err := node.Submit(context.Background(), kv.Command{Operation: kv.Put, Key: "k", Value: "v", RequestID: "put"})
		if !errors.Is(err, ErrStorageUnavailable) || node.Status().Role != Follower || len(node.DebugLog()) != 1 {
			t.Fatalf("leader accepted an unsaved command: %v, %+v", err, node.Status())
		}
	})
}

func TestStoppedNodeDeclinesLateRPCsWithoutWritingStorage(t *testing.T) {
	store := &testStore{before: func(PersistentState) error {
		t.Error("stopped node attempted a storage write")
		return errors.New("unexpected save")
	}}
	node := restoreTestNode(t, store)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := node.Run(ctx, memoryTransport{}, defaultTiming, nil); err != nil {
		t.Fatal(err)
	}
	if reply := node.HandleRequestVote(RequestVoteRequest{Term: 4, CandidateID: "b"}); reply.VoteGranted {
		t.Fatal("stopped node granted a vote")
	}
	if reply := node.HandleAppendEntries(AppendEntriesRequest{Term: 4, LeaderID: "b"}); reply.Success {
		t.Fatal("stopped node acknowledged replication")
	}
}
