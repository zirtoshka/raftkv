package raft

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"raftkv/internal/kv"
)

type memoryNetwork struct {
	nodes   []*Node
	mu      sync.RWMutex
	blocked map[NodeID]bool
}

type memoryTransport struct {
	source  NodeID
	network *memoryNetwork
}

func (m memoryTransport) target(ctx context.Context, id NodeID) (*Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.network.mu.RLock()
	defer m.network.mu.RUnlock()
	if m.network.blocked[m.source] || m.network.blocked[id] {
		return nil, errors.New("test network disconnected")
	}
	for _, node := range m.network.nodes {
		if node.id == id {
			return node, nil
		}
	}
	return nil, fmt.Errorf("unknown peer %s", id)
}

func (m memoryTransport) RequestVote(ctx context.Context, id NodeID, request RequestVoteRequest) (RequestVoteResponse, error) {
	node, err := m.target(ctx, id)
	if err != nil {
		return RequestVoteResponse{}, err
	}
	return node.HandleRequestVote(request), nil
}

func (m memoryTransport) AppendEntries(ctx context.Context, id NodeID, request AppendEntriesRequest) (AppendEntriesResponse, error) {
	node, err := m.target(ctx, id)
	if err != nil {
		return AppendEntriesResponse{}, err
	}
	return node.HandleAppendEntries(request), nil
}

func (m *memoryNetwork) isolate(id NodeID, blocked bool) {
	m.mu.Lock()
	m.blocked[id] = blocked
	m.mu.Unlock()
}

func startMemoryCluster(t *testing.T, size int) *memoryNetwork {
	t.Helper()
	m := &memoryNetwork{blocked: make(map[NodeID]bool)}
	members := make([]NodeID, size)
	for i := range members {
		members[i] = NodeID(fmt.Sprintf("node-%d", i+1))
	}
	for _, id := range members {
		node, err := NewNode(id, members)
		if err != nil {
			t.Fatal(err)
		}
		m.nodes = append(m.nodes, node)
	}
	timing := Timing{
		HeartbeatInterval: 15 * time.Millisecond, ElectionTimeoutMin: 150 * time.Millisecond,
		ElectionTimeoutMax: 350 * time.Millisecond, RPCTimeout: 50 * time.Millisecond,
	}
	ctx, cancel := context.WithCancel(context.Background())
	var workers sync.WaitGroup
	for _, node := range m.nodes {
		workers.Add(1)
		go func(node *Node) {
			defer workers.Done()
			if err := node.Run(ctx, memoryTransport{node.id, m}, timing, nil); err != nil {
				t.Error(err)
			}
		}(node)
	}
	t.Cleanup(func() {
		cancel()
		workers.Wait()
	})
	return m
}

func eventually(t *testing.T, detail string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal(detail)
}

func (m *memoryNetwork) leader(t *testing.T, minTerm uint64) *Node {
	t.Helper()
	var leader *Node
	eventually(t, "leader did not commit an entry in the required term", func() bool {
		for _, node := range m.nodes {
			status := node.Status()
			if status.Role == Leader && status.CurrentTerm >= minTerm && status.CommitIndex > 0 {
				log := node.DebugLog()
				if log[status.CommitIndex-1].Term == status.CurrentTerm {
					leader = node
					return true
				}
			}
		}
		return false
	})
	return leader
}

func submit(t *testing.T, node *Node, command kv.Command) kv.Result {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	result, err := node.Submit(ctx, command)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func expectTimeout(t *testing.T, node *Node, command kv.Command) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if result, err := node.Submit(ctx, command); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want deadline exceeded, got %+v, %v", result, err)
	}
}

func TestKVOperationsReplicateAndApplyOnAllNodes(t *testing.T) {
	for _, size := range []int{3, 5} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			cluster := startMemoryCluster(t, size)
			leader := cluster.leader(t, 1)
			commands := []kv.Command{
				{Operation: kv.Put, Key: "k", Value: "one", RequestID: "put-1"},
				{Operation: kv.Get, Key: "k", RequestID: "get-1"},
				{Operation: kv.Put, Key: "k", Value: "two", RequestID: "put-2"},
				{Operation: kv.Get, Key: "k", RequestID: "get-2"},
				{Operation: kv.Delete, Key: "k", RequestID: "delete"},
				{Operation: kv.Get, Key: "k", RequestID: "get-3"},
			}
			want := []kv.Result{{}, {Value: "one"}, {}, {Value: "two"}, {}, {Error: kv.NotFound}}
			for i, command := range commands {
				if result := submit(t, leader, command); result != want[i] {
					t.Fatalf("%+v returned %+v, want %+v", command, result, want[i])
				}
			}
			log := leader.DebugLog()
			if log[0].Command.Operation != kv.Noop || len(log) != len(commands)+1 {
				t.Fatalf("want NOOP followed by all commands, got %+v", log)
			}
			eventually(t, "not all followers received and applied the complete log", func() bool {
				for _, node := range cluster.nodes {
					status := node.Status()
					if status.CommitIndex != uint64(len(log)) || status.LastApplied != status.CommitIndex ||
						!slices.Equal(node.DebugLog(), log) || len(node.DebugKV()) != 0 {
						return false
					}
				}
				return true
			})
		})
	}
}

func TestUnavailableFollowerCatchesUp(t *testing.T) {
	cluster := startMemoryCluster(t, 3)
	leader := cluster.leader(t, 1)
	var lagging *Node
	for _, node := range cluster.nodes {
		if node != leader {
			lagging = node
			break
		}
	}
	cluster.isolate(lagging.id, true)
	for i := 0; i < 8; i++ {
		command := kv.Command{Operation: kv.Put, Key: "k", Value: fmt.Sprint(i), RequestID: fmt.Sprint(i)}
		if result := submit(t, leader, command); result.Error != "" {
			t.Fatal(result)
		}
	}
	if _, applied := lagging.DebugKV()["k"]; applied {
		t.Fatal("isolated follower already applied the command")
	}
	cluster.isolate(lagging.id, false)
	eventually(t, "follower did not catch up after being reconnected", func() bool {
		return lagging.DebugKV()["k"] == "7" && lagging.Status().LastApplied >= 9
	})
}

func TestIsolatedLeaderTimesOutAndDoesNotApplyUncommittedCommands(t *testing.T) {
	cluster := startMemoryCluster(t, 3)
	leader := cluster.leader(t, 1)
	submit(t, leader, kv.Command{Operation: kv.Put, Key: "k", Value: "committed", RequestID: "put"})
	read := kv.Command{Operation: kv.Get, Key: "k", RequestID: "read"}
	submit(t, leader, read)
	cluster.isolate(leader.id, true)
	initial := leader.Status()

	expectTimeout(t, leader, kv.Command{Operation: kv.Put, Key: "k", Value: "uncommitted", RequestID: "isolated-put"})
	expectTimeout(t, leader, read)
	read.RequestID = "fresh-read"
	expectTimeout(t, leader, read)

	status := leader.Status()
	if status.CommitIndex != initial.CommitIndex || status.LastApplied != initial.LastApplied ||
		status.LastLogIndex != initial.LastLogIndex+3 || leader.DebugKV()["k"] != "committed" {
		t.Fatalf("isolated leader applied a command without a quorum: %+v", status)
	}
}

func TestTimedOutWriteCanCommitLater(t *testing.T) {
	cluster := newTestCluster(t, 3, 0)
	leader := cluster.elect(0, cluster.nodes)
	peer := cluster.nodes[1]
	noop, _, _ := leader.appendRequest(1, peer.id)
	leader.recordAppendResponse(peer.id, noop, peer.HandleAppendEntries(noop))

	expectTimeout(t, leader, kv.Command{Operation: kv.Put, Key: "k", Value: "late", RequestID: "late"})
	if _, found := leader.DebugKV()["k"]; found {
		t.Fatal("write applied before it could reach a quorum")
	}
	entry, _, _ := leader.appendRequest(1, peer.id)
	leader.recordAppendResponse(peer.id, entry, peer.HandleAppendEntries(entry))
	if leader.DebugKV()["k"] != "late" {
		t.Fatal("Raft did not commit the timed out command after it reached the quorum")
	}
}

func TestLeaderChangePreservesCommittedStateAndRepairsConflictingTail(t *testing.T) {
	cluster := startMemoryCluster(t, 3)
	old := cluster.leader(t, 1)
	original := kv.Command{Operation: kv.Put, Key: "keep", Value: "preserved", RequestID: "keep"}
	submit(t, old, original)
	originalIndex := old.Status().CommitIndex
	term := old.Status().CurrentTerm
	cluster.isolate(old.id, true)
	expectTimeout(t, old, kv.Command{Operation: kv.Put, Key: "discard", Value: "old tail", RequestID: "discard"})

	leader := cluster.leader(t, term+1)
	if leader == old || leader.DebugKV()["keep"] != "preserved" || leader.Status().CommitIndex <= originalIndex {
		t.Fatalf("new leader did not preserve the committed prefix: %+v", leader.Status())
	}
	submit(t, leader, kv.Command{Operation: kv.Put, Key: "new", Value: "new term", RequestID: "new"})
	original.Value = "different"
	if got := submit(t, leader, original); got.Error != kv.RequestIDConflict {
		t.Fatalf("deduplication result lost after leader change: %+v", got)
	}
	cluster.isolate(old.id, false)
	want := map[string]string{"keep": "preserved", "new": "new term"}
	eventually(t, "old leader did not remove the conflicting tail and apply the new log", func() bool {
		return maps.Equal(old.DebugKV(), want) && slices.Equal(old.DebugLog(), leader.DebugLog()) &&
			old.Status().LastApplied == leader.Status().LastApplied
	})
	if !slices.ContainsFunc(old.DebugEvents(), func(event Event) bool { return event.Name == "log_truncated" }) {
		t.Fatal("old leader did not record the tail replacement")
	}
}

func TestConcurrentRequestsAndDeduplication(t *testing.T) {
	cluster := startMemoryCluster(t, 3)
	leader := cluster.leader(t, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	const count = 24
	var workers sync.WaitGroup
	for i := 0; i < count; i++ {
		workers.Add(1)
		go func(i int) {
			defer workers.Done()
			key := fmt.Sprintf("key-%d", i)
			res, err := leader.Submit(ctx, kv.Command{Operation: kv.Put, Key: key, Value: key, RequestID: key})
			if err != nil || res.Error != "" {
				t.Errorf("concurrent PUT %s: %+v, %v", key, res, err)
			}
		}(i)
	}
	workers.Wait()
	if len(leader.DebugKV()) != count {
		t.Fatal("one or more concurrent writes were lost")
	}

	first := kv.Command{Operation: kv.Put, Key: "k", Value: "first", RequestID: "once"}
	submit(t, leader, first)
	read := kv.Command{Operation: kv.Get, Key: "k", RequestID: "cached-read"}
	submit(t, leader, read)
	submit(t, leader, kv.Command{Operation: kv.Put, Key: "k", Value: "latest", RequestID: "update"})
	submit(t, leader, first)
	if cached := submit(t, leader, read); cached.Value != "first" {
		t.Fatalf("retried read lost original result: %+v", cached)
	}
	if latest := leader.DebugKV()["k"]; latest != "latest" {
		t.Fatalf("retried write executed again: %s", latest)
	}
	first.Value = "conflict"
	if res := submit(t, leader, first); res.Error != kv.RequestIDConflict || leader.DebugKV()["k"] != "latest" {
		t.Fatalf("reused requestId changed the original operation: %+v", res)
	}
}

func TestLeaderCommitsPreviousTermOnlyThroughCurrentTermEntry(t *testing.T) {
	cluster := newTestCluster(t, 3, 0)
	leader, peer := cluster.nodes[0], cluster.nodes[1]
	command := kv.Command{Operation: kv.Put, Key: "old", Value: "value", RequestID: "old"}
	leader.persistent = PersistentState{CurrentTerm: 1, Log: []LogEntry{{Index: 1, Term: 1, Command: command}}}
	cluster.elect(0, cluster.nodes)
	term := leader.Status().CurrentTerm
	initial, _, _ := leader.appendRequest(term, peer.id)
	if reply := peer.HandleAppendEntries(initial); reply.Success {
		t.Fatal("follower accepted an entry with a missing prefix")
	} else {
		leader.recordAppendResponse(peer.id, initial, reply)
	}
	old, _, _ := leader.appendRequest(term, peer.id)
	leader.recordAppendResponse(peer.id, old, peer.HandleAppendEntries(old))
	if status := leader.Status(); status.CommitIndex != 0 || len(leader.DebugKV()) != 0 {
		t.Fatalf("majority prematurely committed an older term: %+v", status)
	}
	noop, _, _ := leader.appendRequest(term, peer.id)
	leader.recordAppendResponse(peer.id, noop, peer.HandleAppendEntries(noop))
	if status := leader.Status(); status.CommitIndex != 2 || status.LastApplied != 2 || leader.DebugKV()["old"] != "value" {
		t.Fatalf("new term NOOP did not commit the preceding entry: %+v", status)
	}
}

func TestFollowerAppliesOnlyMatchedPrefixAndProtectsCommittedEntries(t *testing.T) {
	node, err := NewNode("a", []NodeID{"a", "b", "c"})
	if err != nil {
		t.Fatal(err)
	}
	entries := []LogEntry{
		{Index: 1, Term: 1, Command: kv.Command{Operation: kv.Put, Key: "k", Value: "first", RequestID: "first"}},
		{Index: 2, Term: 1, Command: kv.Command{Operation: kv.Put, Key: "k", Value: "tail", RequestID: "tail"}},
	}
	if reply := node.HandleAppendEntries(AppendEntriesRequest{Term: 1, LeaderID: "b", Entries: entries, LeaderCommit: 1}); !reply.Success {
		t.Fatal(reply)
	}
	reply := node.HandleAppendEntries(AppendEntriesRequest{Term: 2, LeaderID: "c", PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 2})
	if !reply.Success || node.Status().LastApplied != 1 || node.DebugKV()["k"] != "first" {
		t.Fatal("heartbeat committed a suffix that it had not matched")
	}
	conflict := LogEntry{Index: 1, Term: 2, Command: kv.Command{Operation: kv.Noop}}
	reply = node.HandleAppendEntries(AppendEntriesRequest{Term: 2, LeaderID: "c", Entries: []LogEntry{conflict}})
	if reply.Success || !slices.Equal(node.DebugLog(), entries) {
		t.Fatal("conflicting RPC overwrote a committed entry")
	}
}

func TestDebugEventsRetainOnlyTheLatestEvents(t *testing.T) {
	node, err := NewNode("a", []NodeID{"a", "b", "c"})
	if err != nil {
		t.Fatal(err)
	}
	for index := uint64(1); index <= eventHistoryLimit+10; index++ {
		entry := LogEntry{Index: index, Term: 1, Command: kv.Command{Operation: kv.Noop}}
		reply := node.HandleAppendEntries(AppendEntriesRequest{
			Term: 1, LeaderID: "b", PrevLogIndex: index - 1, PrevLogTerm: min(1, index-1),
			Entries: []LogEntry{entry}, LeaderCommit: index,
		})
		if !reply.Success {
			t.Fatalf("entry %d rejected", index)
		}
	}
	events := node.DebugEvents()
	if len(events) != eventHistoryLimit || events[0].Name != "log_replicated" ||
		events[0].Details["fromIndex"] != uint64(eventHistoryLimit/2+11) ||
		events[len(events)-1].Details["commitIndex"] != uint64(eventHistoryLimit+10) {
		t.Fatalf("unexpected event history length or endpoints: %d", len(events))
	}
}
