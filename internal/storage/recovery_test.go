package storage

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"raftkv/internal/kv"
	"raftkv/internal/raft"
)

type runningNode struct {
	node   *raft.Node
	store  *FileStore
	cancel context.CancelFunc
	done   chan error
}

type diskCluster struct {
	t       *testing.T
	root    string
	members []raft.NodeID
	mu      sync.RWMutex
	active  map[raft.NodeID]*runningNode
}

func newDiskCluster(t *testing.T, size int) *diskCluster {
	t.Helper()
	cluster := &diskCluster{t: t, root: t.TempDir(), active: make(map[raft.NodeID]*runningNode)}
	for i := 1; i <= size; i++ {
		cluster.members = append(cluster.members, raft.NodeID(fmt.Sprintf("node-%d", i)))
	}
	for _, id := range cluster.members {
		if err := Init(context.Background(), cluster.dir(id), cluster.identity(id)); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		for _, id := range cluster.members {
			cluster.stop(id)
		}
	})
	return cluster
}

func (c *diskCluster) dir(id raft.NodeID) string { return filepath.Join(c.root, string(id)) }

func (c *diskCluster) identity(id raft.NodeID) Identity {
	return Identity{ClusterID: "recovery-test", NodeID: id, Members: c.members}
}

func (c *diskCluster) restore(id raft.NodeID) *runningNode {
	c.t.Helper()
	store, err := Open(c.dir(id), c.identity(id))
	if err != nil {
		c.t.Fatal(err)
	}
	node, err := raft.RestoreNode(context.Background(), id, c.members, store)
	if err != nil {
		_ = store.Close()
		c.t.Fatal(err)
	}
	process := &runningNode{node: node, store: store}
	c.t.Cleanup(func() {
		if process.cancel == nil {
			_ = store.Close()
		}
	})
	return process
}

func (c *diskCluster) start(process *runningNode) {
	ctx, cancel := context.WithCancel(context.Background())
	process.cancel, process.done = cancel, make(chan error, 1)
	id := process.node.Status().NodeID
	c.mu.Lock()
	c.active[id] = process
	c.mu.Unlock()
	go func() {
		process.done <- process.node.Run(ctx, diskTransport{c, id}, raft.Timing{
			HeartbeatInterval: 25 * time.Millisecond, ElectionTimeoutMin: 220 * time.Millisecond,
			ElectionTimeoutMax: 480 * time.Millisecond, RPCTimeout: 180 * time.Millisecond,
		}, nil)
	}()
}

func (c *diskCluster) stop(id raft.NodeID) {
	c.t.Helper()
	c.mu.Lock()
	process := c.active[id]
	delete(c.active, id)
	c.mu.Unlock()
	if process == nil {
		return
	}
	process.cancel()
	if err := <-process.done; err != nil {
		c.t.Error(err)
	}
	if err := process.store.Close(); err != nil {
		c.t.Error(err)
	}
}

type diskTransport struct {
	cluster *diskCluster
	source  raft.NodeID
}

func (d diskTransport) RequestVote(ctx context.Context, id raft.NodeID, req raft.RequestVoteRequest) (raft.RequestVoteResponse, error) {
	d.cluster.mu.RLock()
	defer d.cluster.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return raft.RequestVoteResponse{}, err
	}
	target := d.cluster.active[id]
	if target == nil || d.cluster.active[d.source] == nil {
		return raft.RequestVoteResponse{}, errors.New("test node stopped")
	}
	return target.node.HandleRequestVote(req), nil
}

func (d diskTransport) AppendEntries(ctx context.Context, id raft.NodeID, req raft.AppendEntriesRequest) (raft.AppendEntriesResponse, error) {
	d.cluster.mu.RLock()
	defer d.cluster.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return raft.AppendEntriesResponse{}, err
	}
	target := d.cluster.active[id]
	if target == nil || d.cluster.active[d.source] == nil {
		return raft.AppendEntriesResponse{}, errors.New("test node stopped")
	}
	return target.node.HandleAppendEntries(req), nil
}

func waitFor(t *testing.T, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal(description)
}

func (c *diskCluster) leader(minTerm uint64) *raft.Node {
	c.t.Helper()
	var leader *raft.Node
	waitFor(c.t, "no leader committed a NOOP in the required term", func() bool {
		c.mu.RLock()
		defer c.mu.RUnlock()
		for _, process := range c.active {
			node := process.node
			status := node.Status()
			if status.Role == raft.Leader && status.CurrentTerm >= minTerm && status.CommitIndex > 0 &&
				node.DebugLog()[status.CommitIndex-1].Term == status.CurrentTerm {
				leader = node
				return true
			}
		}
		return false
	})
	return leader
}

func submitKV(t *testing.T, node *raft.Node, cmd kv.Command) kv.Result {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	result, err := node.Submit(ctx, cmd)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func TestRecoverFollowerLeaderAndFullClusterFromDisks(t *testing.T) {
	for _, size := range []int{3, 5} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			cluster := newDiskCluster(t, size)
			for _, id := range cluster.members {
				cluster.start(cluster.restore(id))
			}
			leader := cluster.leader(1)
			writer := kv.Command{Operation: kv.Put, Key: "k", Value: "initial", RequestID: "original"}
			read := kv.Command{Operation: kv.Get, Key: "k", RequestID: "original-read"}
			submitKV(t, leader, writer)
			submitKV(t, leader, read)

			leaderID := leader.Status().NodeID
			followerID := cluster.members[0]
			if followerID == leaderID {
				followerID = cluster.members[1]
			}
			follower := cluster.active[followerID].node
			waitFor(t, "follower did not apply original write", func() bool { return follower.DebugKV()["k"] == "initial" })
			saved := follower.Status()
			cluster.stop(followerID)
			for i := 0; i < 4; i++ {
				submitKV(t, leader, kv.Command{Operation: kv.Put, Key: "k", Value: fmt.Sprint(i), RequestID: fmt.Sprint(i)})
			}
			restarted := cluster.restore(followerID)
			status := restarted.node.Status()
			if status.CurrentTerm != saved.CurrentTerm || status.LastLogIndex < saved.LastLogIndex ||
				status.CommitIndex != 0 || status.LastApplied != 0 || len(restarted.node.DebugKV()) != 0 {
				t.Fatalf("invalid follower restoration before leader contact: %+v", status)
			}
			cluster.start(restarted)
			waitFor(t, "restarted follower did not catch up", func() bool { return restarted.node.DebugKV()["k"] == "3" })

			oldTerm := leader.Status().CurrentTerm
			cluster.stop(leaderID)
			replacement := cluster.leader(oldTerm + 1)
			if result := submitKV(t, replacement, kv.Command{Operation: kv.Get, Key: "k", RequestID: "after-leader-stop"}); result.Value != "3" {
				t.Fatalf("new leader lost confirmed data: %+v", result)
			}
			previous := cluster.restore(leaderID)
			cluster.start(previous)
			waitFor(t, "restarted old leader did not catch up", func() bool { return previous.node.DebugKV()["k"] == "3" })

			replacementStatus := replacement.Status()
			offline := make(map[raft.NodeID]bool)
			for _, id := range cluster.members {
				if id != replacementStatus.NodeID && len(offline) < size-replacementStatus.Quorum {
					cluster.stop(id)
					offline[id] = true
				}
			}
			last := kv.Command{Operation: kv.Put, Key: "quorum-only", Value: "durable", RequestID: "last-before-reboot"}
			submitKV(t, replacement, last)
			quorumIndex := replacement.Status().CommitIndex

			for _, id := range cluster.members {
				cluster.stop(id)
			}
			var restored []*runningNode
			for _, id := range cluster.members {
				process := cluster.restore(id)
				if status := process.node.Status(); status.CommitIndex != 0 || status.LastApplied != 0 || status.LastLogIndex < 7 ||
					len(process.node.DebugKV()) != 0 {
					t.Fatalf("full restart trusted the unverified local log: %+v", status)
				}
				if offline[id] && process.node.Status().LastLogIndex >= quorumIndex {
					t.Fatal("test expected the last write to exist only on a quorum")
				}
				restored = append(restored, process)
			}
			for _, process := range restored {
				cluster.start(process)
			}
			leader = cluster.leader(replacementStatus.CurrentTerm + 1)
			if got := submitKV(t, leader, kv.Command{Operation: kv.Get, Key: last.Key, RequestID: "read-quorum-only"}); got.Value != last.Value {
				t.Fatalf("full reboot lost a write stored on just the quorum: %+v", got)
			}
			if result := submitKV(t, leader, read); result.Value != "initial" {
				t.Fatalf("original read result did not survive full restart: %+v", result)
			}
			submitKV(t, leader, writer)
			writer.Value = "conflicting retry"
			if result := submitKV(t, leader, writer); result.Error != kv.RequestIDConflict {
				t.Fatalf("expected preserved request ID conflict after restart, got %+v", result)
			}
			if result := submitKV(t, leader, kv.Command{Operation: kv.Get, Key: "k", RequestID: "after-full-restart"}); result.Value != "3" {
				t.Fatalf("full restart or retry lost the last confirmed value: %+v", result)
			}
		})
	}
}

func TestRecoveryAppliesOnlyPrefixConfirmedByLeader(t *testing.T) {
	cluster := newDiskCluster(t, 3)
	id, leaderID := cluster.members[0], cluster.members[1]
	first := cluster.restore(id)
	entries := []raft.LogEntry{
		{Index: 1, Term: 1, Command: kv.Command{Operation: kv.Put, Key: "k", Value: "committed", RequestID: "confirmed"}},
		{Index: 2, Term: 1, Command: kv.Command{Operation: kv.Put, Key: "k", Value: "uncommitted", RequestID: "tail"}},
	}
	if reply := first.node.HandleAppendEntries(raft.AppendEntriesRequest{
		Term: 1, LeaderID: leaderID, Entries: entries, LeaderCommit: 1,
	}); !reply.Success {
		t.Fatal(reply)
	}
	if err := first.store.Close(); err != nil {
		t.Fatal(err)
	}
	second := cluster.restore(id).node
	if status := second.Status(); status.LastLogIndex != 2 || status.LastApplied != 0 || len(second.DebugKV()) != 0 {
		t.Fatalf("load did not preserve the log or applied it prematurely: %+v", status)
	}
	if reply := second.HandleAppendEntries(raft.AppendEntriesRequest{
		Term: 1, LeaderID: leaderID, PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 1,
	}); !reply.Success || second.Status().LastApplied != 1 || second.DebugKV()["k"] != "committed" {
		t.Fatal("restart did not restore exactly the prefix confirmed by the leader")
	}
}
