package raft

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"raftkv/internal/kv"
)

func TestRaftSafetyAcrossPartitionAndReconciliation(t *testing.T) {
	cluster := startMemoryCluster(t, 5)
	old := cluster.leader(t, 1)
	submit(t, old, kv.Command{Operation: kv.Put, Key: "confirmed", Value: "original", RequestID: "original"})
	confirmed := old.Status().CommitIndex
	prefix := old.DebugLog()[:confirmed]

	type history struct {
		status Status
		log    []LogEntry
	}
	var histories []history
	capture := func() {
		for _, node := range cluster.nodes {
			histories = append(histories, history{node.Status(), node.DebugLog()})
		}
	}
	capture()
	cluster.isolate(old.id, true)
	for _, id := range []string{"tail-1", "tail-2"} {
		before := old.DebugLog()
		expectTimeout(t, old, kv.Command{Operation: kv.Put, Key: id, Value: "uncommitted", RequestID: id})
		after := old.DebugLog()
		if old.Status().Role != Leader || len(after) != len(before)+1 || !slices.Equal(after[:len(before)], before) {
			t.Fatal("Leader Append-Only violated while the old leader appended in isolation")
		}
	}
	replacement := cluster.leader(t, old.Status().CurrentTerm+1)
	if log := replacement.DebugLog(); len(log) < len(prefix) || !slices.Equal(log[:len(prefix)], prefix) {
		t.Fatal("Leader Completeness violated: new leader must contain the entire confirmed prefix")
	}
	submit(t, replacement, kv.Command{Operation: kv.Put, Key: "confirmed", Value: "new", RequestID: "majority"})
	capture()
	cluster.isolate(old.id, false)
	eventually(t, "isolated leader did not reconcile with the majority", func() bool {
		return old.DebugKV()["confirmed"] == "new" && slices.Equal(old.DebugLog(), replacement.DebugLog())
	})
	capture()

	leaders := make(map[uint64]NodeID)
	for _, node := range cluster.nodes {
		for _, event := range node.DebugEvents() {
			if event.Name == "leader_elected" {
				if previous := leaders[event.CurrentTerm]; previous != "" && previous != event.NodeID {
					t.Fatalf("Election Safety violated in term %d: %s and %s", event.CurrentTerm, previous, event.NodeID)
				}
				leaders[event.CurrentTerm] = event.NodeID
			}
		}
	}
	if len(leaders) < 2 {
		t.Fatal("test did not observe two distinct election terms")
	}
	applied := make(map[uint64]LogEntry)
	for i, h := range histories {
		for _, entry := range h.log[:h.status.LastApplied] {
			if previous, found := applied[entry.Index]; found && previous != entry {
				t.Fatalf("State Machine Safety violated at index %d: %+v vs %+v", entry.Index, previous, entry)
			}
			applied[entry.Index] = entry
		}
		for _, other := range histories[:i] {
			for j := 0; j < min(len(h.log), len(other.log)); j++ {
				if h.log[j].Term == other.log[j].Term && !slices.Equal(h.log[:j+1], other.log[:j+1]) {
					t.Fatalf("Log Matching violated: logs agree on index %d and term %d but not its prefix", j+1, h.log[j].Term)
				}
			}
		}
	}
	if _, applied := old.DebugKV()["tail-1"]; applied {
		t.Fatal("the losing uncommitted command was applied")
	}
}

func TestConcurrentReadsRespectCompletedWritesAndTheirLogPosition(t *testing.T) {
	cluster := startMemoryCluster(t, 3)
	leader := cluster.leader(t, 1)
	submit(t, leader, kv.Command{Operation: kv.Put, Key: "counter", Value: "0", RequestID: "start"})

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	var confirmed atomic.Int64
	var workers sync.WaitGroup
	type readResult struct{ id, value string }
	results := make(chan readResult, 32)
	workers.Add(1)
	go func() {
		defer workers.Done()
		for i := 1; i <= 16; i++ {
			_, err := leader.Submit(ctx, kv.Command{Operation: kv.Put, Key: "counter", Value: strconv.Itoa(i), RequestID: fmt.Sprintf("put-%d", i)})
			if err != nil {
				t.Error(err)
				return
			}
			confirmed.Store(int64(i))
		}
	}()
	for reader := 0; reader < 4; reader++ {
		workers.Add(1)
		go func(reader int) {
			defer workers.Done()
			for i := 0; i < 8; i++ {
				known := confirmed.Load()
				id := fmt.Sprintf("read-%d-%d", reader, i)
				result, err := leader.Submit(ctx, kv.Command{Operation: kv.Get, Key: "counter", RequestID: id})
				got, parseErr := strconv.ParseInt(result.Value, 10, 64)
				if err != nil || result.Error != "" || parseErr != nil || got < known {
					t.Errorf("GET %s began after PUT %d completed, got %+v: %v", id, known, result, err)
					return
				}
				results <- readResult{id, result.Value}
			}
		}(reader)
	}
	workers.Wait()
	close(results)
	logValues := make(map[string]string)
	var value string
	for _, entry := range leader.DebugLog() {
		if entry.Command.Key != "counter" {
			continue
		}
		switch entry.Command.Operation {
		case kv.Put:
			value = entry.Command.Value
		case kv.Get:
			logValues[entry.Command.RequestID] = value
		}
	}
	if len(results) != 32 || value != "16" {
		t.Errorf("workload incomplete: %d reads, final value %q", len(results), value)
	}
	for result := range results {
		if logValues[result.id] != result.value {
			t.Errorf("GET %s returned %q, want %q at its committed log position", result.id, result.value, logValues[result.id])
		}
	}
}
