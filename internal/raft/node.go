package raft

import (
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"time"

	"raftkv/internal/kv"
)

type Timing struct {
	HeartbeatInterval  time.Duration
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	RPCTimeout         time.Duration
}

func (t Timing) Validate() error {
	if t.HeartbeatInterval <= 0 || t.HeartbeatInterval >= t.ElectionTimeoutMin ||
		t.ElectionTimeoutMin >= t.ElectionTimeoutMax {
		return fmt.Errorf("timing must satisfy 0 < heartbeat_interval < election_timeout_min < election_timeout_max")
	}
	if t.RPCTimeout <= 0 {
		return fmt.Errorf("rpc_timeout must be positive")
	}
	return nil
}

var defaultTiming = Timing{
	HeartbeatInterval: 100 * time.Millisecond, ElectionTimeoutMin: 350 * time.Millisecond,
	ElectionTimeoutMax: 700 * time.Millisecond, RPCTimeout: 200 * time.Millisecond,
}

var discardLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

// Node holds the local Raft state and its fixed cluster membership.
type Node struct {
	id      NodeID
	members []NodeID
	changed chan struct{}
	now     func() time.Time
	random  func(int64) int64

	mu               sync.Mutex
	started          bool
	stopped          bool
	timing           Timing
	logger           *slog.Logger
	store            Store
	storageErr       error
	persistent       PersistentState
	role             Role
	leaderID         NodeID
	commitIndex      uint64
	lastApplied      uint64
	electionDeadline time.Time
	electionCount    uint64
	votes            map[NodeID]struct{}
	replicas         map[NodeID]*replicaProgress
	machine          StateMachine
	pending          map[uint64]chan kv.Result
	events           []Event
}

// Status is a snapshot of the local state exposed by the node's HTTP API.
type Status struct {
	NodeID        NodeID `json:"nodeId"`
	Role          Role   `json:"role"`
	CurrentTerm   uint64 `json:"currentTerm"`
	LeaderID      NodeID `json:"leaderId"`
	VotedFor      NodeID `json:"votedFor"`
	LastLogIndex  uint64 `json:"lastLogIndex"`
	CommitIndex   uint64 `json:"commitIndex"`
	LastApplied   uint64 `json:"lastApplied"`
	ElectionCount uint64 `json:"electionCount"`
	ClusterSize   int    `json:"cluster_size"`
	Quorum        int    `json:"quorum"`
}

// NewNode creates a follower at term 0. Members includes the local node.
func NewNode(id NodeID, members []NodeID) (*Node, error) {
	if len(members) != 3 && len(members) != 5 {
		return nil, fmt.Errorf("cluster must have 3 or 5 members, got %d", len(members))
	}

	seen := make(map[NodeID]struct{}, len(members))
	for _, member := range members {
		if member == "" || strings.TrimSpace(string(member)) != string(member) {
			return nil, fmt.Errorf("invalid member ID %q", member)
		}
		if _, exists := seen[member]; exists {
			return nil, fmt.Errorf("duplicate member ID %q", member)
		}
		seen[member] = struct{}{}
	}
	if _, exists := seen[id]; !exists {
		return nil, fmt.Errorf("local node %q is not in the cluster", id)
	}

	return &Node{
		id: id, members: slices.Clone(members), role: Follower,
		changed: make(chan struct{}, 1), now: time.Now, random: rand.Int63n,
		timing: defaultTiming, logger: discardLogger,
		machine: kv.NewMachine(), pending: make(map[uint64]chan kv.Result),
	}, nil
}

func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.statusLocked()
}

func (n *Node) statusLocked() Status {
	index, _ := n.lastLogLocked()
	return Status{
		NodeID:        n.id,
		Role:          n.role,
		CurrentTerm:   n.persistent.CurrentTerm,
		LeaderID:      n.leaderID,
		VotedFor:      n.persistent.VotedFor,
		LastLogIndex:  index,
		CommitIndex:   n.commitIndex,
		LastApplied:   n.lastApplied,
		ElectionCount: n.electionCount,
		ClusterSize:   len(n.members),
		Quorum:        n.quorum(),
	}
}

func (n *Node) quorum() int {
	return len(n.members)/2 + 1
}

func (n *Node) isPeer(id NodeID) bool {
	return id != n.id && slices.Contains(n.members, id)
}

func (n *Node) lastLogLocked() (index, term uint64) {
	if size := len(n.persistent.Log); size > 0 {
		last := n.persistent.Log[size-1]
		return last.Index, last.Term
	}
	return 0, 0
}

func (n *Node) setRoleLocked(role Role) {
	if n.role != role {
		previous := n.role
		n.role = role
		if previous == Leader {
			n.replicas = nil
			for index, result := range n.pending {
				close(result)
				delete(n.pending, index)
			}
		}
		n.recordEventLocked("role_changed", slog.String("previousRole", string(previous)), slog.String("role", string(role)))
		n.notifyLocked()
	}
}

func (n *Node) resetElectionLocked() {
	minimum := n.timing.ElectionTimeoutMin
	spread := n.timing.ElectionTimeoutMax - minimum
	timeout := minimum + time.Duration(n.random(int64(spread)+1))
	n.electionDeadline = n.now().Add(timeout)
	n.notifyLocked()
}

func (n *Node) notifyLocked() {
	select {
	case n.changed <- struct{}{}:
	default:
	}
}
