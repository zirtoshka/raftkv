// Package raft defines node state and the protocol for Raft consensus.
package raft

import "raftkv/internal/kv"

// NodeID is a stable identifier from the cluster configuration.
type NodeID string

// Role represents a node's current role in the protocol.
type Role string

const (
	Follower  Role = "follower"
	Candidate Role = "candidate"
	Leader    Role = "leader"
)

// LogEntry contains a state machine command. Log indexes start at 1.
type LogEntry struct {
	Index   uint64     `json:"index"`
	Term    uint64     `json:"term"`
	Command kv.Command `json:"command"`
}

type RequestVoteRequest struct {
	Term         uint64 `json:"term"`
	CandidateID  NodeID `json:"candidate_id"`
	LastLogIndex uint64 `json:"last_log_index"`
	LastLogTerm  uint64 `json:"last_log_term"`
}

type RequestVoteResponse struct {
	Term        uint64 `json:"term"`
	VoteGranted bool   `json:"vote_granted"`
}

type AppendEntriesRequest struct {
	Term         uint64     `json:"term"`
	LeaderID     NodeID     `json:"leader_id"`
	PrevLogIndex uint64     `json:"prev_log_index"`
	PrevLogTerm  uint64     `json:"prev_log_term"`
	Entries      []LogEntry `json:"entries"`
	LeaderCommit uint64     `json:"leader_commit"`
}

type AppendEntriesResponse struct {
	Term    uint64 `json:"term"`
	Success bool   `json:"success"`
}

// PersistentState is the term, vote, and log persisted together by a node.
// An empty VotedFor represents no vote in this term.
type PersistentState struct {
	CurrentTerm uint64     `json:"current_term"`
	VotedFor    NodeID     `json:"voted_for"`
	Log         []LogEntry `json:"log"`
}
