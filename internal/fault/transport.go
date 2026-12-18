// Package fault injects network faults into outgoing Raft RPCs.
package fault

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"sync"
	"time"

	"raftkv/internal/raft"
)

var ErrDropped = errors.New("Raft RPC dropped by demo fault rule")

type Rule struct {
	Blocked         bool    `json:"blocked,omitempty"`
	DelayMS         int     `json:"delayMs,omitempty"`
	DropProbability float64 `json:"dropProbability,omitempty"`
}

func (r Rule) Validate() error {
	if r.DelayMS < 0 || r.DelayMS > 60_000 {
		return errors.New("delayMs must be between 0 and 60000")
	}
	if math.IsNaN(r.DropProbability) || r.DropProbability < 0 || r.DropProbability > 1 {
		return errors.New("dropProbability must be between 0 and 1")
	}
	return nil
}

type Transport struct {
	next  raft.Transport
	peers map[raft.NodeID]string

	mu    sync.RWMutex
	rules map[raft.NodeID]Rule
}

func NewTransport(next raft.Transport, peers map[raft.NodeID]string) *Transport {
	return &Transport{next: next, peers: maps.Clone(peers), rules: make(map[raft.NodeID]Rule)}
}

func (t *Transport) Rules() map[raft.NodeID]Rule {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return maps.Clone(t.rules)
}

// Replace applies a complete set of outbound rules atomically on this node.
func (t *Transport) Replace(rules map[raft.NodeID]Rule) error {
	for peer, rule := range rules {
		if _, ok := t.peers[peer]; !ok {
			return fmt.Errorf("unknown remote peer %q", peer)
		}
		if err := rule.Validate(); err != nil {
			return fmt.Errorf("peer %q: %w", peer, err)
		}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.rules = make(map[raft.NodeID]Rule, len(rules))
	maps.Copy(t.rules, rules)
	return nil
}

func (t *Transport) RequestVote(ctx context.Context, peer raft.NodeID, req raft.RequestVoteRequest) (raft.RequestVoteResponse, error) {
	if err := t.apply(ctx, peer); err != nil {
		return raft.RequestVoteResponse{}, err
	}
	return t.next.RequestVote(ctx, peer, req)
}

func (t *Transport) AppendEntries(ctx context.Context, peer raft.NodeID, req raft.AppendEntriesRequest) (raft.AppendEntriesResponse, error) {
	if err := t.apply(ctx, peer); err != nil {
		return raft.AppendEntriesResponse{}, err
	}
	return t.next.AppendEntries(ctx, peer, req)
}

func (t *Transport) apply(ctx context.Context, peer raft.NodeID) error {
	t.mu.RLock()
	rule := t.rules[peer]
	t.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if rule.Blocked || (rule.DropProbability > 0 && rand.Float64() < rule.DropProbability) {
		return ErrDropped
	}
	if rule.DelayMS == 0 {
		return nil
	}
	timer := time.NewTimer(time.Duration(rule.DelayMS) * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}
