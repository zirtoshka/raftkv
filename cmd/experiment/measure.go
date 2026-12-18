package main

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"raftkv/internal/raft"
)

type observation struct {
	MS         float64    `json:"ms"`
	LeaderID   string     `json:"leaderId"`
	LeaderTerm uint64     `json:"leaderTerm"`
	Nodes      []observed `json:"nodes"`
	Error      string     `json:"error,omitempty"`
}

type observed struct {
	NodeID string       `json:"nodeId"`
	Status *raft.Status `json:"status,omitempty"`
	Error  string       `json:"error,omitempty"`
}

type operation struct {
	Phase   string  `json:"phase"`
	ID      string  `json:"id"`
	Method  string  `json:"method"`
	Target  string  `json:"target"`
	Key     string  `json:"key"`
	Value   string  `json:"expectedValue"`
	Start   float64 `json:"startMs"`
	End     float64 `json:"endMs"`
	Code    int     `json:"httpCode"`
	Outcome string  `json:"outcome"`
	Body    string  `json:"body,omitempty"`
}

type phase struct {
	Name      string      `json:"name"`
	Start     float64     `json:"actionStartMs"`
	Done      float64     `json:"actionEndMs"`
	End       float64     `json:"windowEndMs"`
	Before    observation `json:"before"`
	Targets   []string    `json:"targets,omitempty"`
	TargetIdx uint64      `json:"catchUpTarget,omitempty"`
	CaughtUp  *float64    `json:"catchUpObservedMs,omitempty"`
}

type nodeSnapshot struct {
	ID     string            `json:"nodeId"`
	Status *raft.Status      `json:"status"`
	Log    []raft.LogEntry   `json:"log"`
	KV     map[string]string `json:"kv"`
	Error  string            `json:"error,omitempty"`
}

type checkpoint struct {
	Name  string         `json:"name"`
	MS    float64        `json:"ms"`
	Nodes []nodeSnapshot `json:"nodes"`
}

type audit struct {
	Acknowledged int      `json:"acknowledgedPuts"`
	Lost         *int     `json:"lostAcknowledgedPuts"`
	Missing      []string `json:"missingAcknowledgedIds,omitempty"`
	ConvergedMS  *float64 `json:"convergedMs,omitempty"`
	Violations   []string `json:"sampledSafetyViolations,omitempty"`
}

type result struct {
	Plan        plan            `json:"plan"`
	RunID       string          `json:"runId"`
	StartUTC    time.Time       `json:"startUtc"`
	Config      json.RawMessage `json:"config"`
	Phases      []phase         `json:"phases"`
	Samples     []observation   `json:"samples"`
	Operations  []operation     `json:"operations"`
	Checkpoints []checkpoint    `json:"checkpoints"`
	Conflict    bool            `json:"observedConflictingSuffix"`
	Audit       audit           `json:"audit"`
	Error       string          `json:"error,omitempty"`
}

type trial struct {
	c      *cluster
	result result
	start  time.Time
	mu     sync.Mutex
	seq    atomic.Uint64
}

const sampleInterval = 75 * time.Millisecond
const probeInterval = 150 * time.Millisecond

func (t *trial) ms() float64 { return float64(time.Since(t.start).Microseconds()) / 1000 }

func (t *trial) observe(ctx context.Context) observation {
	var s observation
	if err := t.c.read(ctx, t.c.gateway, "/status", &s); err != nil {
		s.Error = err.Error()
	}
	s.MS = t.ms()
	return s
}

func (t *trial) monitor(ctx context.Context) func() {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(sampleInterval)
		defer ticker.Stop()
		for ctx.Err() == nil {
			s := t.observe(ctx)
			if ctx.Err() == nil {
				t.result.Samples = append(t.result.Samples, s)
			}
			select {
			case <-ctx.Done():
			case <-ticker.C:
			}
		}
	}()
	return func() { cancel(); <-done }
}

func (t *trial) kv(ctx context.Context, phase, target, method, key, value string) operation {
	id := fmt.Sprintf("%s-%05d", t.result.RunID, t.seq.Add(1))
	op := operation{Phase: phase, ID: id, Target: target, Method: method, Key: key, Value: value, Start: t.ms()}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	base := t.c.gateway
	if target != "gateway" {
		base = t.c.urls[target]
	}
	var body any
	if method == http.MethodPut {
		body = map[string]string{"value": value}
	}
	code, data, err := t.c.request(ctx, method, base, "/kv/"+key, id, body)
	op.End, op.Code = t.ms(), code
	op.Body = string(data)
	var response struct {
		RequestID string `json:"requestId"`
		Value     string `json:"value"`
	}
	switch {
	case code == http.StatusGatewayTimeout || ctx.Err() == context.DeadlineExceeded:
		op.Outcome = "timeout_unknown"
	case err != nil:
		op.Outcome, op.Body = "transport_unknown", err.Error()
	case code != http.StatusOK:
		op.Outcome = "error"
	case json.Unmarshal(data, &response) != nil || response.RequestID != id ||
		(method == http.MethodGet && response.Value != value):
		op.Outcome = "invalid_success"
	default:
		op.Outcome = "ok"
	}
	t.mu.Lock()
	t.result.Operations = append(t.result.Operations, op)
	t.mu.Unlock()
	return op
}

func (t *trial) traffic(ctx context.Context, phase string) func() {
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		var workers sync.WaitGroup
		defer workers.Wait()
		ticker := time.NewTicker(probeInterval)
		defer ticker.Stop()
		for i := 0; ; i++ {
			workers.Add(1)
			go func(i int) {
				defer workers.Done()
				if i%2 == 0 {
					t.kv(ctx, phase, "gateway", http.MethodGet, "baseline", "preserved")
				} else {
					key := fmt.Sprintf("%s-key-%d", phase, i)
					t.kv(ctx, phase, "gateway", http.MethodPut, key, key)
				}
			}(i)
			select {
			case <-stop:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return func() { close(stop); <-done }
}

func (t *trial) snapshot(ctx context.Context, name string) checkpoint {
	point := checkpoint{Name: name, Nodes: make([]nodeSnapshot, len(t.c.nodes))}
	var workers sync.WaitGroup
	for i, id := range t.c.nodes {
		workers.Add(1)
		go func(i int, id string) {
			defer workers.Done()
			node := nodeSnapshot{ID: id}
			var status raft.Status
			base := t.c.urls[id]
			err := t.c.read(ctx, base, "/status", &status)
			if err == nil {
				node.Status = &status
				err = t.c.read(ctx, base, "/debug/log", &node.Log)
			}
			if err == nil {
				err = t.c.read(ctx, base, "/debug/kv", &node.KV)
			}
			if err != nil {
				node.Error = err.Error()
			}
			point.Nodes[i] = node
		}(i, id)
	}
	workers.Wait()
	point.MS = t.ms()
	return point
}

func identical(point checkpoint) bool {
	if len(point.Nodes) == 0 {
		return false
	}
	for _, node := range point.Nodes {
		if node.Error != "" || node.Status == nil || node.Status.LastApplied != uint64(len(node.Log)) ||
			!slices.Equal(node.Log, point.Nodes[0].Log) || !maps.Equal(node.KV, point.Nodes[0].KV) {
			return false
		}
	}
	return true
}

func conflict(point checkpoint) bool {
	entries := make(map[uint64]raft.LogEntry)
	for _, node := range point.Nodes {
		for _, entry := range node.Log {
			if previous, found := entries[entry.Index]; found && previous != entry {
				return true
			}
			entries[entry.Index] = entry
		}
	}
	return false
}

func (t *trial) verify(point checkpoint) {
	var lost int
	converged := identical(point)
	for _, op := range t.result.Operations {
		if op.Outcome == "invalid_success" {
			t.result.Audit.Violations = append(t.result.Audit.Violations, "wrong value or requestId in success "+op.ID)
		}
		if op.Method != http.MethodPut || op.Outcome != "ok" {
			continue
		}
		t.result.Audit.Acknowledged++
		if !converged {
			continue
		}
		node := point.Nodes[0]
		if node.KV[op.Key] != op.Value || !slices.ContainsFunc(node.Log, func(entry raft.LogEntry) bool {
			return entry.Command.RequestID == op.ID && entry.Command.Key == op.Key && entry.Command.Value == op.Value
		}) {
			lost++
			t.result.Audit.Missing = append(t.result.Audit.Missing, op.ID)
		}
	}
	if converged {
		t.result.Audit.Lost = &lost
		t.result.Audit.ConvergedMS = &point.MS
	}
	leaders := make(map[uint64]string)
	for _, sample := range t.result.Samples {
		for _, peer := range sample.Nodes {
			if peer.Status == nil || peer.Status.Role != raft.Leader {
				continue
			}
			term := peer.Status.CurrentTerm
			if previous := leaders[term]; previous != "" && previous != peer.NodeID {
				v := fmt.Sprintf("Election Safety term %d: %s vs %s", term, previous, peer.NodeID)
				if !slices.Contains(t.result.Audit.Violations, v) {
					t.result.Audit.Violations = append(t.result.Audit.Violations, v)
				}
			} else {
				leaders[term] = peer.NodeID
			}
		}
	}
	applied := make(map[uint64]raft.LogEntry)
	for _, snap := range t.result.Checkpoints {
		for _, node := range snap.Nodes {
			if node.Error != "" || node.Status == nil {
				continue
			}
			for _, entry := range node.Log {
				if entry.Index > node.Status.LastApplied {
					break
				}
				if previous, found := applied[entry.Index]; found && previous != entry {
					v := fmt.Sprintf("State Machine Safety index %d", entry.Index)
					if !slices.Contains(t.result.Audit.Violations, v) {
						t.result.Audit.Violations = append(t.result.Audit.Violations, v)
					}
				}
				applied[entry.Index] = entry
			}
		}
	}
	sort.Slice(t.result.Operations, func(i, j int) bool { return t.result.Operations[i].Start < t.result.Operations[j].Start })
}
