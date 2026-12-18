package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"raftkv/internal/fault"
	"raftkv/internal/raft"
)

type dashboardNode struct {
	peerStatus
	Log         []raft.LogSummary          `json:"log"`
	KV          map[string]string          `json:"kv"`
	Events      []raft.Event               `json:"events"`
	DemoEnabled bool                       `json:"demoEnabled"`
	Faults      map[raft.NodeID]fault.Rule `json:"faults,omitempty"`
}

func (g *Gateway) dashboard(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), g.probeTimeout)
	defer cancel()
	nodes := make([]dashboardNode, len(g.members))
	statuses := make([]peerStatus, len(g.members))
	var workers sync.WaitGroup
	for i, peer := range g.members {
		workers.Add(1)
		go func(i int, peer raft.NodeID) {
			defer workers.Done()
			nodes[i] = g.diagnostics(ctx, peer)
			statuses[i] = nodes[i].peerStatus
		}(i, peer)
	}
	workers.Wait()
	leader, term := selectLeader(statuses)
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, struct {
		ObservedAt  time.Time       `json:"observedAt"`
		LeaderID    raft.NodeID     `json:"leaderId"`
		LeaderTerm  uint64          `json:"leaderTerm"`
		Quorum      int             `json:"quorum"`
		DemoEnabled bool            `json:"demoEnabled"`
		Nodes       []dashboardNode `json:"nodes"`
	}{time.Now().UTC(), leader, term, len(nodes)/2 + 1, g.demoEnabled, nodes})
}

func (g *Gateway) diagnostics(ctx context.Context, peer raft.NodeID) dashboardNode {
	node := dashboardNode{peerStatus: peerStatus{NodeID: peer, Failure: "unreachable"}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		strings.TrimSuffix(g.peers[peer], "/")+"/debug/snapshot", nil)
	if err != nil {
		return node
	}
	res, err := g.client.Do(req)
	if err != nil {
		return node
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusOK {
		var remote dashboardNode
		decoder := json.NewDecoder(io.LimitReader(res.Body, 8<<20))
		if err := decoder.Decode(&remote); err == nil && remote.Status != nil && remote.Status.NodeID == peer {
			remote.NodeID = peer
			remote.Failure = ""
			return remote
		}
	}
	node.peerStatus = g.probe(ctx, peer)
	if node.Status != nil {
		node.Failure = "diagnostics_unavailable"
	}
	return node
}

type faultResult struct {
	Applied bool   `json:"applied"`
	Error   string `json:"error,omitempty"`
}

func (g *Gateway) dashboardFaults(w http.ResponseWriter, r *http.Request) {
	if origin := r.Header.Get("Origin"); origin != "" {
		originURL, err := url.Parse(origin)
		if err != nil || originURL.Host != r.Host {
			http.Error(w, "cross-origin fault requests are not allowed", http.StatusForbidden)
			return
		}
	}
	mediaType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if mediaType != "application/json" {
		http.Error(w, "application/json is required", http.StatusUnsupportedMediaType)
		return
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10))
	decoder.DisallowUnknownFields()
	var updates map[raft.NodeID]map[raft.NodeID]fault.Rule
	var extra json.RawMessage
	if err := decoder.Decode(&updates); err != nil || len(updates) == 0 || decoder.Decode(&extra) != io.EOF {
		http.Error(w, "expected a map of node IDs to outbound rules", http.StatusBadRequest)
		return
	}
	for node, rules := range updates {
		if _, ok := g.peers[node]; !ok || rules == nil {
			http.Error(w, fmt.Sprintf("invalid update for node %q", node), http.StatusBadRequest)
			return
		}
		for peer, rule := range rules {
			_, ok := g.peers[peer]
			if !ok || peer == node || rule.Validate() != nil {
				http.Error(w, fmt.Sprintf("invalid rule for %s → %s", node, peer), http.StatusBadRequest)
				return
			}
		}
	}

	ctx, cancel := context.WithTimeout(r.Context(), g.attemptTimeout)
	defer cancel()
	var workers sync.WaitGroup
	var mu sync.Mutex
	results := make(map[raft.NodeID]faultResult, len(updates))
	for node, rules := range updates {
		workers.Add(1)
		go func(node raft.NodeID, rules map[raft.NodeID]fault.Rule) {
			defer workers.Done()
			result := g.updateFaults(ctx, node, rules)
			mu.Lock()
			results[node] = result
			mu.Unlock()
		}(node, rules)
	}
	workers.Wait()
	status := http.StatusOK
	for _, result := range results {
		if !result.Applied {
			status = http.StatusBadGateway
			break
		}
	}
	writeJSON(w, status, results)
}

func (g *Gateway) updateFaults(ctx context.Context, node raft.NodeID, rules map[raft.NodeID]fault.Rule) faultResult {
	body, err := json.Marshal(rules)
	if err != nil {
		return faultResult{Error: err.Error()}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut,
		strings.TrimSuffix(g.peers[node], "/")+"/demo/faults", bytes.NewReader(body))
	if err != nil {
		return faultResult{Error: err.Error()}
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := g.client.Do(req)
	if err != nil {
		return faultResult{Error: "node unreachable"}
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 16<<10))
	if res.StatusCode != http.StatusOK {
		return faultResult{Error: fmt.Sprintf("node returned HTTP %d", res.StatusCode)}
	}
	return faultResult{Applied: true}
}
