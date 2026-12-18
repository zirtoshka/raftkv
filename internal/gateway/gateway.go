// Package gateway discovers the Raft leader and forwards client requests.
package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"raftkv/internal/raft"
	"raftkv/web"
)

const requestIDHeader = "X-Request-ID"

type Gateway struct {
	peers          map[raft.NodeID]string
	members        []raft.NodeID
	probeTimeout   time.Duration
	attemptTimeout time.Duration
	requestTimeout time.Duration
	client         *http.Client
	demoEnabled    bool
}

func New(peers map[raft.NodeID]string, probeTimeout, attemptTimeout, requestTimeout time.Duration) *Gateway {
	members := make([]raft.NodeID, 0, len(peers))
	for id := range peers {
		members = append(members, id)
	}
	slices.Sort(members)
	return &Gateway{
		peers: maps.Clone(peers), members: members,
		probeTimeout: probeTimeout, attemptTimeout: attemptTimeout, requestTimeout: requestTimeout,
		client: &http.Client{
			Transport: &http.Transport{IdleConnTimeout: 30 * time.Second},
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

func (g *Gateway) CloseIdleConnections() { g.client.CloseIdleConnections() }

// EnableDemo registers fault controls. Call it before building the handler.
func (g *Gateway) EnableDemo() { g.demoEnabled = true }

func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	static := http.FileServer(http.FS(web.Static()))
	mux.Handle("GET /{$}", static)
	mux.Handle("GET /assets/", http.StripPrefix("/assets", static))
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, g.discover(r.Context()))
	})
	for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
		mux.HandleFunc(method+" /kv/{key}", g.serveKV)
	}
	mux.HandleFunc("GET /dashboard/snapshot", g.dashboard)
	if g.demoEnabled {
		mux.HandleFunc("PUT /dashboard/faults", g.dashboardFaults)
		for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
			mux.HandleFunc(method+" /dashboard/nodes/{node}/kv/{key}", g.directKV)
		}
		mux.HandleFunc("GET /dashboard/nodes/{node}/debug/kv", g.directLocalKV)
	}
	return mux
}

type peerStatus struct {
	NodeID  raft.NodeID  `json:"nodeId"`
	Status  *raft.Status `json:"status,omitempty"`
	Failure string       `json:"error,omitempty"`
}

type clusterStatus struct {
	LeaderID   raft.NodeID  `json:"leaderId"`
	LeaderTerm uint64       `json:"leaderTerm"`
	Nodes      []peerStatus `json:"nodes"`
}

func (g *Gateway) discover(ctx context.Context) clusterStatus {
	ctx, cancel := context.WithTimeout(ctx, g.probeTimeout)
	defer cancel()
	report := clusterStatus{Nodes: make([]peerStatus, len(g.members))}
	var probes sync.WaitGroup
	for i, peer := range g.members {
		probes.Add(1)
		go func(i int, peer raft.NodeID) {
			defer probes.Done()
			report.Nodes[i] = g.probe(ctx, peer)
		}(i, peer)
	}
	probes.Wait()

	report.LeaderID, report.LeaderTerm = selectLeader(report.Nodes)
	return report
}

func selectLeader(nodes []peerStatus) (leader raft.NodeID, term uint64) {
	for _, peer := range nodes {
		if peer.Status == nil || peer.Status.Role != raft.Leader {
			continue
		}
		if peer.Status.CurrentTerm > term {
			leader, term = peer.NodeID, peer.Status.CurrentTerm
		} else if peer.Status.CurrentTerm == term {
			// A tied term with two leaders is ambiguous.
			leader = ""
		}
	}
	return leader, term
}

func (g *Gateway) probe(ctx context.Context, peer raft.NodeID) peerStatus {
	status := peerStatus{NodeID: peer, Failure: "unreachable"}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(g.peers[peer], "/")+"/status", nil)
	if err != nil {
		return status
	}
	res, err := g.client.Do(req)
	if err != nil {
		return status
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return status
	}
	var local raft.Status
	if err := json.NewDecoder(io.LimitReader(res.Body, 16<<10)).Decode(&local); err != nil || local.NodeID != peer {
		status.Failure = "invalid_status"
		return status
	}
	return peerStatus{NodeID: peer, Status: &local}
}

type failure struct {
	RequestID string `json:"requestId"`
	Error     string `json:"error"`
	Message   string `json:"message"`
}

func (g *Gateway) serveKV(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	id := r.Header.Get(requestIDHeader)
	if r.Method == http.MethodHead {
		w.Header().Set("Allow", "GET, PUT, DELETE")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if strings.TrimSpace(id) == "" || len(id) > 128 || !utf8.ValidString(id) {
		writeJSON(w, http.StatusBadRequest, failure{id, "invalid_request", "X-Request-ID must be UTF-8 and 1 to 128 bytes"})
		return
	}
	w.Header().Set(requestIDHeader, id)
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 512<<10))
	if err != nil {
		var tooLarge *http.MaxBytesError
		status := http.StatusBadRequest
		if errors.As(err, &tooLarge) {
			status = http.StatusRequestEntityTooLarge
		}
		writeJSON(w, status, failure{id, "invalid_request", "cannot read request body"})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), g.requestTimeout)
	defer cancel()
	attempted := false
	var lastPeer raft.NodeID
	for ctx.Err() == nil {
		report := g.discover(ctx)
		if report.LeaderID != "" && ctx.Err() == nil {
			attempted = true
			lastPeer = report.LeaderID
			reply, retry := g.forward(ctx, report.LeaderID, r, body)
			if !retry && ctx.Err() == nil {
				w.Header().Set("Content-Type", reply.contentType)
				w.Header().Set("X-Raft-Node", string(report.LeaderID))
				w.WriteHeader(reply.status)
				_, _ = w.Write(reply.body)
				return
			}
		}
		timer := time.NewTimer(75 * time.Millisecond)
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()
	}
	if attempted {
		w.Header().Set("X-Raft-Attempted-Node", string(lastPeer))
		writeJSON(w, http.StatusGatewayTimeout, failure{id, "request_timeout", "operation may still commit; retry with the same X-Request-ID"})
		return
	}
	writeJSON(w, http.StatusServiceUnavailable, failure{id, "leader_unavailable", "no leader discovered before the deadline"})
}

type upstreamResponse struct {
	status      int
	contentType string
	body        []byte
}

func (g *Gateway) forward(ctx context.Context, peer raft.NodeID, incoming *http.Request, body []byte) (upstreamResponse, bool) {
	ctx, cancel := context.WithTimeout(ctx, g.attemptTimeout)
	defer cancel()
	url := strings.TrimSuffix(g.peers[peer], "/") + incoming.URL.RequestURI()
	req, err := http.NewRequestWithContext(ctx, incoming.Method, url, bytes.NewReader(body))
	if err != nil {
		return upstreamResponse{}, true
	}
	req.Header.Set(requestIDHeader, incoming.Header.Get(requestIDHeader))
	req.Header.Set("Content-Type", incoming.Header.Get("Content-Type"))
	res, err := g.client.Do(req)
	if err != nil {
		return upstreamResponse{}, true
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return upstreamResponse{}, true
	}
	const maxReply = 512 << 10
	result, err := io.ReadAll(io.LimitReader(res.Body, maxReply+1))
	if err != nil || len(result) > maxReply {
		return upstreamResponse{}, true
	}
	return upstreamResponse{res.StatusCode, res.Header.Get("Content-Type"), result}, false
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
