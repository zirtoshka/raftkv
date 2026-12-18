// Package transport implements Raft RPCs over HTTP and JSON.
package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"

	"raftkv/internal/raft"
)

const (
	RequestVotePath   = "/raft/request-vote"
	AppendEntriesPath = "/raft/append-entries"
)

type HTTP struct {
	peers  map[raft.NodeID]string
	client *http.Client
}

func NewHTTP(peers map[raft.NodeID]string) *HTTP {
	return &HTTP{
		peers: maps.Clone(peers),
		client: &http.Client{
			Transport: &http.Transport{},
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

func (h *HTTP) CloseIdleConnections() {
	h.client.CloseIdleConnections()
}

func (h *HTTP) RequestVote(ctx context.Context, peer raft.NodeID, request raft.RequestVoteRequest) (raft.RequestVoteResponse, error) {
	var response raft.RequestVoteResponse
	err := h.call(ctx, peer, RequestVotePath, request, &response)
	return response, err
}

func (h *HTTP) AppendEntries(ctx context.Context, peer raft.NodeID, request raft.AppendEntriesRequest) (raft.AppendEntriesResponse, error) {
	var response raft.AppendEntriesResponse
	err := h.call(ctx, peer, AppendEntriesPath, request, &response)
	return response, err
}

func (h *HTTP) call(ctx context.Context, peer raft.NodeID, path string, request, response any) error {
	baseURL, ok := h.peers[peer]
	if !ok {
		return fmt.Errorf("unknown Raft peer %q", peer)
	}
	body, err := json.Marshal(request)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimSuffix(baseURL, "/")+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := h.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("Raft peer %q: %s returned HTTP %d", peer, path, res.StatusCode)
	}
	decoder := json.NewDecoder(io.LimitReader(res.Body, 4096))
	if err := decoder.Decode(response); err != nil {
		return fmt.Errorf("decode Raft peer %q response: %w", peer, err)
	}
	return nil
}
