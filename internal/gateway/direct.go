package gateway

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"

	"raftkv/internal/raft"
)

// These demo-only routes target exactly one configured node. In contrast to
// serveKV, they do not discover a leader, follow redirects, or retry a reply.
func (g *Gateway) directKV(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if key == "." || key == ".." {
		writeJSON(w, http.StatusBadRequest, failure{r.Header.Get(requestIDHeader), "invalid_request", "invalid key"})
		return
	}
	g.direct(w, r, "/kv/"+url.PathEscape(key), false)
}

func (g *Gateway) directLocalKV(w http.ResponseWriter, r *http.Request) {
	g.direct(w, r, "/debug/kv", true)
}

func (g *Gateway) direct(w http.ResponseWriter, r *http.Request, path string, diagnostic bool) {
	w.Header().Set("Cache-Control", "no-store")
	id := r.Header.Get(requestIDHeader)
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	peer := raft.NodeID(r.PathValue("node"))
	base, exists := g.peers[peer]
	if !exists {
		writeJSON(w, http.StatusNotFound, failure{id, "unknown_node", "node is not in the configured cluster"})
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 512<<10))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, failure{id, "invalid_request", "cannot read request body"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), g.requestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, r.Method, strings.TrimSuffix(base, "/")+path, bytes.NewReader(body))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, failure{id, "invalid_request", "cannot construct node request"})
		return
	}
	if !diagnostic {
		req.Header.Set(requestIDHeader, id)
		req.Header.Set("Content-Type", r.Header.Get("Content-Type"))
	}
	res, err := g.client.Do(req)
	if err != nil {
		w.Header().Set("X-Raft-Attempted-Node", string(peer))
		if diagnostic {
			writeJSON(w, http.StatusBadGateway, failure{"", "node_unreachable", "no diagnostic response"})
		} else {
			writeJSON(w, http.StatusGatewayTimeout, failure{id, "request_timeout", "no response from selected node; outcome unknown"})
		}
		return
	}
	defer res.Body.Close()
	const maxReply = 8 << 20
	result, err := io.ReadAll(io.LimitReader(res.Body, maxReply+1))
	if err != nil || len(result) > maxReply {
		w.Header().Set("X-Raft-Attempted-Node", string(peer))
		if diagnostic {
			writeJSON(w, http.StatusBadGateway, failure{"", "invalid_response", "cannot read diagnostic response"})
		} else {
			writeJSON(w, http.StatusGatewayTimeout, failure{id, "request_timeout", "cannot read selected node response; outcome unknown"})
		}
		return
	}
	w.Header().Set("X-Raft-Node", string(peer))
	w.Header().Set("Content-Type", res.Header.Get("Content-Type"))
	w.WriteHeader(res.StatusCode)
	_, _ = w.Write(result)
}
