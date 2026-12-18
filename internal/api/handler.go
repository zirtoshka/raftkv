// Package api serves the node's HTTP endpoints.
package api

import (
	"encoding/json"
	"io"
	"net/http"
	"time"

	"raftkv/internal/fault"
	"raftkv/internal/raft"
	"raftkv/internal/transport"
)

func NewHandler(node *raft.Node, clientTimeout time.Duration, faults *fault.Transport) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		if node.StorageError() != nil {
			http.Error(w, "Raft storage unavailable", http.StatusServiceUnavailable)
			return
		}
		writeJSON(w, struct {
			Status string `json:"status"`
		}{Status: "ok"})
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, node.Status())
	})
	mux.HandleFunc("POST "+transport.RequestVotePath, rpcHandler(node, node.HandleRequestVote))
	mux.HandleFunc("POST "+transport.AppendEntriesPath, rpcHandler(node, node.HandleAppendEntries))
	registerKV(mux, node, clientTimeout)
	mux.HandleFunc("GET /debug/log", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, node.DebugLog())
	})
	mux.HandleFunc("GET /debug/kv", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, node.DebugKV())
	})
	mux.HandleFunc("GET /debug/events", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, node.DebugEvents())
	})
	mux.HandleFunc("GET /debug/snapshot", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		snapshot := struct {
			raft.DiagnosticSnapshot
			DemoEnabled bool                       `json:"demoEnabled"`
			Faults      map[raft.NodeID]fault.Rule `json:"faults,omitempty"`
		}{DiagnosticSnapshot: node.Diagnostics(), DemoEnabled: faults != nil}
		if faults != nil {
			snapshot.Faults = faults.Rules()
		}
		writeJSON(w, snapshot)
	})
	if faults != nil {
		registerFaults(mux, faults)
	}
	return mux
}

func registerFaults(mux *http.ServeMux, faults *fault.Transport) {
	mux.HandleFunc("GET /demo/faults", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, faults.Rules())
	})
	mux.HandleFunc("PUT /demo/faults", func(w http.ResponseWriter, r *http.Request) {
		rules, valid := readJSON[map[raft.NodeID]fault.Rule](w, r, 16<<10)
		if !valid {
			http.Error(w, "invalid fault rules", http.StatusBadRequest)
			return
		}
		if err := faults.Replace(*rules); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		writeJSON(w, faults.Rules())
	})
	mux.HandleFunc("DELETE /demo/faults", func(w http.ResponseWriter, _ *http.Request) {
		_ = faults.Replace(nil)
		w.WriteHeader(http.StatusNoContent)
	})
}

func rpcHandler[Request, Response any](node *raft.Node, handle func(Request) Response) http.HandlerFunc {
	const maxRequestBytes = 1 << 20
	return func(w http.ResponseWriter, r *http.Request) {
		request, valid := readJSON[Request](w, r, maxRequestBytes)
		if !valid {
			http.Error(w, "invalid Raft RPC body", http.StatusBadRequest)
			return
		}
		response := handle(*request)
		if node.StorageError() != nil {
			http.Error(w, "Raft storage unavailable", http.StatusServiceUnavailable)
			return
		}
		writeJSON(w, response)
	}
}

func readJSON[T any](w http.ResponseWriter, r *http.Request, maxBytes int64) (*T, bool) {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBytes))
	decoder.DisallowUnknownFields()
	var request *T
	var extra json.RawMessage
	valid := decoder.Decode(&request) == nil && request != nil && decoder.Decode(&extra) == io.EOF
	return request, valid
}

func writeJSON(w http.ResponseWriter, value any) {
	writeJSONStatus(w, http.StatusOK, value)
}

func writeJSONStatus(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
