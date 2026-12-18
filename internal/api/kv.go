package api

import (
	"context"
	"errors"
	"net/http"
	"time"

	"raftkv/internal/kv"
	"raftkv/internal/raft"
)

type kvResponse struct {
	RequestID string       `json:"requestId"`
	Value     *string      `json:"value,omitempty"`
	Error     string       `json:"error,omitempty"`
	Message   string       `json:"message,omitempty"`
	LeaderID  *raft.NodeID `json:"leaderId,omitempty"`
}

func registerKV(mux *http.ServeMux, node *raft.Node, timeout time.Duration) {
	for _, operation := range []kv.Operation{kv.Put, kv.Get, kv.Delete} {
		mux.HandleFunc(string(operation)+" /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
			// ServeMux also routes HEAD to GET. Only GET submits a read command.
			if r.Method != string(operation) {
				w.Header().Set("Allow", "GET, PUT, DELETE")
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			serveKV(w, r, node, timeout, operation)
		})
	}
}

func serveKV(w http.ResponseWriter, r *http.Request, node *raft.Node, timeout time.Duration, operation kv.Operation) {
	const maxClientBody = 512 << 10
	command := kv.Command{Operation: operation, Key: r.PathValue("key"), RequestID: r.Header.Get("X-Request-ID")}
	response := kvResponse{RequestID: command.RequestID}
	w.Header().Set("Cache-Control", "no-store")
	if operation == kv.Put {
		body, valid := readJSON[struct {
			Value *string `json:"value"`
		}](w, r, maxClientBody)
		if !valid || body.Value == nil {
			response.Error, response.Message = "invalid_request", "PUT requires a JSON object with a string value"
			writeJSONStatus(w, http.StatusBadRequest, response)
			return
		}
		command.Value = *body.Value
	}

	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()
	result, err := node.Submit(ctx, command)
	var notLeader *raft.NotLeaderError
	switch {
	case errors.As(err, &notLeader):
		response.Error, response.LeaderID = "not_leader", &notLeader.LeaderID
		writeJSONStatus(w, http.StatusServiceUnavailable, response)
	case errors.Is(err, raft.ErrStorageUnavailable):
		response.Error = "storage_unavailable"
		writeJSONStatus(w, http.StatusServiceUnavailable, response)
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		response.Error, response.Message = "request_timeout", "operation may still commit"
		writeJSONStatus(w, http.StatusGatewayTimeout, response)
	case errors.Is(err, raft.ErrInvalidCommand):
		response.Error, response.Message = "invalid_request", err.Error()
		writeJSONStatus(w, http.StatusBadRequest, response)
	case err != nil:
		response.Error = "internal_error"
		writeJSONStatus(w, http.StatusInternalServerError, response)
	case result.Error == kv.RequestIDConflict:
		response.Error = result.Error
		writeJSONStatus(w, http.StatusConflict, response)
	case result.Error == kv.NotFound:
		response.Error = result.Error
		writeJSONStatus(w, http.StatusNotFound, response)
	default:
		if operation == kv.Get {
			response.Value = &result.Value
		}
		writeJSON(w, response)
	}
}
