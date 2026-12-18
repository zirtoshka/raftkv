package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"raftkv/internal/fault"
	"raftkv/internal/raft"
	"raftkv/internal/transport"
)

func TestNodeEndpoints(t *testing.T) {
	node, err := raft.NewNode("node-1", []raft.NodeID{"node-1", "node-2", "node-3"})
	if err != nil {
		t.Fatal(err)
	}
	handler := NewHandler(node, time.Second, nil)

	t.Run("health", func(t *testing.T) {
		response := getJSON(t, handler, "/health")
		var got map[string]string
		if err := json.Unmarshal(response, &got); err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 || got["status"] != "ok" {
			t.Errorf("health = %v, want status ok", got)
		}
	})

	t.Run("status", func(t *testing.T) {
		response := getJSON(t, handler, "/status")
		var got raft.Status
		if err := json.Unmarshal(response, &got); err != nil {
			t.Fatal(err)
		}
		if want := node.Status(); got != want {
			t.Errorf("status = %+v, want %+v", got, want)
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(response, &fields); err != nil {
			t.Fatal(err)
		}
		for _, field := range []string{
			"nodeId", "role", "currentTerm", "leaderId", "votedFor", "lastLogIndex",
			"commitIndex", "lastApplied", "electionCount",
		} {
			if _, found := fields[field]; !found {
				t.Errorf("status field %q is missing", field)
			}
		}
	})

	t.Run("method and path", func(t *testing.T) {
		tests := []struct {
			method string
			path   string
			code   int
		}{
			{http.MethodPost, "/health", http.StatusMethodNotAllowed},
			{http.MethodPost, "/status", http.StatusMethodNotAllowed},
			{http.MethodGet, "/unknown", http.StatusNotFound},
		}
		for _, tt := range tests {
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequest(tt.method, tt.path, nil))
			if recorder.Code != tt.code {
				t.Errorf("%s %s returned %d, want %d", tt.method, tt.path, recorder.Code, tt.code)
			}
		}
	})
}

func TestRaftRPCHandlers(t *testing.T) {
	node, err := raft.NewNode("a", []raft.NodeID{"a", "b", "c"})
	if err != nil {
		t.Fatal(err)
	}
	handler := NewHandler(node, time.Second, nil)
	tests := []struct {
		path, body string
		code       int
		wantJSON   string
	}{
		{transport.RequestVotePath, `{"term":1,"candidate_id":"b"}`, 200, `{"term":1,"vote_granted":true}`},
		{transport.RequestVotePath, `{"term":1,"candidate_id":"c"}`, 200, `{"term":1,"vote_granted":false}`},
		{transport.AppendEntriesPath, `{"term":1,"leader_id":"b","entries":[]}`, 200, `{"term":1,"success":true}`},
		{transport.AppendEntriesPath, `{"term":2,"leader_id":"c","entries":[{"index":1,"term":2,"command":{"operation":"NOOP"}}],"leader_commit":1}`, 200, `{"term":2,"success":true}`},
		{transport.AppendEntriesPath, `{"term":3,"leader_id":"b"} {}`, 400, ""},
		{transport.RequestVotePath, `null`, 400, ""},
		{transport.RequestVotePath, `{}`, 200, `{"term":2,"vote_granted":false}`},
	}
	for _, tt := range tests {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, tt.path, strings.NewReader(tt.body)))
		if recorder.Code != tt.code {
			t.Errorf("%s %s returned %d, want %d", tt.path, tt.body, recorder.Code, tt.code)
		}
		if tt.wantJSON != "" && strings.TrimSpace(recorder.Body.String()) != tt.wantJSON {
			t.Errorf("%s %s returned %s, want %s", tt.path, tt.body, recorder.Body.String(), tt.wantJSON)
		}
	}
}

func TestKVErrorsAndLocalDiagnostics(t *testing.T) {
	node, err := raft.NewNode("a", []raft.NodeID{"a", "b", "c"})
	if err != nil {
		t.Fatal(err)
	}
	handler := NewHandler(node, time.Second, nil)
	rpc := httptest.NewRecorder()
	handler.ServeHTTP(rpc, httptest.NewRequest(http.MethodPost, transport.AppendEntriesPath, strings.NewReader(
		`{"term":1,"leader_id":"b","leader_commit":1,"entries":[{"index":1,"term":1,"command":{"operation":"PUT","key":"k","value":"v","requestId":"initial"}}]}`,
	)))
	if rpc.Code != http.StatusOK || strings.TrimSpace(rpc.Body.String()) != `{"term":1,"success":true}` {
		t.Fatalf("replication RPC failed: %d %s", rpc.Code, rpc.Body)
	}

	for _, tt := range []struct {
		method, id, body string
		status           int
		errorCode        string
	}{
		{http.MethodGet, "read", "", 503, "not_leader"},
		{http.MethodGet, "", "", 400, "invalid_request"},
		{http.MethodPut, "put", `{"value":""}`, 503, "not_leader"},
		{http.MethodPut, "put", `{"value":null}`, 400, "invalid_request"},
		{http.MethodPut, "put", `{} {}`, 400, "invalid_request"},
		{http.MethodHead, "skip", "", 405, ""},
	} {
		request := httptest.NewRequest(tt.method, "/kv/k", strings.NewReader(tt.body))
		request.Header.Set("X-Request-ID", tt.id)
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		if recorder.Code != tt.status {
			t.Errorf("%s %s: got status %d, want %d", tt.method, tt.body, recorder.Code, tt.status)
		}
		if tt.errorCode != "" {
			var body kvResponse
			if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if body.Error != tt.errorCode || body.RequestID != tt.id {
				t.Errorf("unexpected error: %+v", body)
			}
			if tt.errorCode == "not_leader" && (body.LeaderID == nil || *body.LeaderID != "b") {
				t.Errorf("missing known leader: %+v", body)
			}
		}
	}
	var values map[string]string
	if err := json.Unmarshal(getJSON(t, handler, "/debug/kv"), &values); err != nil || values["k"] != "v" {
		t.Fatalf("unexpected local state: %v, %v", values, err)
	}
	var log []raft.LogEntry
	if err := json.Unmarshal(getJSON(t, handler, "/debug/log"), &log); err != nil ||
		len(log) != 1 || log[0].Command.RequestID != "initial" {
		t.Fatalf("unexpected debug log: %v, %v", log, err)
	}
	var events []raft.Event
	if err := json.Unmarshal(getJSON(t, handler, "/debug/events"), &events); err != nil ||
		len(events) != 3 || events[0].Name != "term_changed" ||
		events[1].Name != "log_replicated" || events[2].Name != "commit_advanced" {
		t.Fatalf("unexpected events: %v, %v", events, err)
	}
	var snapshot raft.DiagnosticSnapshot
	if err := json.Unmarshal(getJSON(t, handler, "/debug/snapshot"), &snapshot); err != nil ||
		snapshot.Status.LastApplied != 1 || snapshot.KV["k"] != "v" || len(snapshot.Log) != 1 ||
		snapshot.Log[0].Operation != "PUT" || len(snapshot.Events) != len(events) {
		t.Fatalf("unexpected snapshot: %+v, %v", snapshot, err)
	}
}

func getJSON(t *testing.T, handler http.Handler, path string) []byte {
	t.Helper()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("GET %s returned %d, want 200", path, recorder.Code)
	}
	if got := recorder.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("GET %s content type = %q, want application/json", path, got)
	}
	return recorder.Body.Bytes()
}

func TestFaultEndpointsRequireDemoMode(t *testing.T) {
	node, err := raft.NewNode("a", []raft.NodeID{"a", "b", "c"})
	if err != nil {
		t.Fatal(err)
	}
	normal := NewHandler(node, time.Second, nil)
	for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
		response := httptest.NewRecorder()
		normal.ServeHTTP(response, httptest.NewRequest(method, "/demo/faults", nil))
		if response.Code != http.StatusNotFound {
			t.Errorf("%s fault endpoint in normal mode returned %d", method, response.Code)
		}
	}
	rules := fault.NewTransport(nil, map[raft.NodeID]string{"b": "unused"})
	demo := NewHandler(node, time.Second, rules)
	response := httptest.NewRecorder()
	demo.ServeHTTP(response, httptest.NewRequest(http.MethodPut, "/demo/faults", strings.NewReader(`{"b":{"blocked":true}}`)))
	if response.Code != http.StatusOK || !rules.Rules()["b"].Blocked {
		t.Fatalf("could not update rule: %d %s", response.Code, response.Body)
	}
	getJSON(t, demo, "/status")
	getJSON(t, demo, "/debug/log")
	response = httptest.NewRecorder()
	demo.ServeHTTP(response, httptest.NewRequest(http.MethodDelete, "/demo/faults", nil))
	if response.Code != http.StatusNoContent || len(rules.Rules()) != 0 {
		t.Fatalf("could not clear rules: %d %s", response.Code, response.Body)
	}
}
