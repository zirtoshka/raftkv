package gateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"raftkv/internal/raft"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return fn(req) }

func jsonResponse(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func testGateway(timeout time.Duration, upstream roundTripFunc) *Gateway {
	g := New(map[raft.NodeID]string{"a": "http://a", "b": "http://b", "c": "http://c"},
		20*time.Millisecond, 30*time.Millisecond, timeout)
	g.client.Transport = upstream
	return g
}

func statusResponse(host string, term int, role string) *http.Response {
	return jsonResponse(http.StatusOK, fmt.Sprintf(`{"nodeId":%q,"role":%q,"currentTerm":%d}`, host, role, term))
}

func TestGatewayRetriesWithSameMethodKeyBodyAndRequestIDAfterLeaderChange(t *testing.T) {
	var attempts atomic.Int32
	g := testGateway(time.Second, func(req *http.Request) (*http.Response, error) {
		id := req.URL.Host
		if req.URL.Path == "/status" {
			switch id {
			case "a":
				return statusResponse(id, 1, "leader"), nil
			case "b":
				if attempts.Load() == 0 {
					return statusResponse(id, 1, "follower"), nil
				}
				return statusResponse(id, 2, "leader"), nil
			default:
				// A disconnected candidate may have a larger term than a working leader.
				return statusResponse(id, 9, "candidate"), nil
			}
		}
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		if req.Method != http.MethodPut || req.URL.EscapedPath() != "/kv/a%2Fb" ||
			string(body) != `{"value":"original"}` || req.Header.Get(requestIDHeader) != "once" {
			t.Errorf("retry changed client operation: %s %s %s %v", req.Method, req.URL, body, req.Header)
		}
		switch attempts.Add(1) {
		case 1:
			if id != "a" {
				t.Errorf("first attempt went to %s, want a", id)
			}
			return jsonResponse(http.StatusServiceUnavailable, `{"error":"not_leader","leaderId":"b"}`), nil
		case 2:
			if id != "b" {
				t.Errorf("retry went to %s, want b", id)
			}
			return jsonResponse(http.StatusOK, `{"requestId":"once"}`), nil
		default:
			return nil, errors.New("unexpected retry")
		}
	})
	request := httptest.NewRequest(http.MethodPut, "/kv/a%2Fb", strings.NewReader(`{"value":"original"}`))
	request.Header.Set(requestIDHeader, "once")
	response := httptest.NewRecorder()
	g.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK || response.Body.String() != `{"requestId":"once"}` ||
		response.Header().Get("X-Raft-Node") != "b" || attempts.Load() != 2 {
		t.Fatalf("gateway response = %d %s, attempts = %d", response.Code, response.Body, attempts.Load())
	}
}

func TestDashboardKeepsObservedLeadersAndExposesFaultsOnlyInDemo(t *testing.T) {
	g := testGateway(time.Second, func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/demo/faults" {
			if req.URL.Host == "c" {
				return jsonResponse(http.StatusNotFound, `{}`), nil
			}
			return jsonResponse(http.StatusOK, `{}`), nil
		}
		if req.URL.Host == "c" {
			return nil, errors.New("unreachable")
		}
		term := 2
		if req.URL.Host == "a" {
			term = 1
		}
		return jsonResponse(http.StatusOK, fmt.Sprintf(`{"status":{"nodeId":%q,"role":"leader","currentTerm":%d},"log":[],"kv":{},"events":[]}`, req.URL.Host, term)), nil
	})
	handler := g.Handler()
	home := httptest.NewRecorder()
	handler.ServeHTTP(home, httptest.NewRequest(http.MethodGet, "/", nil))
	if home.Code != http.StatusOK || !strings.Contains(home.Body.String(), "RaftKV") {
		t.Fatalf("dashboard not served: %d", home.Code)
	}
	snapshot := httptest.NewRecorder()
	handler.ServeHTTP(snapshot, httptest.NewRequest(http.MethodGet, "/dashboard/snapshot", nil))
	for _, field := range []string{`"leaderId":"b"`, `"nodeId":"a","role":"leader","currentTerm":1`,
		`"error":"unreachable"`, `"demoEnabled":false`} {
		if !strings.Contains(snapshot.Body.String(), field) {
			t.Errorf("missing %s in %s", field, snapshot.Body)
		}
	}
	faultRequest := func() *http.Request {
		req := httptest.NewRequest(http.MethodPut, "/dashboard/faults", strings.NewReader(`{"a":{"c":{"blocked":true}},"c":{"a":{"blocked":true}}}`))
		req.Header.Set("Content-Type", "application/json")
		return req
	}
	disabled := httptest.NewRecorder()
	handler.ServeHTTP(disabled, faultRequest())
	if disabled.Code != http.StatusNotFound {
		t.Fatalf("fault controls outside demo mode returned %d", disabled.Code)
	}
	g.EnableDemo()
	enabled := httptest.NewRecorder()
	g.Handler().ServeHTTP(enabled, faultRequest())
	if enabled.Code != http.StatusBadGateway || !strings.Contains(enabled.Body.String(), `"a":{"applied":true}`) ||
		!strings.Contains(enabled.Body.String(), `"c":{"applied":false`) {
		t.Fatalf("partial fault update not reported: %d %s", enabled.Code, enabled.Body)
	}
}

func TestGatewayReportsUnavailablePeersAndBoundsClientWait(t *testing.T) {
	g := testGateway(125*time.Millisecond, func(req *http.Request) (*http.Response, error) {
		if req.URL.Path != "/status" {
			<-req.Context().Done()
			return nil, req.Context().Err()
		}
		if req.URL.Host == "a" {
			return statusResponse("a", 1, "leader"), nil
		}
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	report := g.discover(context.Background())
	if len(report.Nodes) != 3 || report.LeaderID != "a" || report.Nodes[1].Failure != "unreachable" {
		t.Fatalf("unexpected status report: %+v", report)
	}
	req := httptest.NewRequest(http.MethodGet, "/kv/key", nil)
	req.Header.Set(requestIDHeader, "read")
	recorder := httptest.NewRecorder()
	start := time.Now()
	g.Handler().ServeHTTP(recorder, req)
	if recorder.Code != http.StatusGatewayTimeout || !strings.Contains(recorder.Body.String(), "request_timeout") ||
		recorder.Header().Get(requestIDHeader) != "read" || time.Since(start) > time.Second {
		t.Fatalf("unexpected timeout: %d %s after %s", recorder.Code, recorder.Body, time.Since(start))
	}
}

func TestGatewayReturnsClientConflictWithoutRetry(t *testing.T) {
	var attempts atomic.Int32
	g := testGateway(time.Second, func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/status" {
			if req.URL.Host == "a" {
				return statusResponse("a", 2, "leader"), nil
			}
			return statusResponse(req.URL.Host, 2, "follower"), nil
		}
		attempts.Add(1)
		return jsonResponse(http.StatusConflict, `{"requestId":"used","error":"request_id_conflict"}`), nil
	})
	req := httptest.NewRequest(http.MethodDelete, "/kv/key", nil)
	req.Header.Set(requestIDHeader, "used")
	res := httptest.NewRecorder()
	g.Handler().ServeHTTP(res, req)
	if res.Code != http.StatusConflict || attempts.Load() != 1 {
		t.Fatalf("want conflict without retry, got %d after %d attempts", res.Code, attempts.Load())
	}
}
