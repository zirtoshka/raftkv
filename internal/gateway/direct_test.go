package gateway

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestDirectNodeDoesNotDiscoverOrRetry(t *testing.T) {
	for _, method := range []string{"GET", "PUT", "DELETE"} {
		t.Run(method, func(t *testing.T) {
			calls := 0
			g := testGateway(time.Second, func(req *http.Request) (*http.Response, error) {
				calls++
				body, _ := io.ReadAll(req.Body)
				if req.URL.Host != "b" || req.URL.EscapedPath() != "/kv/a%2Fb" || req.Method != method ||
					req.Header.Get(requestIDHeader) != "demo-id" || string(body) != `{"value":"sample"}` {
					t.Fatalf("unexpected request %s %s %s", req.Method, req.URL, body)
				}
				return jsonResponse(503, `{"requestId":"demo-id","error":"not_leader","leaderId":"a"}`), nil
			})
			g.EnableDemo()
			req := httptest.NewRequest(method, "/dashboard/nodes/b/kv/a%2Fb", strings.NewReader(`{"value":"sample"}`))
			req.Header.Set(requestIDHeader, "demo-id")
			w := httptest.NewRecorder()
			g.Handler().ServeHTTP(w, req)
			if calls != 1 || w.Code != 503 || w.Header().Get("X-Raft-Node") != "b" || !strings.Contains(w.Body.String(), "not_leader") {
				t.Fatalf("calls=%d response=%d %s", calls, w.Code, w.Body)
			}
		})
	}
}

func TestDirectLocalOnlyInDemoAndKnownMember(t *testing.T) {
	calls := 0
	g := testGateway(time.Second, func(req *http.Request) (*http.Response, error) {
		calls++
		if req.URL.Host != "b" || req.URL.Path != "/debug/kv" || req.Header.Get(requestIDHeader) != "" {
			t.Fatalf("unexpected diagnostic request: %s", req.URL)
		}
		return jsonResponse(200, `{"student":"Irina"}`), nil
	})
	check := func(path string, want int) {
		w := httptest.NewRecorder()
		g.Handler().ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != want {
			t.Fatalf("%s: %d != %d", path, w.Code, want)
		}
	}
	check("/dashboard/nodes/b/debug/kv", 404)
	g.EnableDemo()
	check("/dashboard/nodes/unknown/debug/kv", 404)
	check("/dashboard/nodes/b/debug/kv", 200)
	if calls != 1 {
		t.Fatalf("calls=%d", calls)
	}
}
