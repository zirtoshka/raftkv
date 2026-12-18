package config

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"raftkv/internal/raft"
)

func TestExampleConfigs(t *testing.T) {
	for _, size := range []int{3, 5} {
		t.Run(fmt.Sprintf("%d members", size), func(t *testing.T) {
			cfg, err := Load(examplePath(size))
			if err != nil {
				t.Fatal(err)
			}
			if got := len(cfg.Members); got != size {
				t.Fatalf("member count = %d, want %d", got, size)
			}
			for _, member := range cfg.Members {
				node, err := raft.NewNode(member.ID, cfg.MemberIDs())
				if err != nil {
					t.Fatal(err)
				}
				if got, want := node.Status().Quorum, size/2+1; got != want {
					t.Errorf("quorum = %d, want %d", got, want)
				}
			}
			if got := time.Duration(cfg.Timing.HeartbeatInterval); got != 100*time.Millisecond {
				t.Errorf("heartbeat interval = %s, want 100ms", got)
			}
		})
	}
}

func TestDecodeRejectsInvalidConfig(t *testing.T) {
	valid, err := os.ReadFile(examplePath(3))
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name     string
		from     string
		to       string
		wantPart string
	}{
		{"unknown key", `"timing"`, `"timeouts"`, "unknown field"},
		{"missing cluster ID", `"raftkv-demo-3"`, `""`, "cluster_id"},
		{"numeric duration", `"100ms"`, `100`, "cannot unmarshal"},
		{"invalid duration", `"100ms"`, `"fast"`, "invalid duration"},
		{"heartbeat reaches minimum election timeout", `"100ms"`, `"350ms"`, "heartbeat_interval"},
		{"empty election timeout range", `"700ms"`, `"350ms"`, "election_timeout_max"},
		{"nonpositive RPC timeout", `"200ms"`, `"0s"`, "rpc_timeout"},
		{"nonpositive client timeout", `"2s"`, `"-1s"`, "client_timeout"},
		{"invalid listen port", `"127.0.0.1:8081"`, `"127.0.0.1:65536"`, "listen_address"},
		{"invalid RPC URL", `"http://127.0.0.1:8081"`, `"http://127.0.0.1:8081/raft"`, "rpc_url"},
		{"duplicate RPC URL", `"http://127.0.0.1:8082"`, `"http://127.0.0.1:8081/"`, "duplicate rpc_url"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			input := bytes.Replace(valid, []byte(tt.from), []byte(tt.to), 1)
			_, err := decode(bytes.NewReader(input))
			if err == nil || !strings.Contains(err.Error(), tt.wantPart) {
				t.Errorf("decode error = %v, want an error containing %q", err, tt.wantPart)
			}
		})
	}
}

func TestDecodeRejectsTrailingJSON(t *testing.T) {
	valid, err := os.ReadFile(examplePath(3))
	if err != nil {
		t.Fatal(err)
	}
	_, err = decode(bytes.NewReader(append(valid, []byte(`{}`)...)))
	if err == nil || !strings.Contains(err.Error(), "exactly one JSON object") {
		t.Errorf("decode error = %v, want an error for trailing JSON", err)
	}
}

func examplePath(size int) string {
	return filepath.Join("..", "..", "configs", fmt.Sprintf("cluster-%d.json", size))
}
