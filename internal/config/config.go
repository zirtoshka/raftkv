// Package config loads the static cluster configuration shared by all nodes.
package config

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"raftkv/internal/raft"
)

type Config struct {
	ClusterID string   `json:"cluster_id"`
	Members   []Member `json:"members"`
	Timing    Timing   `json:"timing"`
}

type Member struct {
	ID            raft.NodeID `json:"id"`
	ListenAddress string      `json:"listen_address"`
	RPCURL        string      `json:"rpc_url"`
}

type Timing struct {
	HeartbeatInterval  Duration `json:"heartbeat_interval"`
	ElectionTimeoutMin Duration `json:"election_timeout_min"`
	ElectionTimeoutMax Duration `json:"election_timeout_max"`
	RPCTimeout         Duration `json:"rpc_timeout"`
	ClientTimeout      Duration `json:"client_timeout"`
}

// Duration decodes Go duration strings such as "100ms" and "2s".
type Duration time.Duration

func (d *Duration) UnmarshalJSON(data []byte) error {
	var value string
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	duration, err := time.ParseDuration(value)
	if err != nil {
		return err
	}
	*d = Duration(duration)
	return nil
}

func Load(path string) (Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return Config{}, err
	}
	defer file.Close()

	cfg, err := decode(file)
	if err != nil {
		return Config{}, fmt.Errorf("config %q: %w", path, err)
	}
	return cfg, nil
}

func decode(reader io.Reader) (Config, error) {
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	var cfg Config
	if err := decoder.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("decode JSON: %w", err)
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		return Config{}, fmt.Errorf("expected exactly one JSON object")
	}
	if cfg.ClusterID == "" || strings.TrimSpace(cfg.ClusterID) != cfg.ClusterID {
		return Config{}, fmt.Errorf("cluster_id must be nonempty without surrounding whitespace")
	}
	if err := cfg.Timing.validate(); err != nil {
		return Config{}, err
	}
	if err := validateAddresses(cfg.Members); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) Member(id raft.NodeID) (Member, bool) {
	for _, member := range c.Members {
		if member.ID == id {
			return member, true
		}
	}
	return Member{}, false
}

func (c Config) MemberIDs() []raft.NodeID {
	ids := make([]raft.NodeID, len(c.Members))
	for index, member := range c.Members {
		ids[index] = member.ID
	}
	return ids
}

func (t Timing) validate() error {
	if err := t.RaftTiming().Validate(); err != nil {
		return err
	}
	if t.ClientTimeout <= 0 {
		return fmt.Errorf("client_timeout must be positive")
	}
	return nil
}

func (t Timing) RaftTiming() raft.Timing {
	return raft.Timing{
		HeartbeatInterval:  time.Duration(t.HeartbeatInterval),
		ElectionTimeoutMin: time.Duration(t.ElectionTimeoutMin),
		ElectionTimeoutMax: time.Duration(t.ElectionTimeoutMax),
		RPCTimeout:         time.Duration(t.RPCTimeout),
	}
}

func validateAddresses(members []Member) error {
	seen := make(map[string]struct{}, len(members))
	for _, member := range members {
		_, port, err := net.SplitHostPort(member.ListenAddress)
		if err != nil || parsePort(port) == 0 {
			return fmt.Errorf("member %q: invalid listen_address %q", member.ID, member.ListenAddress)
		}

		address, err := url.Parse(member.RPCURL)
		if err != nil || address.Scheme != "http" || address.Hostname() == "" || address.User != nil ||
			(address.Path != "" && address.Path != "/") ||
			address.ForceQuery || address.RawQuery != "" || strings.Contains(member.RPCURL, "#") {
			return fmt.Errorf("member %q: rpc_url must be an HTTP origin with an explicit port", member.ID)
		}
		portNumber := parsePort(address.Port())
		if portNumber == 0 {
			return fmt.Errorf("member %q: rpc_url must be an HTTP origin with an explicit port", member.ID)
		}
		if ip := net.ParseIP(address.Hostname()); ip != nil && ip.IsUnspecified() {
			return fmt.Errorf("member %q: rpc_url must advertise a reachable host address", member.ID)
		}

		endpoint := net.JoinHostPort(strings.ToLower(address.Hostname()), strconv.FormatUint(portNumber, 10))
		if _, exists := seen[endpoint]; exists {
			return fmt.Errorf("member %q: duplicate rpc_url %q", member.ID, member.RPCURL)
		}
		seen[endpoint] = struct{}{}
	}
	return nil
}

func parsePort(port string) uint64 {
	number, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		return 0
	}
	return number
}
