// Package storage persists Raft state in a single atomically replaced file.
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"syscall"

	"raftkv/internal/raft"
)

const stateName = "state.json"

type Identity struct {
	ClusterID string        `json:"clusterId"`
	NodeID    raft.NodeID   `json:"nodeId"`
	Members   []raft.NodeID `json:"members"`
}

type payload struct {
	Version  int                   `json:"version"`
	Identity Identity              `json:"identity"`
	State    *raft.PersistentState `json:"state"`
}

type envelope struct {
	Payload  json.RawMessage `json:"payload"`
	Checksum string          `json:"sha256"`
}

// FileStore is used by one node. The lock prevents processes from sharing a directory.
type FileStore struct {
	dir      string
	identity Identity
	lock     *os.File
	verified bool
}

// Init provisions a new directory. Restarting a node uses Open and Load.
func Init(ctx context.Context, dir string, id Identity) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dir = filepath.Clean(dir)
	if err := os.Mkdir(dir, 0700); err != nil {
		return fmt.Errorf("create new data directory %q: %w", dir, err)
	}
	store, err := Open(dir, id)
	if err != nil {
		return err
	}
	defer store.Close()
	store.verified = true // This call just created the directory.
	if err := store.Save(ctx, raft.PersistentState{}); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(dir))
}

func Open(dir string, id Identity) (*FileStore, error) {
	dir = filepath.Clean(dir)
	lock, err := os.OpenFile(filepath.Join(dir, ".lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("open data directory %q: %w", dir, err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("lock data directory %q: %w", dir, err)
	}
	id.Members = slices.Clone(id.Members)
	slices.Sort(id.Members)
	return &FileStore{dir: dir, identity: id, lock: lock}, nil
}

func (s *FileStore) Close() error {
	s.verified = false
	return s.lock.Close()
}

func (s *FileStore) Load(ctx context.Context) (raft.PersistentState, error) {
	s.verified = false
	if err := ctx.Err(); err != nil {
		return raft.PersistentState{}, err
	}
	path := filepath.Join(s.dir, stateName)
	state, err := s.load(path)
	if err != nil {
		return raft.PersistentState{}, fmt.Errorf("load Raft state %q: %w", path, err)
	}
	// A previous process may have exited after rename but before the directory sync.
	if err := syncDirectory(s.dir); err != nil {
		return raft.PersistentState{}, err
	}
	if err := syncDirectory(filepath.Dir(s.dir)); err != nil {
		return raft.PersistentState{}, err
	}
	s.verified = true
	return state, nil
}

func (s *FileStore) load(path string) (raft.PersistentState, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return raft.PersistentState{}, err
	}
	if !info.Mode().IsRegular() {
		return raft.PersistentState{}, errors.New("state path is not a regular file")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return raft.PersistentState{}, err
	}
	var image envelope
	if err := json.Unmarshal(data, &image); err != nil {
		return raft.PersistentState{}, err
	}
	if image.Checksum != checksum(image.Payload) {
		return raft.PersistentState{}, errors.New("state checksum mismatch")
	}
	var body payload
	if err := json.Unmarshal(image.Payload, &body); err != nil {
		return raft.PersistentState{}, err
	}
	if body.Version != 1 || body.State == nil {
		return raft.PersistentState{}, errors.New("unknown state format or missing persistent state")
	}
	if body.Identity.ClusterID != s.identity.ClusterID || body.Identity.NodeID != s.identity.NodeID ||
		!slices.Equal(body.Identity.Members, s.identity.Members) {
		return raft.PersistentState{}, fmt.Errorf("state identity mismatch: file has cluster %q, node %q, members %v",
			body.Identity.ClusterID, body.Identity.NodeID, body.Identity.Members)
	}
	return *body.State, nil
}

func (s *FileStore) Save(ctx context.Context, state raft.PersistentState) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !s.verified {
		return errors.New("Raft state must be loaded and verified before saving")
	}
	raw, err := json.Marshal(payload{Version: 1, Identity: s.identity, State: &state})
	if err != nil {
		return err
	}
	data, err := json.Marshal(envelope{Payload: raw, Checksum: checksum(raw)})
	if err != nil {
		return err
	}
	if err := s.replace(data); err != nil {
		return fmt.Errorf("persist Raft state in %q: %w", s.dir, err)
	}
	return nil
}

func (s *FileStore) replace(data []byte) error {
	// ponytail: rewrite and sync the full log on each mutation. Use a WAL and
	// snapshots if log size or fsync latency becomes a bottleneck.
	tmp, err := os.CreateTemp(s.dir, ".state-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), filepath.Join(s.dir, stateName)); err != nil {
		return err
	}
	return syncDirectory(s.dir)
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return fmt.Errorf("sync directory %q: %w", path, err)
	}
	return nil
}

func checksum(data []byte) string {
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}
