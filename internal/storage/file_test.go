package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"raftkv/internal/kv"
	"raftkv/internal/raft"
)

func testIdentity() Identity {
	return Identity{ClusterID: "test-cluster", NodeID: "a", Members: []raft.NodeID{"c", "a", "b"}}
}

func readyStore(t *testing.T, dir string, id Identity) *FileStore {
	t.Helper()
	store, err := Open(dir, id)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestFileStoreRecoversTermVoteAndLog(t *testing.T) {
	ctx := context.Background()
	dir, id := filepath.Join(t.TempDir(), "node-a"), testIdentity()
	if err := Init(ctx, dir, id); err != nil {
		t.Fatal(err)
	}
	store := readyStore(t, dir, id)
	state, err := store.Load(ctx)
	if err != nil || state.CurrentTerm != 0 || state.VotedFor != "" || len(state.Log) != 0 {
		t.Fatalf("new store = %+v, %v", state, err)
	}
	want := raft.PersistentState{
		CurrentTerm: 8, VotedFor: "b",
		Log: []raft.LogEntry{{Index: 1, Term: 7, Command: kv.Command{
			Operation: kv.Put, Key: "k<", Value: "строка\n&😀", RequestID: "once",
		}}},
	}
	if err := store.Save(ctx, want); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	id.Members = []raft.NodeID{"a", "b", "c"}
	reopened := readyStore(t, dir, id)
	got, err := reopened.Load(ctx)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("reopened store = %+v, %v, want %+v", got, err, want)
	}
}

func TestFileStoreRejectsMissingCorruptOrForeignState(t *testing.T) {
	for _, tt := range []struct {
		name string
		edit func(*testing.T, string, *Identity)
		want string
	}{
		{"missing state", func(t *testing.T, path string, _ *Identity) {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
		}, "no such file"},
		{"truncated JSON", func(t *testing.T, path string, _ *Identity) {
			if err := os.WriteFile(path, []byte(`{"payload":`), 0600); err != nil {
				t.Fatal(err)
			}
		}, "unexpected end"},
		{"modified payload", func(t *testing.T, path string, _ *Identity) {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			changed := strings.Replace(string(data), `"current_term":0`, `"current_term":9`, 1)
			if changed == string(data) {
				t.Fatal("test did not modify the term")
			}
			if err := os.WriteFile(path, []byte(changed), 0600); err != nil {
				t.Fatal(err)
			}
		}, "checksum"},
		{"different cluster", func(_ *testing.T, _ string, id *Identity) { id.ClusterID = "other" }, "identity mismatch"},
		{"different node", func(_ *testing.T, _ string, id *Identity) { id.NodeID = "b" }, "identity mismatch"},
		{"different membership", func(_ *testing.T, _ string, id *Identity) { id.Members[0] = "d" }, "identity mismatch"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			dir, id := filepath.Join(t.TempDir(), "node-a"), testIdentity()
			if err := Init(ctx, dir, id); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, stateName)
			tt.edit(t, path, &id)
			before, beforeErr := os.ReadFile(path)
			store := readyStore(t, dir, id)
			if _, err := store.Load(ctx); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("load error = %v, want %q", err, tt.want)
			}
			if err := store.Save(ctx, raft.PersistentState{}); err == nil {
				t.Fatal("store accepted a write after failed verification")
			}
			after, afterErr := os.ReadFile(path)
			if string(after) != string(before) || errors.Is(beforeErr, os.ErrNotExist) != errors.Is(afterErr, os.ErrNotExist) {
				t.Fatal("failed load changed the state file")
			}
		})
	}
}

func TestFileStoreRequiresExplicitInitializationAndLocksDirectory(t *testing.T) {
	ctx := context.Background()
	dir, id := filepath.Join(t.TempDir(), "node-a"), testIdentity()
	if store, err := Open(dir, id); err == nil {
		store.Close()
		t.Fatal("ordinary open initialized a new store")
	}
	if err := Init(ctx, dir, id); err != nil {
		t.Fatal(err)
	}
	_ = readyStore(t, dir, id)
	if store, err := Open(dir, id); err == nil {
		store.Close()
		t.Fatal("another process could open the locked store")
	}
	if err := Init(ctx, dir, id); !errors.Is(err, os.ErrExist) {
		t.Fatalf("reinitialization error = %v, want directory already exists", err)
	}
}

func TestFileStoreReturnsRenameErrorAndCleansTemporaryFile(t *testing.T) {
	ctx := context.Background()
	dir, id := filepath.Join(t.TempDir(), "node-a"), testIdentity()
	if err := Init(ctx, dir, id); err != nil {
		t.Fatal(err)
	}
	store := readyStore(t, dir, id)
	if _, err := store.Load(ctx); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, stateName)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	if err := store.Save(ctx, raft.PersistentState{CurrentTerm: 1}); err == nil {
		t.Fatal("Save ignored a failed rename")
	}
	if files, err := filepath.Glob(filepath.Join(dir, ".state-*")); err != nil || len(files) != 0 {
		t.Fatalf("left temporary files: %v, %v", files, err)
	}
}
