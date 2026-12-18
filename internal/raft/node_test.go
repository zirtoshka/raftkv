package raft

import (
	"fmt"
	"testing"
)

func TestNewNodeInitialStatus(t *testing.T) {
	allMembers := []NodeID{"node-1", "node-2", "node-3", "node-4", "node-5"}
	tests := []struct {
		size   int
		quorum int
	}{{size: 3, quorum: 2}, {size: 5, quorum: 3}}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("%d members", tt.size), func(t *testing.T) {
			node, err := NewNode("node-2", allMembers[:tt.size])
			if err != nil {
				t.Fatal(err)
			}
			want := Status{NodeID: "node-2", Role: Follower, ClusterSize: tt.size, Quorum: tt.quorum}
			if got := node.Status(); got != want {
				t.Errorf("Status() = %+v, want %+v", got, want)
			}
		})
	}
}

func TestNewNodeRejectsInvalidMembership(t *testing.T) {
	tests := []struct {
		name    string
		id      NodeID
		members []NodeID
	}{
		{name: "unsupported size", id: "a", members: []NodeID{"a", "b", "c", "d"}},
		{name: "unknown local ID", id: "d", members: []NodeID{"a", "b", "c"}},
		{name: "duplicate ID", id: "a", members: []NodeID{"a", "b", "a"}},
		{name: "empty ID", id: "a", members: []NodeID{"a", "", "c"}},
		{name: "padded ID", id: "a", members: []NodeID{"a", " b", "c"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := NewNode(tt.id, tt.members); err == nil {
				t.Fatal("NewNode accepted invalid membership")
			}
		})
	}
}

func TestNewNodeOwnsItsMembership(t *testing.T) {
	members := []NodeID{"a", "b", "c"}
	node, err := NewNode("a", members)
	if err != nil {
		t.Fatal(err)
	}
	members[1] = "d"
	if got := node.members[1]; got != "b" {
		t.Errorf("member = %q after modifying the input, want b", got)
	}
}
