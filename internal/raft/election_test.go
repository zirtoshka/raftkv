package raft

import (
	"fmt"
	"testing"
	"time"
)

type testCluster struct {
	now   time.Time
	nodes []*Node
}

func newTestCluster(t *testing.T, size int, stagger time.Duration) *testCluster {
	t.Helper()
	cluster := &testCluster{now: time.Unix(1, 0)}
	members := make([]NodeID, size)
	for i := range members {
		members[i] = NodeID(fmt.Sprintf("node-%d", i+1))
	}
	for i, id := range members {
		node, err := NewNode(id, members)
		if err != nil {
			t.Fatal(err)
		}
		delay := int64(time.Duration(i) * stagger)
		node.now = func() time.Time { return cluster.now }
		node.random = func(int64) int64 { return delay }
		node.resetElectionLocked()
		cluster.nodes = append(cluster.nodes, node)
	}
	return cluster
}

func poll(node *Node) round {
	current, _ := node.pollElection()
	return current
}

func exchangeVote(candidate *Node, election round, peer *Node) {
	reply := peer.HandleRequestVote(RequestVoteRequest{
		Term: election.term, CandidateID: candidate.id,
		LastLogIndex: election.lastIndex, LastLogTerm: election.lastTerm,
	})
	candidate.recordVote(election.term, peer.id, reply)
}

func (c *testCluster) elect(first int, peers []*Node) *Node {
	c.now = c.now.Add(defaultTiming.ElectionTimeoutMin)
	candidate := c.nodes[first]
	election := poll(candidate)
	for _, peer := range peers {
		if peer != candidate {
			exchangeVote(candidate, election, peer)
		}
	}
	return candidate
}

func sendHeartbeat(leader *Node, term uint64, followers []*Node) {
	for _, follower := range followers {
		if leader != follower {
			follower.HandleAppendEntries(AppendEntriesRequest{Term: term, LeaderID: leader.id})
		}
	}
}

func TestElectLeaderInThreeAndFiveNodeClusters(t *testing.T) {
	for _, size := range []int{3, 5} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			cluster := newTestCluster(t, size, 50*time.Millisecond)
			leader := cluster.elect(0, cluster.nodes)
			sendHeartbeat(leader, 1, cluster.nodes)
			for i, node := range cluster.nodes {
				status := node.Status()
				wantRole := Follower
				wantElections := uint64(0)
				if i == 0 {
					wantRole = Leader
					wantElections = 1
				}
				if status.Role != wantRole || status.CurrentTerm != 1 || status.LeaderID != leader.id ||
					status.VotedFor != leader.id || status.ElectionCount != wantElections || status.Quorum != size/2+1 {
					t.Errorf("unexpected status: %+v", status)
				}
			}
		})
	}
}

func TestAtMostOneLeaderPerTermWithConcurrentCandidates(t *testing.T) {
	cluster := newTestCluster(t, 5, 0)
	a, b := cluster.nodes[0], cluster.nodes[1]
	cluster.now = cluster.now.Add(defaultTiming.ElectionTimeoutMin)
	roundA, roundB := poll(a), poll(b)
	if roundA.role != Candidate || roundB.role != Candidate || roundA.term != roundB.term {
		t.Fatalf("want two candidates in one term, got %+v and %+v", roundA, roundB)
	}
	exchangeVote(a, roundA, cluster.nodes[2])
	exchangeVote(a, roundA, cluster.nodes[2])
	if a.Status().Role != Candidate {
		t.Fatal("duplicate response counted as a second vote")
	}
	exchangeVote(b, roundB, cluster.nodes[4])
	exchangeVote(a, roundA, cluster.nodes[3])
	for _, peer := range cluster.nodes {
		if peer != b {
			exchangeVote(b, roundB, peer)
		}
	}
	if a.Status().Role != Leader || b.Status().Role != Candidate {
		t.Fatalf("want only A as leader in term 1, got %+v and %+v", a.Status(), b.Status())
	}
}

func TestLeaderReelectionAfterStop(t *testing.T) {
	cluster := newTestCluster(t, 5, 50*time.Millisecond)
	old := cluster.elect(0, cluster.nodes)
	sendHeartbeat(old, 1, cluster.nodes)

	live := cluster.nodes[1:]
	cluster.now = cluster.now.Add(400 * time.Millisecond)
	election := poll(live[0])
	for _, peer := range live[1:] {
		exchangeVote(live[0], election, peer)
	}
	sendHeartbeat(live[0], election.term, live)
	if status := live[0].Status(); status.Role != Leader || status.CurrentTerm != 2 || status.Quorum != 3 {
		t.Fatalf("surviving majority did not elect a leader: %+v", status)
	}
	if status := live[1].Status(); status.Role != Follower || status.LeaderID != live[0].id {
		t.Fatalf("follower did not recognize the replacement: %+v", status)
	}
}

func TestStableHeartbeatsPreventElections(t *testing.T) {
	cluster := newTestCluster(t, 3, 50*time.Millisecond)
	leader := cluster.elect(0, cluster.nodes)
	sendHeartbeat(leader, 1, cluster.nodes)
	for i := 0; i < 20; i++ {
		cluster.now = cluster.now.Add(defaultTiming.HeartbeatInterval)
		for _, node := range cluster.nodes[1:] {
			if current := poll(node); current.role != Follower || current.term != 1 {
				t.Fatalf("follower started an election despite heartbeats: %+v", current)
			}
		}
		sendHeartbeat(leader, 1, cluster.nodes)
	}
}

func TestMinorityCannotElectAfterLosingQuorum(t *testing.T) {
	cluster := newTestCluster(t, 5, 50*time.Millisecond)
	old := cluster.elect(0, cluster.nodes)
	sendHeartbeat(old, 1, cluster.nodes)
	a, b := cluster.nodes[1], cluster.nodes[2]
	for i := 0; i < 3; i++ {
		cluster.now = cluster.now.Add(defaultTiming.ElectionTimeoutMax)
		exchangeVote(a, poll(a), b)
	}
	status := a.Status()
	if status.Role != Candidate || status.ElectionCount != 3 || status.CurrentTerm != 4 ||
		status.Quorum != 3 || b.Status().VotedFor != a.id {
		t.Fatalf("minority must fail despite receiving both available votes: %+v and %+v", status, b.Status())
	}
}

func TestStaleRPCsDoNotChangeStateOrRefreshDeadline(t *testing.T) {
	cluster := newTestCluster(t, 3, 0)
	node := cluster.nodes[0]
	peer := cluster.nodes[1].id
	if !node.HandleAppendEntries(AppendEntriesRequest{Term: 4, LeaderID: peer}).Success {
		t.Fatal("current heartbeat rejected")
	}
	initial, deadline := node.Status(), node.electionDeadline
	cluster.now = cluster.now.Add(100 * time.Millisecond)
	if got := node.HandleRequestVote(RequestVoteRequest{Term: 3, CandidateID: peer}); got.VoteGranted || got.Term != 4 {
		t.Fatalf("stale vote accepted: %+v", got)
	}
	if got := node.HandleAppendEntries(AppendEntriesRequest{Term: 3, LeaderID: peer}); got.Success || got.Term != 4 {
		t.Fatalf("stale heartbeat accepted: %+v", got)
	}
	if node.Status() != initial || node.electionDeadline != deadline {
		t.Fatal("stale RPC changed node state or election deadline")
	}
}

func TestRequestVoteChecksLogTermBeforeIndex(t *testing.T) {
	for _, tt := range []struct {
		name        string
		index, term uint64
		want        bool
	}{
		{"older term with longer log", 3, 1, false},
		{"same term with shorter log", 1, 2, false},
		{"same term and index", 2, 2, true},
		{"newer log term with shorter log", 1, 3, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cluster := newTestCluster(t, 3, 0)
			node := cluster.nodes[0]
			node.persistent = PersistentState{CurrentTerm: 2, Log: []LogEntry{{Index: 1, Term: 1}, {Index: 2, Term: 2}}}
			deadline := node.electionDeadline
			cluster.now = cluster.now.Add(100 * time.Millisecond)
			reply := node.HandleRequestVote(RequestVoteRequest{
				Term: 4, CandidateID: cluster.nodes[1].id, LastLogIndex: tt.index, LastLogTerm: tt.term,
			})
			if reply.Term != 4 || reply.VoteGranted != tt.want || node.electionDeadline.After(deadline) != tt.want {
				t.Fatalf("unexpected vote or deadline: %+v, deadline=%s", reply, node.electionDeadline)
			}
		})
	}
}

func TestSplitVoteRetriesWithNewRandomTimeout(t *testing.T) {
	cluster := newTestCluster(t, 3, 0)
	for i, node := range cluster.nodes {
		jitter := int64(time.Duration(i) * 50 * time.Millisecond)
		node.random = func(int64) int64 { return jitter }
	}
	cluster.now = cluster.now.Add(defaultTiming.ElectionTimeoutMin)
	rounds := make([]round, len(cluster.nodes))
	for i, candidate := range cluster.nodes {
		rounds[i] = poll(candidate)
	}
	for i, candidate := range cluster.nodes {
		for _, peer := range cluster.nodes {
			if peer != candidate {
				exchangeVote(candidate, rounds[i], peer)
			}
		}
		if status := candidate.Status(); status.Role != Candidate || status.VotedFor != candidate.id {
			t.Fatalf("split vote unexpectedly resolved in term 1: %+v", status)
		}
	}
	winner := cluster.elect(0, cluster.nodes)
	if status := winner.Status(); status.Role != Leader || status.CurrentTerm != 2 || status.ElectionCount != 2 {
		t.Fatalf("term 2 did not resolve split vote: %+v", status)
	}
}

func TestDelayedVotesCannotElectCandidateInLaterRound(t *testing.T) {
	cluster := newTestCluster(t, 3, 0)
	node, peer := cluster.nodes[0], cluster.nodes[1]
	cluster.now = cluster.now.Add(defaultTiming.ElectionTimeoutMin)
	old := poll(node)
	cluster.now = cluster.now.Add(defaultTiming.ElectionTimeoutMin)
	current := poll(node)

	node.recordVote(old.term, peer.id, RequestVoteResponse{Term: old.term, VoteGranted: true})
	node.recordVote(old.term, peer.id, RequestVoteResponse{Term: current.term, VoteGranted: true})
	if status := node.Status(); status.Role != Candidate || status.CurrentTerm != current.term {
		t.Fatalf("late vote changed the result of a newer election: %+v", status)
	}
	node.recordVote(old.term, peer.id, RequestVoteResponse{Term: 5})
	if status := node.Status(); status.Role != Follower || status.CurrentTerm != 5 || status.VotedFor != "" {
		t.Fatalf("higher term in a late response was ignored: %+v", status)
	}
}

func TestHeartbeatMakesSameTermCandidateStepDownWithoutClearingVote(t *testing.T) {
	cluster := newTestCluster(t, 3, 0)
	node := cluster.nodes[0]
	cluster.now = cluster.now.Add(defaultTiming.ElectionTimeoutMin)
	current := poll(node)
	leader := cluster.nodes[1].id
	reply := node.HandleAppendEntries(AppendEntriesRequest{Term: current.term, LeaderID: leader})
	if status := node.Status(); !reply.Success || status.Role != Follower || status.LeaderID != leader || status.VotedFor != node.id {
		t.Fatalf("unexpected status after same-term heartbeat: %+v (reply %+v)", status, reply)
	}
}
