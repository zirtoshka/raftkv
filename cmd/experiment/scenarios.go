package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"raftkv/internal/fault"
	"raftkv/internal/raft"
)

type plan struct {
	Scenario    string  `json:"scenario"`
	Variant     string  `json:"variant"`
	Size        int     `json:"size"`
	Repeat      int     `json:"repeat"`
	DelayMS     int     `json:"delayMs"`
	Loss        float64 `json:"lossProbability"`
	ElectionMin int     `json:"electionMinMs"`
	ElectionMax int     `json:"electionMaxMs"`
	NetworkMS   int     `json:"networkObservationMs"`
}

func wait(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (t *trial) stable(ctx context.Context) (observation, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		s := t.observe(ctx)
		stable := s.LeaderID != "" && len(s.Nodes) == len(t.c.nodes)
		for _, node := range s.Nodes {
			stable = stable && node.Status != nil && node.Status.CurrentTerm == s.LeaderTerm &&
				string(node.Status.LeaderID) == s.LeaderID && node.Status.CommitIndex > 0
		}
		if stable {
			return s, nil
		}
		wait(ctx, 85*time.Millisecond)
	}
	return observation{}, errors.New("initial cluster did not stabilize within 10 seconds")
}

func (t *trial) faults(ctx context.Context, rules func(string, string) fault.Rule) error {
	matrix := make(map[string]map[string]fault.Rule, len(t.c.nodes))
	for _, source := range t.c.nodes {
		matrix[source] = make(map[string]fault.Rule)
		for _, peer := range t.c.nodes {
			if source != peer {
				if rule := rules(source, peer); rule != (fault.Rule{}) {
					matrix[source][peer] = rule
				}
			}
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	code, body, err := t.c.request(ctx, http.MethodPut, t.c.gateway, "/dashboard/faults", "", matrix)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("fault update HTTP %d: %s", code, body)
	}
	return nil
}

func (t *trial) partition(ctx context.Context, minority []string) error {
	in := make(map[string]bool)
	for _, id := range minority {
		in[id] = true
	}
	return t.faults(ctx, func(a, b string) fault.Rule { return fault.Rule{Blocked: in[a] != in[b]} })
}

func (t *trial) phase(ctx context.Context, name string, targets []string, catchUp bool,
	window time.Duration, action func() error, side func()) error {
	p := phase{Name: name, Targets: targets, Before: t.observe(ctx)}
	if catchUp {
		for _, node := range p.Before.Nodes {
			if node.NodeID == p.Before.LeaderID && node.Status != nil {
				p.TargetIdx = node.Status.CommitIndex
			}
		}
	}
	p.Start = t.ms()
	stop := t.traffic(ctx, name)
	defer stop()
	err := action()
	p.Done = t.ms()
	var secondary sync.WaitGroup
	if side != nil && err == nil {
		secondary.Add(1)
		go func() { defer secondary.Done(); side() }()
	}
	if err == nil {
		end := time.Now().Add(window)
		if !catchUp || p.TargetIdx == 0 {
			wait(ctx, window)
		} else {
			for ctx.Err() == nil && time.Now().Before(end) {
				if p.CaughtUp == nil {
					var status raft.Status
					if t.c.read(ctx, t.c.urls[targets[0]], "/status", &status) == nil && status.LastApplied >= p.TargetIdx {
						at := t.ms()
						p.CaughtUp = &at
					}
				}
				wait(ctx, min(75*time.Millisecond, time.Until(end)))
			}
		}
	}
	p.End = t.ms()
	secondary.Wait()
	t.result.Phases = append(t.result.Phases, p)
	return err
}

func (t *trial) execute(ctx context.Context) error {
	start, err := t.stable(ctx)
	if err != nil {
		return err
	}
	if op := t.kv(ctx, "setup", "gateway", http.MethodPut, "baseline", "preserved"); op.Outcome != "ok" {
		return fmt.Errorf("baseline not acknowledged: %s %s", op.Outcome, op.Body)
	}
	until := time.Now().Add(4 * time.Second)
	for {
		point := t.snapshot(ctx, "baseline")
		if identical(point) {
			t.result.Checkpoints = append(t.result.Checkpoints, point)
			break
		}
		if ctx.Err() != nil || time.Now().After(until) {
			return errors.New("baseline did not converge within four seconds")
		}
		wait(ctx, 60*time.Millisecond)
	}
	leader := start.LeaderID
	followers := make([]string, 0, len(t.c.nodes)-1)
	for _, id := range t.c.nodes {
		if id != leader {
			followers = append(followers, id)
		}
	}
	follower := followers[0]
	normal := func() error { return nil }
	faultCleared := func() error {
		return t.faults(ctx, func(string, string) fault.Rule { return fault.Rule{} })
	}
	planned := t.result.Plan
	var recover func() error
	capture := func(name string) {
		point := t.snapshot(ctx, name)
		t.result.Checkpoints = append(t.result.Checkpoints, point)
		t.result.Conflict = t.result.Conflict || conflict(point)
	}
	short := 1600 * time.Millisecond
	switch planned.Scenario {
	case "E01":
		err = t.phase(ctx, "healthy", nil, false, 2500*time.Millisecond, normal, nil)
	case "E02":
		err = t.phase(ctx, "follower-stop", []string{follower}, false, short,
			func() error { return t.c.action(ctx, "stop", follower) }, nil)
		recover = func() error { return t.c.action(ctx, "start", follower) }
	case "E03", "E04", "E05", "E06", "E17":
		command, targets, name, window := "stop", []string{leader}, "leader-stop", short
		switch planned.Scenario {
		case "E04":
			command, name = "kill", "leader-kill"
		case "E05":
			command, name = "kill", "two-down"
			targets = append(targets, followers[0])
		case "E06":
			command, name, window = "kill", "three-down", 4*time.Second
			targets = append(targets, followers[:2]...)
		case "E17":
			if err = t.phase(ctx, "healthy", nil, false, short, normal, nil); err != nil {
				break
			}
		}
		err = t.phase(ctx, name, targets, false, window, func() error { return t.c.action(ctx, command, targets...) }, nil)
		recover = func() error { return t.c.action(ctx, "start", targets...) }
	case "E07":
		stopped := append([]string{leader}, followers[:2]...)
		err = t.phase(ctx, "no-quorum", stopped, false, 2200*time.Millisecond,
			func() error { return t.c.action(ctx, "kill", stopped...) }, nil)
		if err == nil {
			err = t.phase(ctx, "quorum-return", stopped[1:2], false, 2300*time.Millisecond,
				func() error { return t.c.action(ctx, "start", stopped[1]) }, nil)
		}
		recover = func() error { return t.c.action(ctx, "start", stopped...) }
	case "E08", "E09":
		err = t.phase(ctx, "paused", []string{follower}, false, 6*time.Second,
			func() error { return t.c.action(ctx, "pause", follower) }, nil)
		capture("paused")
		if err == nil && planned.Scenario == "E09" {
			err = t.phase(ctx, "unpause", []string{follower}, true, 2300*time.Millisecond,
				func() error { return t.c.action(ctx, "unpause", follower) }, nil)
		} else {
			recover = func() error { return t.c.action(ctx, "unpause", follower) }
		}
	case "E10", "E11", "E12":
		minority := []string{leader}
		if planned.Scenario != "E10" {
			minority = append(minority, follower)
		}
		probe := func() { t.kv(ctx, "isolated-node", leader, http.MethodGet, "baseline", "preserved") }
		if planned.Scenario == "E12" {
			probe = func() { t.kv(ctx, "isolated-node", leader, http.MethodPut, "isolated-write", "minority-only") }
		}
		err = t.phase(ctx, "partition", minority, false, 2600*time.Millisecond,
			func() error { return t.partition(ctx, minority) }, probe)
		capture("partition")
		recover = faultCleared
	case "E13":
		err = t.phase(ctx, "cluster-down", t.c.nodes, false, 750*time.Millisecond,
			func() error { return t.c.action(ctx, "kill", t.c.nodes...) }, nil)
		if err == nil {
			err = t.phase(ctx, "restart", t.c.nodes, false, 2300*time.Millisecond,
				func() error { return t.c.action(ctx, "start", t.c.nodes...) }, nil)
		}
	case "E14", "E15", "E16":
		err = t.phase(ctx, "network", nil, false, time.Duration(planned.NetworkMS)*time.Millisecond,
			func() error {
				return t.faults(ctx, func(string, string) fault.Rule {
					return fault.Rule{DelayMS: planned.DelayMS, DropProbability: planned.Loss}
				})
			}, nil)
		capture("network")
		recover = faultCleared
	}
	if err != nil {
		return err
	}
	if recover != nil {
		capture("before-heal")
		p := phase{Name: "heal", Before: t.observe(ctx), Start: t.ms()}
		err := recover()
		p.Done, p.End = t.ms(), t.ms()
		t.result.Phases = append(t.result.Phases, p)
		if err != nil {
			return err
		}
	}
	end := time.Now().Add(8 * time.Second)
	for {
		point := t.snapshot(ctx, "final")
		if identical(point) || ctx.Err() != nil || time.Now().After(end) {
			t.result.Checkpoints = append(t.result.Checkpoints, point)
			if !identical(point) {
				return errors.New("all logs and applied states did not converge within the eight-second audit window")
			}
			return nil
		}
		wait(ctx, 75*time.Millisecond)
	}
}
