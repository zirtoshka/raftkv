package raft

import (
	"context"
	"log/slog"
	"maps"
	"time"
)

const eventHistoryLimit = 128

type Event struct {
	Time        time.Time      `json:"time"`
	Name        string         `json:"event"`
	NodeID      NodeID         `json:"nodeId"`
	CurrentTerm uint64         `json:"currentTerm"`
	Details     map[string]any `json:"details"`
}

type LogSummary struct {
	Index     uint64 `json:"index"`
	Term      uint64 `json:"term"`
	Operation string `json:"operation"`
	Key       string `json:"key,omitempty"`
	RequestID string `json:"requestId,omitempty"`
}

type DiagnosticSnapshot struct {
	Status Status            `json:"status"`
	Log    []LogSummary      `json:"log"`
	KV     map[string]string `json:"kv"`
	Events []Event           `json:"events"`
}

// Diagnostics takes one local snapshot. Log metadata is limited to the last 64 entries.
func (n *Node) Diagnostics() DiagnosticSnapshot {
	n.mu.Lock()
	defer n.mu.Unlock()
	const logWindow = 64
	tail := n.persistent.Log[max(0, len(n.persistent.Log)-logWindow):]
	log := make([]LogSummary, 0, len(tail))
	for _, entry := range tail {
		log = append(log, LogSummary{
			Index: entry.Index, Term: entry.Term, Operation: string(entry.Command.Operation),
			Key: entry.Command.Key, RequestID: entry.Command.RequestID,
		})
	}
	return DiagnosticSnapshot{Status: n.statusLocked(), Log: log, KV: n.machine.Snapshot(), Events: n.eventsLocked()}
}

func (n *Node) DebugLog() []LogEntry {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]LogEntry{}, n.persistent.Log...)
}

func (n *Node) DebugKV() map[string]string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.machine.Snapshot()
}

func (n *Node) DebugEvents() []Event {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.eventsLocked()
}

func (n *Node) eventsLocked() []Event {
	events := make([]Event, len(n.events))
	for i, event := range n.events {
		event.Details = maps.Clone(event.Details)
		events[i] = event
	}
	return events
}

func (n *Node) recordEventLocked(name string, attrs ...slog.Attr) {
	details := make(map[string]any, len(attrs))
	for _, attr := range attrs {
		details[attr.Key] = attr.Value.Any()
	}
	event := Event{Time: n.now(), Name: name, NodeID: n.id, CurrentTerm: n.persistent.CurrentTerm, Details: details}
	if len(n.events) == eventHistoryLimit {
		copy(n.events, n.events[1:])
		n.events[len(n.events)-1] = event
	} else {
		n.events = append(n.events, event)
	}
	n.logger.LogAttrs(context.Background(), slog.LevelInfo, name,
		append(attrs, slog.String("nodeId", string(n.id)), slog.Uint64("currentTerm", event.CurrentTerm))...)
}
