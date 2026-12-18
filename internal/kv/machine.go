// Package kv implements the deterministic state machine applied by Raft.
package kv

import (
	"errors"
	"maps"
	"strings"
	"unicode/utf8"
)

type Operation string

const (
	Put    Operation = "PUT"
	Get    Operation = "GET"
	Delete Operation = "DELETE"
	Noop   Operation = "NOOP"
)

const (
	NotFound          = "not_found"
	RequestIDConflict = "request_id_conflict"
)

type Command struct {
	Operation Operation `json:"operation"`
	Key       string    `json:"key,omitempty"`
	Value     string    `json:"value,omitempty"`
	RequestID string    `json:"requestId,omitempty"`
}

func (c Command) ValidateClient() error {
	switch c.Operation {
	case Put:
		if len(c.Value) > 64<<10 || !utf8.ValidString(c.Value) {
			return errors.New("value must be UTF-8 and at most 64 KiB")
		}
	case Get, Delete:
		if c.Value != "" {
			return errors.New("GET and DELETE do not accept a value")
		}
	default:
		return errors.New("unknown client operation")
	}
	if c.Key == "" || len(c.Key) > 1024 || !utf8.ValidString(c.Key) {
		return errors.New("key must be UTF-8 and 1 to 1024 bytes")
	}
	if strings.TrimSpace(c.RequestID) == "" || len(c.RequestID) > 128 || !utf8.ValidString(c.RequestID) {
		return errors.New("X-Request-ID must be UTF-8 and 1 to 128 bytes")
	}
	return nil
}

func (c Command) ValidLogCommand() bool {
	if c.Operation == Noop {
		return c == (Command{Operation: Noop})
	}
	return c.ValidateClient() == nil
}

type Result struct {
	Value string
	Error string
}

type execution struct {
	command Command
	result  Result
}

// Machine is owned by a Raft node and accessed under the node's lock.
type Machine struct {
	values   map[string]string
	executed map[string]execution
}

func NewMachine() *Machine {
	return &Machine{values: make(map[string]string), executed: make(map[string]execution)}
}

func (m *Machine) Apply(command Command) Result {
	if command.Operation == Noop {
		return Result{}
	}
	if previous, found := m.executed[command.RequestID]; found {
		if previous.command != command {
			return Result{Error: RequestIDConflict}
		}
		return previous.result
	}
	var result Result
	switch command.Operation {
	case Put:
		m.values[command.Key] = command.Value
	case Get:
		var found bool
		result.Value, found = m.values[command.Key]
		if !found {
			result.Error = NotFound
		}
	case Delete:
		delete(m.values, command.Key)
	}
	m.executed[command.RequestID] = execution{command: command, result: result}
	return result
}

func (m *Machine) Snapshot() map[string]string {
	return maps.Clone(m.values)
}
