package raft

import (
	"fmt"
	"sync"
)

// In-memory stores for tests. They survive a simulated restart (a new Node
// on the same store) but not a real process crash. The storage package has
// the on-disk versions; it imports this package, so tests here can't use it.

type memStable struct {
	mu       sync.Mutex
	term     uint64
	votedFor string
}

func (m *memStable) LoadState() (uint64, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.term, m.votedFor, nil
}

func (m *memStable) SaveState(term uint64, votedFor string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.term, m.votedFor = term, votedFor
	return nil
}

type memLog struct {
	mu      sync.Mutex
	entries []LogEntry
}

func (m *memLog) Load() ([]LogEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]LogEntry(nil), m.entries...), nil
}

func (m *memLog) Append(entries []LogEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range entries {
		if want := uint64(len(m.entries) + 1); e.Index != want {
			return fmt.Errorf("memLog: append index %d, want %d", e.Index, want)
		}
		m.entries = append(m.entries, e)
	}
	return nil
}

func (m *memLog) TruncateFrom(index uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if index >= 1 && index <= uint64(len(m.entries)) {
		m.entries = m.entries[:index-1]
	}
	return nil
}
