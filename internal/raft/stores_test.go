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
	next    uint64 // where the next Append starts when entries is empty; 0 means 1
}

func (m *memLog) nextLocked() uint64 {
	if len(m.entries) > 0 {
		return m.entries[len(m.entries)-1].Index + 1
	}
	return max(m.next, 1)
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
		if want := m.nextLocked(); e.Index != want {
			return fmt.Errorf("memLog: append index %d, want %d", e.Index, want)
		}
		m.entries = append(m.entries, e)
	}
	return nil
}

func (m *memLog) TruncateFrom(index uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.entries) == 0 || index >= m.nextLocked() {
		return nil
	}
	first := m.entries[0].Index
	if index < first {
		return fmt.Errorf("memLog: truncate from %d, but the log was compacted through %d", index, first-1)
	}
	m.entries = m.entries[:index-first]
	if len(m.entries) == 0 {
		m.next = index
	}
	return nil
}

func (m *memLog) Compact(through uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	next := m.nextLocked()
	if len(m.entries) == 0 || through >= next-1 {
		m.entries = nil
		m.next = max(next, through+1)
		return nil
	}
	if first := m.entries[0].Index; through >= first {
		m.entries = append([]LogEntry(nil), m.entries[through-first+1:]...)
	}
	return nil
}

// memSnap is an in-memory SnapshotStore.
type memSnap struct {
	mu    sync.Mutex
	snap  Snapshot
	saves int
}

func (m *memSnap) LoadSnapshot() (Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snap, nil
}

func (m *memSnap) SaveSnapshot(s Snapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s.Data = append([]byte(nil), s.Data...)
	m.snap = s
	m.saves++
	return nil
}
