package kv

import (
	"testing"

	kvv1 "github.com/Cletches/raftkv/gen/kv/v1"
	"github.com/Cletches/raftkv/internal/raft"
)

func put(client string, seq uint64, k, v string) *kvv1.Command {
	return &kvv1.Command{Op: kvv1.Command_OP_PUT, Key: k, Value: []byte(v), ClientId: client, Seq: seq}
}

func del(client string, seq uint64, k string) *kvv1.Command {
	return &kvv1.Command{Op: kvv1.Command_OP_DELETE, Key: k, ClientId: client, Seq: seq}
}

func get(client string, seq uint64, k string) *kvv1.Command {
	return &kvv1.Command{Op: kvv1.Command_OP_GET, Key: k, ClientId: client, Seq: seq}
}

func TestStateMachineBasics(t *testing.T) {
	sm := NewStateMachine()
	sm.Apply(0, put("c", 1, "a", "1"))
	if r := sm.Apply(0, get("c", 2, "a")); !r.Found || string(r.Value) != "1" {
		t.Fatalf("Get(a) = %+v", r)
	}
	sm.Apply(0, del("c", 3, "a"))
	if r := sm.Apply(0, get("c", 4, "a")); r.Found {
		t.Fatalf("deleted key found: %+v", r)
	}
}

// A retried write that already committed must not apply again. Here the
// retry of "put a=1" lands after a later delete; applying it twice would
// bring the key back.
func TestStateMachineDedupesRetries(t *testing.T) {
	sm := NewStateMachine()
	sm.Apply(0, put("c1", 1, "a", "1"))
	sm.Apply(0, put("c1", 1, "a", "1")) // retry right away: harmless either way
	sm.Apply(0, del("c2", 1, "a"))
	sm.Apply(0, put("c1", 1, "a", "1")) // late duplicate of c1's first write
	if r := sm.Apply(0, get("c2", 2, "a")); r.Found {
		t.Fatal("a duplicate write was applied twice and resurrected a deleted key")
	}
}

// A retried Get returns the value it saw the first time, not a newer one,
// so the client's view stays consistent with when the read committed.
func TestStateMachineDedupedGetReturnsFirstResult(t *testing.T) {
	sm := NewStateMachine()
	sm.Apply(0, put("w", 1, "a", "old"))
	first := sm.Apply(0, get("r", 1, "a"))
	sm.Apply(0, put("w", 2, "a", "new"))
	again := sm.Apply(0, get("r", 1, "a"))
	if string(first.Value) != "old" || string(again.Value) != "old" {
		t.Fatalf("first = %q, retry = %q; both should be \"old\"", first.Value, again.Value)
	}
}

// Server.Apply wakes the waiter only if the entry at its index is the one
// it proposed (same term). Otherwise the proposal was overwritten.
func TestServerApplyMatchesTerm(t *testing.T) {
	s := NewServer()
	b, _ := encodeCommand(put("c", 1, "a", "1"))

	ok := &waiter{term: 2, done: make(chan Result, 1), lost: make(chan struct{})}
	lost := &waiter{term: 2, done: make(chan Result, 1), lost: make(chan struct{})}
	s.waiters[5] = ok
	s.waiters[6] = lost

	s.Apply(raft.LogEntry{Index: 5, Term: 2, Command: b})
	s.Apply(raft.LogEntry{Index: 6, Term: 3}) // a new leader's no-op took index 6

	select {
	case <-ok.done:
	default:
		t.Fatal("waiter at index 5 was not woken with a result")
	}
	select {
	case <-lost.lost:
	default:
		t.Fatal("waiter at index 6 was not told its entry was overwritten")
	}
	if len(s.waiters) != 0 {
		t.Fatalf("%d waiters left behind", len(s.waiters))
	}
}

// A snapshot carries the data and the dedupe table: after a restore, a
// retry of a write that is already in the snapshot is still recognised.
func TestStateMachineSnapshotRoundTrip(t *testing.T) {
	sm := NewStateMachine()
	sm.Apply(0, put("c1", 1, "a", "1"))
	sm.Apply(0, put("c1", 2, "b", ""))
	sm.Apply(0, del("c1", 3, "a"))
	sm.Apply(0, put("c2", 7, "c", "3"))
	sm.Apply(0, get("c2", 8, "c")) // a v1.0.0 logged read, with a result

	b, err := sm.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	again, err := sm.Snapshot()
	if err != nil || string(again) != string(b) {
		t.Fatal("two snapshots of the same state differ")
	}
	got, err := RestoreStateMachine(b)
	if err != nil {
		t.Fatal(err)
	}
	if r := got.Get("a"); r.Found {
		t.Fatalf("deleted key a restored: %+v", r)
	}
	if r := got.Get("b"); !r.Found || len(r.Value) != 0 {
		t.Fatalf("empty value for b lost: %+v", r)
	}
	if r := got.Get("c"); !r.Found || string(r.Value) != "3" {
		t.Fatalf("Get(c) = %+v", r)
	}
	// c1's put a=1 (seq 1) is old: replaying it must not bring a back.
	got.Apply(0, put("c1", 1, "a", "1"))
	if r := got.Get("a"); r.Found {
		t.Fatal("a retried write from before the snapshot was applied again")
	}
	// c2's last result is replayed, not recomputed.
	if r := got.Apply(0, get("c2", 8, "c")); !r.Found || string(r.Value) != "3" {
		t.Fatalf("duplicate of c2's last op = %+v, want its stored result", r)
	}
	if _, err := RestoreStateMachine([]byte{0xff, 0xff}); err == nil {
		t.Fatal("RestoreStateMachine accepted garbage")
	}
}

// Restoring a snapshot releases writes waiting at indexes it covers: they
// will never see their own Apply.
func TestRestoreReleasesCoveredWaiters(t *testing.T) {
	s := NewServer()
	covered := &waiter{term: 1, done: make(chan Result, 1), lost: make(chan struct{})}
	later := &waiter{term: 1, done: make(chan Result, 1), lost: make(chan struct{})}
	s.waiters[5] = covered
	s.waiters[9] = later

	img, err := NewStateMachine().Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RestoreSnapshot(raft.Snapshot{Index: 7, Term: 2, Data: img}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-covered.lost:
	default:
		t.Fatal("waiter at index 5 not released by a snapshot through 7")
	}
	select {
	case <-later.lost:
		t.Fatal("waiter at index 9 released by a snapshot through 7")
	default:
	}
	if s.applied != 7 {
		t.Fatalf("applied = %d, want 7", s.applied)
	}
}
