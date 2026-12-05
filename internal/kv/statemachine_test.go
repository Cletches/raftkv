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
	sm.Apply(put("c", 1, "a", "1"))
	if r := sm.Apply(get("c", 2, "a")); !r.Found || string(r.Value) != "1" {
		t.Fatalf("Get(a) = %+v", r)
	}
	sm.Apply(del("c", 3, "a"))
	if r := sm.Apply(get("c", 4, "a")); r.Found {
		t.Fatalf("deleted key found: %+v", r)
	}
}

// A retried write that already committed must not apply again. Here the
// retry of "put a=1" lands after a later delete; applying it twice would
// bring the key back.
func TestStateMachineDedupesRetries(t *testing.T) {
	sm := NewStateMachine()
	sm.Apply(put("c1", 1, "a", "1"))
	sm.Apply(put("c1", 1, "a", "1")) // retry right away: harmless either way
	sm.Apply(del("c2", 1, "a"))
	sm.Apply(put("c1", 1, "a", "1")) // late duplicate of c1's first write
	if r := sm.Apply(get("c2", 2, "a")); r.Found {
		t.Fatal("a duplicate write was applied twice and resurrected a deleted key")
	}
}

// A retried Get returns the value it saw the first time, not a newer one,
// so the client's view stays consistent with when the read committed.
func TestStateMachineDedupedGetReturnsFirstResult(t *testing.T) {
	sm := NewStateMachine()
	sm.Apply(put("w", 1, "a", "old"))
	first := sm.Apply(get("r", 1, "a"))
	sm.Apply(put("w", 2, "a", "new"))
	again := sm.Apply(get("r", 1, "a"))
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
