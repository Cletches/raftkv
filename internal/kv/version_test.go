package kv

import (
	"testing"
	"time"

	kvv1 "github.com/Cletches/raftkv/gen/kv/v1"
)

func setVersion(v uint32) *kvv1.Command {
	return &kvv1.Command{Op: kvv1.Command_OP_SET_VERSION, ClusterVersion: v}
}

// The cluster version only goes up, and a snapshot keeps it.
func TestClusterVersionOnlyRises(t *testing.T) {
	sm := NewStateMachine()
	if sm.Version() != 0 {
		t.Fatalf("new state machine at version %d, want 0", sm.Version())
	}
	sm.Apply(1, setVersion(2))
	sm.Apply(2, setVersion(1))
	if sm.Version() != 2 {
		t.Fatalf("version %d after raising to 2 then 1, want 2", sm.Version())
	}
	if sm.Sessions() != 0 || sm.Len() != 0 {
		t.Fatalf("a version entry changed data or sessions: %d keys, %d sessions", sm.Len(), sm.Sessions())
	}
	b, err := sm.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	got, err := RestoreStateMachine(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.Version() != 2 {
		t.Fatalf("restored version %d, want 2", got.Version())
	}
}

// When the cluster can't open sessions yet, the client writes with its
// client ID, and asks again once the retry interval has passed.
func TestClientWritesWithoutSessionWhenRefused(t *testing.T) {
	s := &scriptedKV{refuse: 1}
	c := scriptedClient(t, s)
	if err := c.Put(testCtx(t), "a", []byte("1")); err != nil {
		t.Fatalf("Put when sessions are refused: %v", err)
	}
	if h := s.puts[0]; h.GetClientId() == "" || h.GetSessionId() != 0 {
		t.Fatalf("write had header %+v, want the client ID", h)
	}
	if err := c.Put(testCtx(t), "b", []byte("2")); err != nil {
		t.Fatal(err)
	}
	if s.registers != 0 || s.puts[1].GetClientId() == "" {
		t.Fatalf("client asked for a session again right away (registers=%d, header %+v)", s.registers, s.puts[1])
	}

	c.mu.Lock()
	c.retrySession = time.Now().Add(-time.Second) // the interval has passed
	c.mu.Unlock()
	if err := c.Put(testCtx(t), "c", []byte("3")); err != nil {
		t.Fatal(err)
	}
	if last := s.puts[2]; s.registers != 1 || last.GetSessionId() != 100 {
		t.Fatalf("after the interval: registers=%d, header %+v; want a session", s.registers, last)
	}
}
