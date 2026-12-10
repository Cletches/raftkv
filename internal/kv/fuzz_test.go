package kv

import (
	"bytes"
	"testing"

	kvv1 "github.com/Cletches/raftkv/gen/kv/v1"
	"github.com/Cletches/raftkv/internal/raft"
)

// A snapshot arrives over the network or from disk. Decoding any bytes must
// not panic, and a state machine that decodes must encode back to the same
// bytes it would produce for that state.
func FuzzRestoreStateMachine(f *testing.F) {
	sm := NewStateMachine()
	sm.Apply(0, put("c1", 1, "a", "1"))
	sm.Apply(0, put("c2", 4, "b", ""))
	sm.Apply(7, register(100))
	sm.Apply(8, sput(7, 1, 150, "c", "3"))
	sm.Apply(9, setVersion(1))
	seed, err := sm.Snapshot()
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		sm, err := RestoreStateMachine(data)
		if err != nil {
			return
		}
		b, err := sm.Snapshot()
		if err != nil {
			t.Fatalf("snapshot of a restored state machine: %v", err)
		}
		again, err := RestoreStateMachine(b)
		if err != nil {
			t.Fatalf("restore of our own snapshot: %v", err)
		}
		b2, err := again.Snapshot()
		if err != nil || !bytes.Equal(b, b2) {
			t.Fatal("snapshot, restore, snapshot changed the bytes")
		}
	})
}

// Every node applies the same committed bytes, whatever they are. Apply
// must never panic on them, or one bad entry would crash every node.
func FuzzApplyEntry(f *testing.F) {
	expiring := sput(1, 1, 500, "k", "v")
	expiring.ExpireBeforeMs = 400
	for _, cmd := range []*kvv1.Command{put("c", 1, "k", "v"), del("c", 2, "k"), get("c", 3, "k"), register(100), sput(1, 1, 200, "k", "v"), expiring, setVersion(1)} {
		b, err := encodeCommand(cmd)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		s := NewServer()
		s.Apply(raft.LogEntry{Index: 1, Term: 1, Command: data})
		s.Apply(raft.LogEntry{Index: 2, Term: 1, Command: data}) // a duplicate too
		// Whatever was applied, a snapshot must capture all of it.
		b, err := s.TakeSnapshot()
		if err != nil {
			t.Fatalf("snapshot: %v", err)
		}
		again, err := RestoreStateMachine(b)
		if err != nil {
			t.Fatalf("restore of our own snapshot: %v", err)
		}
		if again.Sessions() != s.Sessions() || again.Len() != s.Len() || again.Version() != s.ClusterVersion() {
			t.Fatalf("restore changed sizes: sessions %d -> %d, keys %d -> %d", s.Sessions(), again.Sessions(), s.Len(), again.Len())
		}
	})
}
