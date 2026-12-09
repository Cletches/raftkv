package server

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	kvv1 "github.com/Cletches/raftkv/gen/kv/v1"
	"github.com/Cletches/raftkv/internal/raft"
)

// Reads are served with ReadIndex, so they add nothing to the log.
func TestGetDoesNotWriteToLog(t *testing.T) {
	c := startCluster(t, 5)
	cl := c.client()
	if err := cl.Put(ctx(t, 10*time.Second), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	leader := c.leader()
	c.mu.Lock()
	n := c.nodes[leader]
	c.mu.Unlock()
	before := n.Raft.CommitIndex()

	for range 20 {
		if v, ok := mustGet(t, cl, "k"); !ok || v != "v" {
			t.Fatalf("Get(k) = %q, %v; want \"v\", true", v, ok)
		}
	}
	if after := n.Raft.CommitIndex(); after != before {
		t.Fatalf("commit index moved from %d to %d across 20 reads; reads should not be logged", before, after)
	}
}

// The stale-read case ReadIndex exists for. The old leader is cut off from
// its peers, the others elect a new leader and overwrite the key, and the
// old leader's own map still holds the old value. Asked directly, it must
// refuse to answer rather than return that old value. Check-quorum is off,
// so the old leader still believes it leads and only ReadIndex stands
// between it and a stale answer.
func TestCutOffLeaderDoesNotServeStaleRead(t *testing.T) {
	fault := &netFault{isolated: map[string]bool{}}
	c := startClusterTuned(t, 5, func(id string, inner raft.Transport) raft.Transport {
		return &faultTransport{from: id, inner: inner, f: fault}
	}, func(cfg *raft.Config) { cfg.DisableCheckQuorum = true })
	cl := c.client()
	if err := cl.Put(ctx(t, 10*time.Second), "k", []byte("old")); err != nil {
		t.Fatal(err)
	}
	old := c.leader()
	c.mu.Lock()
	oldNode := c.nodes[old]
	c.mu.Unlock()

	fault.isolate(old, true)
	if err := cl.Put(ctx(t, 15*time.Second), "k", []byte("new")); err != nil {
		t.Fatal(err)
	}
	if _, state, _ := oldNode.Raft.Status(); state != raft.Leader {
		t.Fatalf("old leader %s is %s; with check-quorum off and no way to hear a newer term it should still lead", old, state)
	}

	resp, err := oldNode.KV.Get(context.Background(), &kvv1.GetRequest{
		Header: &kvv1.RequestHeader{ClientId: "test", Seq: 1},
		Key:    "k",
	})
	switch {
	case err == nil && resp.GetHeader().GetNotLeader():
		// Also safe: it learned it lost leadership.
	case err == nil:
		t.Fatalf("cut-off leader %s served a read: found=%v value=%q (the cluster now holds \"new\")",
			old, resp.GetFound(), resp.GetValue())
	case status.Code(err) != codes.Unavailable:
		t.Fatalf("Get on cut-off leader: %v, want Unavailable", err)
	}

	if v, ok := mustGet(t, cl, "k"); !ok || v != "new" {
		t.Fatalf("Get(k) from the cluster = %q, %v; want \"new\", true", v, ok)
	}
}

// With check-quorum on (the default), a cut-off leader steps down by
// itself, so a client that asks it is told to go elsewhere within about
// ElectionTimeoutMax instead of waiting out ReadIndex's timeout.
func TestCutOffLeaderSaysNotLeader(t *testing.T) {
	fault := &netFault{isolated: map[string]bool{}}
	c := startClusterWith(t, 5, func(id string, inner raft.Transport) raft.Transport {
		return &faultTransport{from: id, inner: inner, f: fault}
	})
	if err := c.client().Put(ctx(t, 10*time.Second), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	old := c.leader()
	c.mu.Lock()
	oldNode := c.nodes[old]
	c.mu.Unlock()

	fault.isolate(old, true)
	deadline := time.Now().Add(2 * time.Second)
	for {
		resp, err := oldNode.KV.Get(context.Background(), &kvv1.GetRequest{
			Header: &kvv1.RequestHeader{ClientId: "test", Seq: 1},
			Key:    "k",
		})
		if err == nil && resp.GetHeader().GetNotLeader() {
			return
		}
		if err == nil {
			t.Fatalf("cut-off leader %s served a read: found=%v value=%q", old, resp.GetFound(), resp.GetValue())
		}
		if time.Now().After(deadline) {
			t.Fatalf("cut-off leader %s still not answering NotLeader after 2s: %v", old, err)
		}
	}
}
