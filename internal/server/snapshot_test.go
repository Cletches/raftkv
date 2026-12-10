package server

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Cletches/raftkv/internal/raft"
)

func snapshotEvery(n uint64) func(*raft.Config) {
	return func(cfg *raft.Config) { cfg.SnapshotThreshold = n }
}

// pieceCounter counts the snapshot pieces each node is sent.
type pieceCounter struct {
	raft.Transport
	mu     *sync.Mutex
	pieces map[string]int
}

func (p *pieceCounter) InstallSnapshot(ctx context.Context, peer string, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	if args.Offset > 0 || args.More {
		p.mu.Lock()
		p.pieces[peer]++
		p.mu.Unlock()
	}
	return p.Transport.InstallSnapshot(ctx, peer, args)
}

// A node that was down while the others wrote far past their snapshots
// catches up over gRPC through InstallSnapshot. One value is 6 MiB, so the
// snapshot is larger than the 4 MiB SnapshotChunkSize and goes in pieces,
// written to the follower's disk as they arrive.
func TestLaggingNodeCatchesUpBySnapshot(t *testing.T) {
	var mu sync.Mutex
	pieces := map[string]int{}
	c := startClusterTuned(t, 5, func(_ string, inner raft.Transport) raft.Transport {
		return &pieceCounter{Transport: inner, mu: &mu, pieces: pieces}
	}, snapshotEvery(10))
	cl := c.client()
	if err := cl.Put(ctx(t, 10*time.Second), "first", []byte("1")); err != nil {
		t.Fatal(err)
	}
	leader := c.leader()
	var lagging string
	for _, id := range c.ids() {
		if id != leader {
			lagging = id
			break
		}
	}
	c.stop(lagging)

	big := bytes.Repeat([]byte("x"), 6<<20)
	if err := cl.Put(ctx(t, 20*time.Second), "big", big); err != nil {
		t.Fatal(err)
	}
	for i := range 30 {
		if err := cl.Put(ctx(t, 10*time.Second), fmt.Sprintf("k%d", i), []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	if snap := c.storedSnapshot(c.leader()); snap.Index < 20 {
		t.Fatalf("leader's snapshot is at %d; expected it to compact past what %s holds", snap.Index, lagging)
	}

	c.restart(lagging)
	c.mu.Lock()
	n := c.nodes[lagging]
	c.mu.Unlock()
	waitFor(t, 15*time.Second, func() bool { return n.KV.Len() == 32 },
		"%s to hold all 32 keys (it has %d)", lagging, n.KV.Len())
	if snap := c.storedSnapshot(lagging); len(snap.Data) < len(big) {
		t.Fatalf("%s's snapshot is %d bytes; it should hold the 6 MiB value", lagging, len(snap.Data))
	}
	mu.Lock()
	defer mu.Unlock()
	if pieces[lagging] < 2 {
		t.Fatalf("%s was sent %d snapshot pieces; a 6 MiB snapshot needs at least 2", lagging, pieces[lagging])
	}
}

// Every node restarts from its snapshot plus the log after it, and the
// data and client dedupe state come back intact.
func TestWholeClusterRestartFromSnapshot(t *testing.T) {
	c := startClusterTuned(t, 5, nil, snapshotEvery(10))
	cl := c.client()
	for i := range 25 {
		if err := cl.Put(ctx(t, 10*time.Second), fmt.Sprintf("k%d", i), []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := cl.Delete(ctx(t, 10*time.Second), "k3"); err != nil {
		t.Fatal(err)
	}
	for _, id := range c.ids() {
		if snap := c.storedSnapshot(id); snap.Index == 0 {
			t.Fatalf("node %s has no snapshot after 26 writes with a threshold of 10", id)
		}
		c.stop(id)
	}
	for _, id := range c.ids() {
		c.restart(id)
	}
	for i := range 25 {
		v, ok := mustGet(t, cl, fmt.Sprintf("k%d", i))
		if i == 3 {
			if ok {
				t.Fatalf("deleted key k3 is back after restart: %q", v)
			}
			continue
		}
		if !ok || v != fmt.Sprint(i) {
			t.Fatalf("after restart Get(k%d) = %q, %v", i, v, ok)
		}
	}
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, format string, args ...any) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for "+format, args...)
}

// Values over gRPC's default 4 MiB message size can be written, replicated
// and read back.
func TestLargeValueRoundTrip(t *testing.T) {
	c := startCluster(t, 3)
	cl := c.client()
	big := bytes.Repeat([]byte("y"), 6<<20)
	if err := cl.Put(ctx(t, 20*time.Second), "big", big); err != nil {
		t.Fatal(err)
	}
	v, ok, err := cl.Get(ctx(t, 20*time.Second), "big")
	if err != nil || !ok || !bytes.Equal(v, big) {
		t.Fatalf("Get(big) = %d bytes, %v, %v; want the 6 MiB value", len(v), ok, err)
	}
}

// A large write must not depend on fitting inside the RPC timeout meant
// for heartbeats. With a 15 ms RPC timeout, sending a 6 MiB entry always
// takes longer than that; it has to commit anyway.
func TestLargeEntryOutlastsRPCTimeout(t *testing.T) {
	c := startClusterTuned(t, 3, nil, func(cfg *raft.Config) { cfg.RPCTimeout = 15 * time.Millisecond })
	if err := c.client().Put(ctx(t, 20*time.Second), "big", bytes.Repeat([]byte("z"), 6<<20)); err != nil {
		t.Fatal(err)
	}
}
