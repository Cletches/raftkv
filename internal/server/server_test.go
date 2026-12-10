package server

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Cletches/raftkv/internal/kv"
	"github.com/Cletches/raftkv/internal/raft"
	"github.com/Cletches/raftkv/internal/storage"
)

type testCluster struct {
	t     testing.TB
	addrs map[string]string
	dirs  map[string]string
	wrap  func(id string, t raft.Transport) raft.Transport
	tune  func(*raft.Config)
	// sessionTTL is every node's Config.SessionTTL.
	sessionTTL time.Duration
	// versions overrides the node version a node reports, to stand in
	// for an older binary. Set it before the node starts.
	versions map[string]uint32

	mu    sync.Mutex
	nodes map[string]*Node
}

func startCluster(t testing.TB, size int) *testCluster {
	t.Helper()
	return startClusterWith(t, size, nil)
}

func startClusterWith(t testing.TB, size int, wrap func(string, raft.Transport) raft.Transport) *testCluster {
	t.Helper()
	return startClusterTuned(t, size, wrap, nil)
}

// startClusterTuned is startClusterWith plus a hook that adjusts every
// node's Raft config.
func startClusterTuned(t testing.TB, size int, wrap func(string, raft.Transport) raft.Transport, tune func(*raft.Config)) *testCluster {
	t.Helper()
	return startClusterSessions(t, size, wrap, tune, 0)
}

// startClusterSessions is startClusterTuned plus a session TTL for every
// node (0 means the default).
func startClusterSessions(t testing.TB, size int, wrap func(string, raft.Transport) raft.Transport, tune func(*raft.Config), ttl time.Duration) *testCluster {
	t.Helper()
	c := newTestCluster(t, wrap, tune)
	c.sessionTTL = ttl
	c.launch(size)
	return c
}

// newTestCluster returns a cluster with no nodes; launch starts them.
func newTestCluster(t testing.TB, wrap func(string, raft.Transport) raft.Transport, tune func(*raft.Config)) *testCluster {
	return &testCluster{t: t, addrs: map[string]string{}, dirs: map[string]string{}, nodes: map[string]*Node{}, versions: map[string]uint32{}, wrap: wrap, tune: tune}
}

// launch starts size founding nodes, n1 to n<size>.
func (c *testCluster) launch(size int) {
	t := c.t
	t.Helper()
	listeners := map[string]net.Listener{}
	for i := range size {
		id := fmt.Sprintf("n%d", i+1)
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[id] = lis
		c.addrs[id] = lis.Addr().String()
		c.dirs[id] = filepath.Join(t.TempDir(), id)
	}
	for id, lis := range listeners {
		c.start(id, lis)
	}
	t.Cleanup(func() {
		for _, id := range c.ids() {
			c.stop(id)
		}
	})
}

// tuneKV is every node's Config.TuneKV.
func (c *testCluster) tuneKV(id string) func(*kv.Server) {
	return func(s *kv.Server) {
		c.mu.Lock()
		defer c.mu.Unlock()
		if v, ok := c.versions[id]; ok {
			s.Version = v
		}
	}
}

func (c *testCluster) ids() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for id := range c.addrs {
		out = append(out, id)
	}
	return out
}

func (c *testCluster) start(id string, lis net.Listener) {
	c.t.Helper()
	n, err := Start(Config{ID: id, Addrs: c.addrs, DataDir: c.dirs[id], Listener: lis, WrapTransport: c.wrap, TuneRaft: c.tune, SessionTTL: c.sessionTTL, TuneKV: c.tuneKV(id)})
	if err != nil {
		c.t.Fatalf("start %s: %v", id, err)
	}
	c.mu.Lock()
	c.nodes[id] = n
	c.mu.Unlock()
}

// restart brings a stopped node back on the same address and data dir.
func (c *testCluster) restart(id string) {
	c.t.Helper()
	var lis net.Listener
	var err error
	for range 50 { // the old socket may take a moment to free
		if lis, err = net.Listen("tcp", c.addrs[id]); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		c.t.Fatalf("relisten %s: %v", id, err)
	}
	c.start(id, lis)
}

// storedSnapshot reads the snapshot file in a node's data directory.
func (c *testCluster) storedSnapshot(id string) raft.Snapshot {
	c.t.Helper()
	snap, err := storage.NewFileSnapshotStore(filepath.Join(c.dirs[id], "raft.snapshot")).LoadSnapshot()
	if err != nil {
		c.t.Fatalf("read %s's snapshot: %v", id, err)
	}
	return snap
}

func (c *testCluster) stop(id string) {
	c.mu.Lock()
	n := c.nodes[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	if n != nil {
		if err := n.Stop(); err != nil {
			c.t.Errorf("stop %s: %v", id, err)
		}
	}
}

func (c *testCluster) leader() string {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		for id, n := range c.nodes {
			if _, state, _ := n.Raft.Status(); state == raft.Leader {
				c.mu.Unlock()
				return id
			}
		}
		c.mu.Unlock()
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader within 5s")
	return ""
}

func (c *testCluster) client() *kv.Client {
	cl := kv.NewClient(c.addrs)
	c.t.Cleanup(func() { cl.Close() })
	return cl
}

func ctx(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func mustGet(t *testing.T, cl *kv.Client, key string) (string, bool) {
	t.Helper()
	v, ok, err := cl.Get(ctx(t, 10*time.Second), key)
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	return string(v), ok
}

func TestPutGetDelete(t *testing.T) {
	c := startCluster(t, 5)
	cl := c.client()

	if _, ok := mustGet(t, cl, "x"); ok {
		t.Fatal("missing key reported as found")
	}
	if err := cl.Put(ctx(t, 10*time.Second), "x", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if v, ok := mustGet(t, cl, "x"); !ok || v != "1" {
		t.Fatalf("Get(x) = %q, %v; want \"1\", true", v, ok)
	}
	if err := cl.Delete(ctx(t, 10*time.Second), "x"); err != nil {
		t.Fatal(err)
	}
	if _, ok := mustGet(t, cl, "x"); ok {
		t.Fatal("deleted key still found")
	}
}

// A follower answers with the leader's ID, and the client follows it.
func TestClientFindsLeaderFromAnyNode(t *testing.T) {
	c := startCluster(t, 5)
	leader := c.leader()
	for _, id := range c.ids() {
		if id == leader {
			continue
		}
		cl := kv.NewClient(map[string]string{id: c.addrs[id], leader: c.addrs[leader]})
		defer cl.Close()
		if err := cl.Put(ctx(t, 10*time.Second), "from-"+id, []byte("ok")); err != nil {
			t.Fatalf("Put via follower %s: %v", id, err)
		}
	}
}

// Writes keep succeeding while the leader is killed and later restarted.
// Every acknowledged write must be readable afterwards, and the restarted
// node must rebuild the same state from its log.
func TestLeaderCrashDuringWrites(t *testing.T) {
	c := startCluster(t, 5)
	cl := c.client()

	const n = 60
	var killed string
	for i := range n {
		if i == n/3 {
			killed = c.leader()
			c.stop(killed)
		}
		if i == 2*n/3 {
			c.restart(killed)
		}
		key := fmt.Sprintf("k%d", i%10)
		if err := cl.Put(ctx(t, 15*time.Second), key, []byte(fmt.Sprint(i))); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	for k := range 10 {
		key := fmt.Sprintf("k%d", k)
		want := fmt.Sprint(n - 10 + k)
		if v, ok := mustGet(t, cl, key); !ok || v != want {
			t.Fatalf("Get(%s) = %q, %v; want %q (last acknowledged write)", key, v, ok, want)
		}
	}

	// The restarted node has re-applied the log and holds the same keys.
	deadline := time.Now().Add(5 * time.Second)
	for {
		c.mu.Lock()
		node := c.nodes[killed]
		c.mu.Unlock()
		if got := node.KV.Len(); got == 10 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("restarted node %s has %d keys, want 10", killed, node.KV.Len())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Stopping every node and starting them again from disk loses nothing.
func TestWholeClusterRestart(t *testing.T) {
	c := startCluster(t, 5)
	cl := c.client()
	for i := range 5 {
		if err := cl.Put(ctx(t, 10*time.Second), fmt.Sprintf("k%d", i), []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range c.ids() {
		c.stop(id)
	}
	for _, id := range c.ids() {
		c.restart(id)
	}
	for i := range 5 {
		if v, ok := mustGet(t, cl, fmt.Sprintf("k%d", i)); !ok || v != fmt.Sprint(i) {
			t.Fatalf("after restart Get(k%d) = %q, %v", i, v, ok)
		}
	}
}

// With 3 of 5 nodes down there is no quorum: a write must fail rather than
// report success, and it must succeed once a majority is back.
func TestNoAckWithoutQuorum(t *testing.T) {
	c := startCluster(t, 5)
	cl := c.client()
	if err := cl.Put(ctx(t, 10*time.Second), "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	ids := c.ids()
	down := ids[:3]
	for _, id := range down {
		c.stop(id)
	}
	if err := cl.Put(ctx(t, 2*time.Second), "a", []byte("2")); err == nil {
		t.Fatal("Put reported success with only 2 of 5 nodes up")
	}
	c.restart(down[0])
	if v, ok := mustGet(t, cl, "a"); !ok || (v != "1" && v != "2") {
		t.Fatalf("Get(a) = %q, %v", v, ok)
	}
}
