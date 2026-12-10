package server

import (
	"context"
	"testing"
	"time"

	kvv1 "github.com/Cletches/raftkv/gen/kv/v1"
)

// sessionCounts reports every running node's session table size.
func (c *testCluster) sessionCounts() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[string]int{}
	for id, n := range c.nodes {
		out[id] = n.KV.Sessions()
	}
	return out
}

// waitSessions waits until every node holds exactly want sessions.
func (c *testCluster) waitSessions(t *testing.T, want int) {
	t.Helper()
	waitFor(t, 5*time.Second, func() bool {
		for _, n := range c.sessionCounts() {
			if n != want {
				return false
			}
		}
		return true
	}, "every node to hold %d sessions; have %v", want, c.sessionCounts())
}

// An idle session is dropped from every replica once the TTL passes, and
// a client whose session expired gets a new one without the caller
// noticing.
func TestSessionsExpireClusterWide(t *testing.T) {
	// Long enough that the two clients' first writes land well within it,
	// even on a loaded CI machine: each opens its session through the log
	// first, and the first one also raises the cluster version.
	const ttl = time.Second
	c := startClusterSessions(t, 3, nil, nil, ttl)

	idle := c.client()
	if err := idle.Put(ctx(t, 10*time.Second), "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	idleUsed := time.Now()
	busy := c.client()
	if err := busy.Put(ctx(t, 10*time.Second), "b", []byte("1")); err != nil {
		t.Fatal(err)
	}
	c.waitSessions(t, 2)

	// Expiry rides on writes, so keep one client writing until the idle
	// session is gone everywhere.
	waitFor(t, 10*ttl, func() bool {
		if err := busy.Put(ctx(t, 10*time.Second), "b", []byte("2")); err != nil {
			t.Fatal(err)
		}
		for _, n := range c.sessionCounts() {
			if n != 1 {
				return false
			}
		}
		return true
	}, "the idle session to expire on every node; have %v", c.sessionCounts())
	if since := time.Since(idleUsed); since < ttl {
		t.Fatalf("the idle session expired %v after its last use, before the %v TTL", since, ttl)
	}

	// The idle client's next write renews its session transparently.
	if err := idle.Put(ctx(t, 10*time.Second), "a", []byte("2")); err != nil {
		t.Fatalf("Put after expiry: %v", err)
	}
	if v, _ := mustGet(t, idle, "a"); v != "2" {
		t.Fatalf("a = %q, want 2", v)
	}
	c.waitSessions(t, 2)
}

// A negative TTL turns expiry off.
func TestSessionExpiryOff(t *testing.T) {
	c := startClusterSessions(t, 3, nil, nil, -1)
	idle := c.client()
	if err := idle.Put(ctx(t, 10*time.Second), "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	busy := c.client()
	for range 20 {
		if err := busy.Put(ctx(t, 10*time.Second), "b", []byte("1")); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.waitSessions(t, 2)
}

// Clients from before sessions identify themselves with client_id alone.
// They still work, and a retry with the same seq is still deduplicated.
func TestLegacyClientIDWrites(t *testing.T) {
	c := startCluster(t, 3)
	if err := c.client().Put(ctx(t, 10*time.Second), "warm", []byte("up")); err != nil {
		t.Fatal(err)
	}
	leader := c.node(c.leader())

	put := func(seq uint64, v string) {
		t.Helper()
		resp, err := leader.KV.Put(context.Background(), &kvv1.PutRequest{
			Header: &kvv1.RequestHeader{ClientId: "old-client", Seq: seq},
			Key:    "k",
			Value:  []byte(v),
		})
		if err != nil {
			t.Fatalf("legacy Put seq %d: %v", seq, err)
		}
		if h := resp.GetHeader(); h.GetNotLeader() || h.GetSessionExpired() {
			t.Fatalf("legacy Put seq %d: header %v", seq, h)
		}
	}
	put(1, "first")
	put(1, "retry") // same seq: a duplicate, not applied again
	if v, _ := mustGet(t, c.client(), "k"); v != "first" {
		t.Fatalf("k = %q after duplicate, want first", v)
	}
	put(2, "second")
	if v, _ := mustGet(t, c.client(), "k"); v != "second" {
		t.Fatalf("k = %q, want second", v)
	}
}

// A write that names a session the cluster never opened is refused, not
// applied.
func TestUnknownSessionWriteRefused(t *testing.T) {
	c := startCluster(t, 3)
	if err := c.client().Put(ctx(t, 10*time.Second), "warm", []byte("up")); err != nil {
		t.Fatal(err)
	}
	leader := c.node(c.leader())
	resp, err := leader.KV.Put(context.Background(), &kvv1.PutRequest{
		Header: &kvv1.RequestHeader{SessionId: 999999, Seq: 1},
		Key:    "k",
		Value:  []byte("v"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !resp.GetHeader().GetSessionExpired() {
		t.Fatalf("header %v, want session_expired", resp.GetHeader())
	}
	if _, ok := mustGet(t, c.client(), "k"); ok {
		t.Fatal("write under an unknown session was applied")
	}
}
