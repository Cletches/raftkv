package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	kvv1 "github.com/Cletches/raftkv/gen/kv/v1"
	"github.com/Cletches/raftkv/internal/kv"
)

// waitClusterVersion waits until every running node has applied cluster
// version want.
func (c *testCluster) waitClusterVersion(t *testing.T, want uint32) {
	t.Helper()
	versions := func() map[string]uint32 {
		c.mu.Lock()
		defer c.mu.Unlock()
		out := map[string]uint32{}
		for id, n := range c.nodes {
			out[id] = n.KV.ClusterVersion()
		}
		return out
	}
	waitFor(t, 5*time.Second, func() bool {
		for _, v := range versions() {
			if v != want {
				return false
			}
		}
		return true
	}, "every node at cluster version %d; have %v", want, versions())
}

// registerAtLeader calls RegisterClient on the current leader, retrying
// while leadership moves.
func (c *testCluster) registerAtLeader(t *testing.T) error {
	t.Helper()
	for range 50 {
		resp, err := c.node(c.leader()).KV.RegisterClient(context.Background(), &kvv1.RegisterClientRequest{})
		if err == nil && resp.GetHeader().GetNotLeader() {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		return err
	}
	t.Fatal("no leader would take RegisterClient")
	return nil
}

func wantRefused(t *testing.T, err error, what, mention string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s succeeded; want it refused", what)
	}
	if !strings.Contains(err.Error(), mention) {
		t.Fatalf("%s = %v; want an error naming %q", what, err, mention)
	}
}

// A new cluster starts at version 0. The first session raises it to 1,
// since every member runs v1.7, and every node applies the raise.
func TestFirstSessionRaisesClusterVersion(t *testing.T) {
	c := startCluster(t, 3)
	c.leader()
	c.waitClusterVersion(t, 0)
	if err := c.client().Put(ctx(t, 10*time.Second), "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	c.waitClusterVersion(t, kv.NodeVersion)

	info, err := c.client().ClusterInfo(ctx(t, 10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if info.Version != kv.NodeVersion || len(info.Members) != 3 {
		t.Fatalf("ClusterInfo = %+v, want version %d and 3 members", info, kv.NodeVersion)
	}
	for _, m := range info.Members {
		if !m.VersionKnown || m.Version != kv.NodeVersion {
			t.Fatalf("member %s: version %d known=%v, want %d", m.ID, m.Version, m.VersionKnown, kv.NodeVersion)
		}
	}
}

// While one member runs an older binary, sessions stay off: clients
// write with their client IDs instead. Upgrading that member turns them on.
func TestOldMemberBlocksSessions(t *testing.T) {
	c := newTestCluster(t, nil, nil)
	c.versions["n3"] = 0
	c.launch(3)

	cl := c.client()
	if err := cl.Put(ctx(t, 10*time.Second), "a", []byte("1")); err != nil {
		t.Fatalf("Put with an old member: %v", err)
	}
	if v, _ := mustGet(t, cl, "a"); v != "1" {
		t.Fatalf("a = %q, want 1", v)
	}
	err := c.registerAtLeader(t)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("RegisterClient with an old member = %v, want FailedPrecondition", err)
	}
	wantRefused(t, err, "RegisterClient", "n3")
	c.waitClusterVersion(t, 0)

	// Upgrade n3.
	c.stop("n3")
	c.mu.Lock()
	delete(c.versions, "n3")
	c.mu.Unlock()
	c.restart("n3")
	waitFor(t, 10*time.Second, func() bool { return c.registerAtLeader(t) == nil },
		"RegisterClient to succeed once n3 is upgraded")
	c.waitClusterVersion(t, kv.NodeVersion)
}

// While one member runs an older binary, servers can't be added. The old
// member can still be removed, and then adding works.
func TestOldMemberBlocksMembershipChanges(t *testing.T) {
	c := newTestCluster(t, nil, nil)
	c.versions["n3"] = 0
	c.launch(3)
	addr := c.join("n4")
	cl := c.client()

	err := cl.AddServer(ctx(t, 10*time.Second), "n4", addr)
	wantRefused(t, err, "AddServer with an old member", "n3")

	if err := cl.RemoveServer(ctx(t, 10*time.Second), "n3"); err != nil {
		t.Fatalf("RemoveServer(old member): %v", err)
	}
	c.stop("n3")
	if err := cl.AddServer(ctx(t, 15*time.Second), "n4", addr); err != nil {
		t.Fatalf("AddServer once the old member is gone: %v", err)
	}
	c.waitClusterVersion(t, kv.NodeVersion)
}

// Once the cluster version is 1, a server older than that can't join: it
// would apply entries it doesn't understand.
func TestNewServerMustRunClusterVersion(t *testing.T) {
	c := startCluster(t, 3)
	cl := c.client()
	if err := cl.Put(ctx(t, 10*time.Second), "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	c.waitClusterVersion(t, kv.NodeVersion)

	c.versions["n4"] = 0
	addr := c.join("n4")
	err := cl.AddServer(ctx(t, 10*time.Second), "n4", addr)
	wantRefused(t, err, "AddServer(old server)", "n4 runs version 0")
	m, err := cl.Members(ctx(t, 10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(m) != 3 {
		t.Fatalf("members = %s, want the 3 founders", membersString(m))
	}
}

// A member that is down when sessions are first wanted holds them back:
// its version can't be confirmed. Once raised, the cluster version stays,
// so a member going down later changes nothing.
func TestDownMemberBlocksOnlyBeforeRaise(t *testing.T) {
	c := startCluster(t, 3)
	leader := c.leader()
	down := "n1"
	if down == leader {
		down = "n2"
	}
	c.stop(down)

	err := c.registerAtLeader(t)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("RegisterClient with %s down = %v, want FailedPrecondition", down, err)
	}
	wantRefused(t, err, "RegisterClient", down+" didn't answer")
	if err := c.client().Put(ctx(t, 10*time.Second), "a", []byte("1")); err != nil {
		t.Fatalf("Put with a member down: %v", err)
	}

	c.restart(down)
	waitFor(t, 10*time.Second, func() bool { return c.registerAtLeader(t) == nil },
		"RegisterClient to succeed once %s is back", down)
	c.waitClusterVersion(t, kv.NodeVersion)

	c.stop(down)
	if err := c.registerAtLeader(t); err != nil {
		t.Fatalf("RegisterClient with %s down after the raise: %v", down, err)
	}
}
