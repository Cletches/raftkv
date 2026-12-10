package server

import (
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Cletches/raftkv/internal/kv"
	"github.com/Cletches/raftkv/internal/raft"
)

// join starts a node with Join set, the way raftkv -join does, and returns
// its address. The cluster's own Addrs never list it.
func (c *testCluster) join(id string) string {
	c.t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		c.t.Fatal(err)
	}
	addr := lis.Addr().String()
	dir := filepath.Join(c.t.TempDir(), id)
	n, err := Start(Config{ID: id, Join: true, Addr: addr, DataDir: dir, Listener: lis, WrapTransport: c.wrap, TuneRaft: c.tune, TuneKV: c.tuneKV(id)})
	if err != nil {
		c.t.Fatalf("start %s: %v", id, err)
	}
	c.mu.Lock()
	c.nodes[id] = n
	c.dirs[id] = dir
	c.mu.Unlock()
	c.t.Cleanup(func() { c.stop(id) })
	return addr
}

func (c *testCluster) node(id string) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func membersString(m raft.Membership) string {
	var parts []string
	for _, x := range m {
		role := "voter"
		if !x.Voter {
			role = "non-voter"
		}
		parts = append(parts, x.ID+"@"+x.Addr+"/"+role)
	}
	return strings.Join(parts, " ")
}

// A node started with Join is added over gRPC, catches up from a
// snapshot, and becomes a voter. Then the leader is removed and stopped,
// and a client that knows only one follower still reaches the new leader:
// redirects carry the leader's address.
func TestAddAndRemoveServerOverGRPC(t *testing.T) {
	c := startClusterTuned(t, 3, nil, snapshotEvery(5))
	cl := c.client()
	for i := range 20 {
		if err := cl.Put(ctx(t, 10*time.Second), fmt.Sprintf("k%d", i), []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}

	addr := c.join("n4")
	if got := c.node("n4").Raft.Membership(); len(got) != 0 {
		t.Fatalf("joining node starts with membership %v, want none", got)
	}
	if err := cl.AddServer(ctx(t, 10*time.Second), "n4", addr); err != nil {
		t.Fatalf("AddServer: %v", err)
	}
	members, err := cl.Members(ctx(t, 10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("n1@%s/voter n2@%s/voter n3@%s/voter n4@%s/voter", c.addrs["n1"], c.addrs["n2"], c.addrs["n3"], addr)
	if got := membersString(members); got != want {
		t.Fatalf("Members() = %s\nwant        %s", got, want)
	}
	waitFor(t, 5*time.Second, func() bool { return c.node("n4").KV.Len() == 20 }, "n4 to hold all 20 keys")

	old := c.leader()
	if err := cl.RemoveServer(ctx(t, 10*time.Second), old); err != nil {
		t.Fatalf("RemoveServer(%s): %v", old, err)
	}
	c.stop(old)
	members, err = cl.Members(ctx(t, 10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(members) != 3 {
		t.Fatalf("after removing %s, Members() = %s", old, membersString(members))
	}
	for _, m := range members {
		if m.ID == old {
			t.Fatalf("after removing %s, Members() = %s", old, membersString(members))
		}
	}

	// A client that knows one follower, and not the leader, follows the
	// redirect's address.
	leader := c.leader()
	var follower, followerAddr string
	for _, m := range members {
		if m.ID != leader {
			follower, followerAddr = m.ID, m.Addr
		}
	}
	only := kv.NewClient(map[string]string{follower: followerAddr})
	defer only.Close()
	if v, ok := mustGet(t, only, "k7"); !ok || v != "7" {
		t.Fatalf("Get(k7) through %s = %q, %v", follower, v, ok)
	}
	if err := only.Put(ctx(t, 10*time.Second), "after", []byte("yes")); err != nil {
		t.Fatal(err)
	}
	if v, ok := mustGet(t, cl, "after"); !ok || v != "yes" {
		t.Fatalf("Get(after) = %q, %v", v, ok)
	}
}

// A joined node keeps its membership across a restart.
func TestJoinedNodeRestarts(t *testing.T) {
	c := startCluster(t, 3)
	cl := c.client()
	addr := c.join("n4")
	if err := cl.AddServer(ctx(t, 10*time.Second), "n4", addr); err != nil {
		t.Fatal(err)
	}
	c.stop("n4")
	lis, err := listenAgain(addr)
	if err != nil {
		t.Fatal(err)
	}
	n, err := Start(Config{ID: "n4", Join: true, Addr: addr, DataDir: c.dirs["n4"], Listener: lis})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Stop()
	if got := n.Raft.Membership(); !got.IsVoter("n4") || len(got) != 4 {
		t.Fatalf("after restart n4 has membership %v", got)
	}
}

// Bad requests fail at once instead of being retried until the deadline.
func TestMembershipErrors(t *testing.T) {
	c := startCluster(t, 3)
	cl := c.client()
	start := time.Now()
	err := cl.AddServer(ctx(t, 10*time.Second), "n1", "10.9.9.9:1")
	if err == nil || !strings.Contains(err.Error(), "different address") {
		t.Fatalf("AddServer(existing ID, new address) = %v, want an address conflict", err)
	}
	if err := cl.RemoveServer(ctx(t, 10*time.Second), ""); err == nil {
		t.Fatal("RemoveServer(\"\") succeeded")
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("errors took %v; they should not be retried", d)
	}
}

func listenAgain(addr string) (net.Listener, error) {
	var err error
	for range 50 { // the old socket may take a moment to free
		var lis net.Listener
		if lis, err = net.Listen("tcp", addr); err == nil {
			return lis, nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return nil, err
}

// Leadership moves to a named node over gRPC, and the client follows it.
func TestTransferLeadershipOverGRPC(t *testing.T) {
	c := startCluster(t, 3)
	cl := c.client()
	if err := cl.Put(ctx(t, 10*time.Second), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	old := c.leader()
	target := "n1"
	if old == target {
		target = "n2"
	}
	if err := cl.TransferLeadership(ctx(t, 10*time.Second), target); err != nil {
		t.Fatalf("TransferLeadership(%s): %v", target, err)
	}
	if _, state, _ := c.node(target).Raft.Status(); state != raft.Leader {
		t.Fatalf("%s is %v after the transfer, want leader", target, state)
	}
	if err := cl.Put(ctx(t, 10*time.Second), "k", []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if v, _ := mustGet(t, cl, "k"); v != "v2" {
		t.Fatalf("Get(k) = %q, want v2", v)
	}
	if err := cl.TransferLeadership(ctx(t, 10*time.Second), "nobody"); err == nil {
		t.Fatal("transfer to a non-member succeeded")
	}
}
