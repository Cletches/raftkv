package raft

import (
	"math/rand"
	"testing"
	"time"
)

// A reliable 5-node cluster elects one leader and then keeps it: with
// heartbeats flowing, nobody should time out and start a new term.
func TestInitialElection(t *testing.T) {
	c := newCluster(t, 5, 1)

	leader := c.checkOneLeader()
	term := c.term(leader)
	if term < 1 {
		t.Fatalf("leader %s has term %d, want >= 1", leader, term)
	}

	time.Sleep(2 * DefaultElectionTimeoutMax)
	for _, id := range c.ids {
		if got := c.term(id); got != term {
			t.Errorf("node %s is in term %d, want %d (no elections while the leader is healthy)", id, got, term)
		}
	}
	if again := c.checkOneLeader(); again != leader {
		t.Errorf("leader changed from %s to %s on a healthy network", leader, again)
	}
	for _, id := range c.ids {
		if _, _, known := c.node(id).Status(); known != leader {
			t.Errorf("node %s thinks the leader is %q, want %q", id, known, leader)
		}
	}
}

// When the leader is cut off, the other four elect a new one. When the old
// leader comes back it sees the higher term and steps down.
func TestReElectionAfterLeaderDisconnect(t *testing.T) {
	c := newCluster(t, 5, 2)

	old := c.checkOneLeader()
	oldTerm := c.term(old)
	c.disconnect(old)

	next := c.checkOneLeader()
	if next == old {
		t.Fatalf("disconnected leader %s is still the leader", old)
	}
	if got := c.term(next); got <= oldTerm {
		t.Fatalf("new leader %s has term %d, want > %d", next, got, oldTerm)
	}

	c.connect(old)
	c.checkOneLeader()
	waitFor(t, time.Second, func() bool {
		_, state, _ := c.node(old).Status()
		return state == Follower
	}, "old leader %s to step down after reconnecting", old)
}

// Without a majority nobody can win. Once a majority is back, a leader
// is elected.
func TestNoLeaderWithoutQuorum(t *testing.T) {
	c := newCluster(t, 5, 3)

	leader := c.checkOneLeader()
	var down []string
	down = append(down, leader)
	for _, id := range c.ids {
		if len(down) == 3 {
			break
		}
		if id != leader {
			down = append(down, id)
		}
	}
	for _, id := range down {
		c.disconnect(id)
	}

	// Several election timeouts pass; the two remaining nodes keep trying
	// and keep failing.
	time.Sleep(4 * DefaultElectionTimeoutMax)
	c.checkNoLeader()

	c.connect(down[1])
	c.checkOneLeader()
}

// A node that crashes and restarts keeps its term and vote, and the cluster
// still has one leader afterwards.
func TestRestartKeepsTermAndRejoins(t *testing.T) {
	c := newCluster(t, 5, 4)

	leader := c.checkOneLeader()
	var follower string
	for _, id := range c.ids {
		if id != leader {
			follower = id
			break
		}
	}
	termBefore := c.term(follower)

	c.restart(follower)
	if got := c.term(follower); got < termBefore {
		t.Fatalf("restarted node %s is in term %d, had %d before the crash", follower, got, termBefore)
	}

	c.restart(leader)
	c.checkOneLeader()
}

// Election Safety under message loss, delay, and repeated partitions. The
// cluster's watcher fails the test if two nodes ever lead the same term.
func TestElectionSafetyUnderChaos(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	c := newCluster(t, 5, 5)
	c.net.setUnreliable(0.1, 20*time.Millisecond)
	rng := rand.New(rand.NewSource(5))

	for range 20 {
		// Cut off up to two nodes, which always leaves a majority.
		var cut []string
		for _, i := range rng.Perm(len(c.ids))[:rng.Intn(3)] {
			cut = append(cut, c.ids[i])
			c.disconnect(c.ids[i])
		}
		time.Sleep(time.Duration(100+rng.Intn(300)) * time.Millisecond)
		for _, id := range cut {
			c.connect(id)
		}
	}

	c.net.setUnreliable(0, 0)
	c.checkOneLeader()
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, format string, args ...any) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for "+format, args...)
}
