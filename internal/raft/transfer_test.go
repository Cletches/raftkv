package raft

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

// slowElections stretches the election timeout to 1-2 s. A leader change
// that takes well under a second then can only be a handover: an ordinary
// election would wait out the timeout first.
func slowElections(cfg *Config) {
	cfg.ElectionTimeoutMin = time.Second
	cfg.ElectionTimeoutMax = 2 * time.Second
}

func TestTransferLeadership(t *testing.T) {
	c := newClusterWith(t, 5, 1, slowElections)
	c.propose("x", 5*time.Second)
	old := c.checkOneLeader()
	term := c.term(old)
	target := c.without(old)[0]

	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.node(old).TransferLeadership(ctx, target); err != nil {
		t.Fatalf("TransferLeadership(%s): %v", target, err)
	}
	// PreVote is on and every follower heard from the leader moments ago,
	// so only an election that skips PreVote can win this fast.
	if took := time.Since(start); took > 500*time.Millisecond {
		t.Fatalf("transfer took %v; a handover should take about one round trip", took)
	}
	if l := c.checkOneLeader(); l != target {
		t.Fatalf("leader is %s, want %s", l, target)
	}
	if got := c.term(target); got != term+1 {
		t.Fatalf("new leader's term is %d, want %d", got, term+1)
	}
	c.propose("after", 5*time.Second)
	// Naming the current leader is a no-op success.
	if err := c.node(target).TransferLeadership(ctx, target); err != nil {
		t.Fatalf("transfer to the current leader: %v", err)
	}
}

// With no target named, leadership goes to a follower that has the whole
// log, never to one that has fallen behind.
func TestTransferPicksUpToDateFollower(t *testing.T) {
	c := newCluster(t, 5, 2)
	c.propose("x", 2*time.Second)
	old := c.checkOneLeader()
	behind := c.without(old)[0]
	c.disconnect(behind)
	for i := range 5 {
		c.propose(fmt.Sprintf("y%d", i), 2*time.Second)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.node(old).TransferLeadership(ctx, ""); err != nil {
		t.Fatalf("TransferLeadership(\"\"): %v", err)
	}
	if l := c.checkOneLeader(); l == old || l == behind {
		t.Fatalf("leader is %s; want a caught-up follower, not %s (old leader) or %s (behind)", l, old, behind)
	}
}

// A target that is behind is caught up first, then takes over.
func TestTransferCatchesTargetUp(t *testing.T) {
	c := newCluster(t, 3, 3)
	c.propose("x", 2*time.Second)
	old := c.checkOneLeader()
	target := c.without(old)[0]
	c.disconnect(target)
	for i := range 5 {
		c.propose(fmt.Sprintf("y%d", i), 2*time.Second)
	}
	c.connect(target)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.node(old).TransferLeadership(ctx, target); err != nil {
		t.Fatalf("TransferLeadership(%s): %v", target, err)
	}
	if l := c.checkOneLeader(); l != target {
		t.Fatalf("leader is %s, want %s", l, target)
	}
	c.propose("after", 2*time.Second) // waits for every node, so nothing was lost
}

// While a transfer runs the leader accepts no new entries. If the target
// never takes over, the transfer gives up after ElectionTimeoutMax and the
// leader carries on.
func TestTransferTimesOut(t *testing.T) {
	c := newCluster(t, 5, 4)
	c.propose("x", 2*time.Second)
	leader := c.checkOneLeader()
	term := c.term(leader)
	target := c.without(leader)[0]
	c.disconnect(target)

	done := make(chan error, 1)
	start := time.Now()
	go func() { done <- c.node(leader).TransferLeadership(context.Background(), target) }()
	time.Sleep(50 * time.Millisecond)

	n := c.node(leader)
	if _, _, _, err := n.Propose([]byte("during")); !errors.Is(err, ErrTransferInProgress) {
		t.Fatalf("Propose during a transfer: %v, want ErrTransferInProgress", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := n.RemoveServer(ctx, target); !errors.Is(err, ErrTransferInProgress) {
		t.Fatalf("RemoveServer during a transfer: %v, want ErrTransferInProgress", err)
	}
	if err := n.TransferLeadership(ctx, c.without(leader)[1]); !errors.Is(err, ErrTransferInProgress) {
		t.Fatalf("second transfer: %v, want ErrTransferInProgress", err)
	}
	if _, err := n.ReadIndex(ctx); err != nil {
		t.Fatalf("ReadIndex during a transfer: %v", err)
	}

	if err := <-done; !errors.Is(err, ErrTransferFailed) {
		t.Fatalf("transfer to an unreachable node = %v, want ErrTransferFailed", err)
	}
	if took := time.Since(start); took > 2*DefaultElectionTimeoutMax {
		t.Fatalf("transfer took %v to give up, want about %v", took, DefaultElectionTimeoutMax)
	}
	if l := c.checkOneLeader(); l != leader || c.term(l) != term {
		t.Fatalf("leader is %s in term %d, want %s still in term %d", l, c.term(l), leader, term)
	}
	c.connect(target)
	c.propose("after", 2*time.Second)
}

func TestTransferRejected(t *testing.T) {
	c := newCluster(t, 3, 5)
	c.propose("x", 2*time.Second)
	leader := c.checkOneLeader()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	follower := c.without(leader)[0]
	if err := c.node(follower).TransferLeadership(ctx, leader); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("transfer on a follower = %v, want ErrNotLeader", err)
	}
	if err := c.node(leader).TransferLeadership(ctx, "nobody"); !errors.Is(err, ErrNotVoter) {
		t.Fatalf("transfer to a non-member = %v, want ErrNotVoter", err)
	}
	if l := c.checkOneLeader(); l != leader {
		t.Fatalf("leader changed to %s after rejected transfers", l)
	}
}

// A leader that removes itself hands over to an up-to-date voter as it
// steps down, so the cluster doesn't wait out an election timeout.
func TestRemovedLeaderHandsOver(t *testing.T) {
	c := newClusterWith(t, 3, 6, slowElections)
	c.propose("x", 5*time.Second)
	old := c.checkOneLeader()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.node(old).RemoveServer(ctx, old); err != nil {
		t.Fatalf("leader %s removing itself: %v", old, err)
	}
	c.retire(old)
	start := time.Now()
	for {
		if l := c.currentLeader(); l != "" && l != old {
			break
		}
		if time.Since(start) > 500*time.Millisecond {
			t.Fatalf("no new leader %v after the old one left; the election timeout is 1-2 s, so it was not handed over", time.Since(start))
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.propose("after", 5*time.Second)
}

// Only a voter may take over: a node outside the configuration ignores
// TimeoutNow, beyond adopting the sender's term.
func TestNonVoterIgnoresTimeoutNow(t *testing.T) {
	n, err := NewNode(Config{ID: "d", Transport: noTransport{}, Stable: &memStable{}, Log: &memLog{}, Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Stop()
	if _, err := n.HandleTimeoutNow(&TimeoutNowArgs{Term: 3, LeaderID: "a"}); err != nil {
		t.Fatal(err)
	}
	if term, state, _ := n.Status(); term != 3 || state != Follower {
		t.Fatalf("after TimeoutNow: term %d, %v; want term 3, follower", term, state)
	}
}
