package raft

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A follower can't serve reads: only the leader knows the commit index is
// current.
func TestReadIndexOnFollowerIsNotLeader(t *testing.T) {
	c := newCluster(t, 5, 21)
	leader := c.checkOneLeader()
	follower := c.without(leader)[0]

	if _, err := c.node(follower).ReadIndex(context.Background()); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("ReadIndex on follower %s: err = %v, want ErrNotLeader", follower, err)
	}
}

// The read index covers every write that committed before the call.
func TestReadIndexCoversCommittedWrites(t *testing.T) {
	c := newCluster(t, 5, 22)
	idx := c.propose("x", 3*time.Second)
	leader := c.checkOneLeader()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	got, err := c.node(leader).ReadIndex(ctx)
	if err != nil {
		t.Fatalf("ReadIndex on leader %s: %v", leader, err)
	}
	if got < idx {
		t.Fatalf("read index %d is below the committed write at %d", got, idx)
	}
}

// The safety property: a leader cut off from a majority still believes it
// leads (there's no check-quorum), but it must not confirm a read, because
// the majority side may already have committed newer writes.
func TestReadIndexNeedsMajority(t *testing.T) {
	// Check-quorum off: this tests ReadIndex's own majority check, not the
	// step-down that would otherwise end the read early.
	c := newClusterWith(t, 5, 23, func(cfg *Config) { cfg.DisableCheckQuorum = true })
	old := c.checkOneLeader()
	minority := []string{old, c.without(old)[0]}
	c.partition(minority...)

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	idx, err := c.node(old).ReadIndex(ctx)
	if err == nil {
		t.Fatalf("cut-off leader %s confirmed a read at index %d", old, idx)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ReadIndex: err = %v, want a timeout", err)
	}
}

// A read waiting on a cut-off leader fails with ErrNotLeader as soon as
// that leader learns of a newer term, instead of hanging until its
// context ends. Check-quorum is off so only the newer term can end it.
func TestReadIndexFailsWhenLeaderStepsDown(t *testing.T) {
	c := newClusterWith(t, 5, 24, func(cfg *Config) { cfg.DisableCheckQuorum = true })
	old := c.checkOneLeader()
	majority := c.without(old)
	c.partition(old)

	result := make(chan error, 1)
	go func() {
		_, err := c.node(old).ReadIndex(context.Background())
		result <- err
	}()

	c.checkOneLeaderIn(majority)
	select {
	case err := <-result:
		t.Fatalf("read on the cut-off leader returned before the partition healed: %v", err)
	default:
	}
	c.heal()

	select {
	case err := <-result:
		if !errors.Is(err, ErrNotLeader) {
			t.Fatalf("ReadIndex: err = %v, want ErrNotLeader", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("read on the deposed leader still waiting 3s after the partition healed")
	}
}

// With check-quorum, a read waiting on a cut-off leader fails with
// ErrNotLeader once the leader notices it has lost its majority, without
// waiting for the partition to heal.
func TestReadIndexFailsOnCheckQuorum(t *testing.T) {
	c := newCluster(t, 5, 25)
	old := c.checkOneLeader()
	c.partition(old)

	result := make(chan error, 1)
	go func() {
		_, err := c.node(old).ReadIndex(context.Background())
		result <- err
	}()
	select {
	case err := <-result:
		if !errors.Is(err, ErrNotLeader) {
			t.Fatalf("ReadIndex: err = %v, want ErrNotLeader", err)
		}
	case <-time.After(3 * DefaultElectionTimeoutMax):
		t.Fatal("read on the cut-off leader still waiting; check-quorum should have ended it")
	}
}

// A new leader's commitIndex may lag what earlier leaders committed until
// it commits an entry of its own term. ReadIndex must wait for that.
func TestReadIndexWaitsForCurrentTermCommit(t *testing.T) {
	// One node, so leadership confirms on its own and only the term rule
	// can hold the read back.
	n, err := NewNode(Config{ID: "a", Peers: []string{"a"}, Transport: noTransport{}, Stable: &memStable{}, Log: &memLog{}, Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	// A leader of term 2 whose only committed entry is from term 1.
	n.mu.Lock()
	n.state, n.currentTerm = Leader, 2
	n.log = append(n.log, LogEntry{Index: 1, Term: 1})
	n.commitIndex = 1
	n.nextIndex, n.matchIndex = map[string]uint64{}, map[string]uint64{}
	n.ackedSeq = map[string]uint64{}
	n.termCommitted = make(chan struct{})
	n.mu.Unlock()

	type res struct {
		idx uint64
		err error
	}
	result := make(chan res, 1)
	go func() {
		idx, err := n.ReadIndex(context.Background())
		result <- res{idx, err}
	}()

	select {
	case r := <-result:
		t.Fatalf("ReadIndex returned (%d, %v) before any term-2 entry committed", r.idx, r.err)
	case <-time.After(100 * time.Millisecond):
	}

	n.mu.Lock()
	n.log = append(n.log, LogEntry{Index: 2, Term: 2})
	n.setCommitLocked(2)
	n.mu.Unlock()

	select {
	case r := <-result:
		if r.err != nil || r.idx != 2 {
			t.Fatalf("ReadIndex = (%d, %v), want (2, nil)", r.idx, r.err)
		}
	case <-time.After(time.Second):
		t.Fatal("ReadIndex still waiting after a term-2 entry committed")
	}
}

// Stop releases a read that is waiting for confirmation.
func TestReadIndexFailsOnStop(t *testing.T) {
	c := newCluster(t, 5, 25)
	old := c.checkOneLeader()
	c.partition(old) // nobody will confirm

	result := make(chan error, 1)
	go func() {
		_, err := c.node(old).ReadIndex(context.Background())
		result <- err
	}()
	time.Sleep(50 * time.Millisecond)
	c.node(old).Stop()

	select {
	case err := <-result:
		if !errors.Is(err, ErrStopped) && !errors.Is(err, ErrNotLeader) {
			t.Fatalf("ReadIndex after Stop: err = %v, want ErrStopped", err)
		}
	case <-time.After(time.Second):
		t.Fatal("ReadIndex still waiting 1s after Stop")
	}
}
