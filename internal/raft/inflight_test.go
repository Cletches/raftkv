package raft

import (
	"context"
	"testing"
	"time"
)

// A send that was cancelled and replaced, as when its peer is removed and
// added back, must not clear the later send's entry when it finishes, nor
// leave a retry backoff or a whole-snapshot mark behind for the peer.
func TestStaleSendLeavesLaterSendAlone(t *testing.T) {
	c := newClusterWith(t, 3, 41, nil)
	leader := c.checkOneLeader()
	peer := c.without(leader)[0]
	n := c.node(leader)
	// Cut the peer off, so a cancelled send fails at once.
	c.disconnect(peer)

	n.mu.Lock()
	term := n.currentTerm
	if n.state != Leader {
		n.mu.Unlock()
		t.Skip("lost leadership before the test began")
	}
	laterAppend := &inFlight{func() {}}
	laterSnap := &inFlight{func() {}}
	n.appendInFlight[peer] = laterAppend
	n.sendingSnapshot[peer] = laterSnap
	last := n.lastLogIndexLocked()
	args := &AppendEntriesArgs{
		Term: term, LeaderID: leader, PrevLogIndex: last - 1, PrevLogTerm: n.termAtLocked(last - 1),
		Entries: []LogEntry{n.log[last-n.log[0].Index]}, LeaderCommit: n.commitIndex,
	}
	n.wg.Add(2)
	n.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	n.sendAppend(ctx, cancel, &inFlight{cancel}, peer, args, 0)
	n.sendSnapshot(ctx, &inFlight{cancel}, peer, term, 0, 0)

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.state != Leader || n.currentTerm != term {
		t.Skip("lost leadership during the test")
	}
	if n.appendInFlight[peer] != laterAppend {
		t.Error("a stale AppendEntries cleared the later one's entry")
	}
	if n.sendingSnapshot[peer] != laterSnap {
		t.Error("a stale snapshot send cleared the later one's entry")
	}
	if !n.snapshotRetryAt[peer].IsZero() || n.wholeSnapshots[peer] {
		t.Error("a stale snapshot send left a backoff or whole-snapshot mark")
	}
	delete(n.appendInFlight, peer)
	delete(n.sendingSnapshot, peer)
}

// Removing a peer forgets everything the leader tracked about sending it
// snapshots, so a server added back later starts afresh.
func TestRemovedPeerForgetsSnapshotState(t *testing.T) {
	c := newClusterWith(t, 3, 42, nil)
	leader := c.checkOneLeader()
	peer := c.without(leader)[0]
	n := c.node(leader)

	n.mu.Lock()
	n.wholeSnapshots[peer] = true
	n.snapshotRetryAt[peer] = time.Now().Add(time.Hour)
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := n.RemoveServer(ctx, peer); err != nil {
		t.Skipf("remove: %v", err) // leadership moved; nothing to check
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.state != Leader {
		t.Skip("lost leadership during the test")
	}
	if _, ok := n.wholeSnapshots[peer]; ok {
		t.Error("whole-snapshot mark kept for a removed peer")
	}
	if _, ok := n.snapshotRetryAt[peer]; ok {
		t.Error("snapshot backoff kept for a removed peer")
	}
}
