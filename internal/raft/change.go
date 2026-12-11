package raft

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
)

// Membership changes, one server at a time (thesis section 4.1; DESIGN.md,
// Membership changes). Adding or removing a single server can't produce
// two disjoint majorities, so the cluster moves straight from the old
// configuration to the new one, with no joint phase. A configuration takes
// effect on each node as soon as it is in that node's log, and the leader
// starts no new change until the last one has committed.

// maxCatchUpRounds bounds how many rounds AddServer gives a new server to
// catch up before it gives up (thesis section 4.2.1).
const maxCatchUpRounds = 10

// Membership returns the node's configuration: the latest one in its log,
// whether or not it has committed.
func (n *Node) Membership() Membership {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.members)
}

// AddServer adds a server to the cluster as a voting member. Only the
// leader accepts it; others return ErrNotLeader.
//
// The server joins in two steps. First it is added as a non-voter, which
// receives the log but doesn't count toward majorities. Once it has caught
// up (see catchUp), a second change makes it a voter. Adding an empty
// server as a voter straight away would let it hold up commits while it
// copies the log. AddServer returns once the second change has committed.
//
// It is safe to retry. A server that is already a voter at addr is a
// success; one still a non-voter picks up where it left off. If the
// leader changes during the call it returns ErrNotLeader, and the change
// may or may not have happened.
func (n *Node) AddServer(ctx context.Context, id, addr string) error {
	if id == "" {
		return errors.New("raft: AddServer needs a server ID")
	}
	voter := false
	err := n.changeMembership(ctx, func(m Membership) (Membership, error) {
		x, ok := m.Get(id)
		switch {
		case ok && x.Addr != addr:
			return nil, fmt.Errorf("%w: %s is at %q", ErrAddressConflict, id, x.Addr)
		case ok:
			voter = x.Voter
			return nil, nil
		}
		return m.with(Member{ID: id, Addr: addr}), nil
	})
	if err != nil || voter {
		return err
	}
	if err := n.catchUp(ctx, id); err != nil {
		return err
	}
	return n.changeMembership(ctx, func(m Membership) (Membership, error) {
		x, ok := m.Get(id)
		switch {
		case !ok:
			return nil, fmt.Errorf("raft: %s was removed while it caught up", id)
		case x.Voter:
			return nil, nil
		}
		x.Voter = true
		return m.with(x), nil
	})
}

// RemoveServer takes a server out of the cluster. Only the leader accepts
// it. Removing a server that is not a member succeeds, so it is safe to
// retry. The leader may remove itself: it keeps leading until the change
// commits, without counting itself toward majorities, then steps down and
// the others elect a new leader.
//
// The removed server is not told. Stop it once RemoveServer returns.
func (n *Node) RemoveServer(ctx context.Context, id string) error {
	return n.changeMembership(ctx, func(m Membership) (Membership, error) {
		if _, ok := m.Get(id); !ok {
			return nil, nil
		}
		return m.without(id), nil
	})
}

// changeMembership appends the configuration f returns and waits for it to
// commit. f sees the current configuration; returning nil means there is
// nothing to change.
func (n *Node) changeMembership(ctx context.Context, f func(Membership) (Membership, error)) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	// A new leader may hold an uncommitted configuration from an earlier
	// term that a later leader could still overwrite. Changing from it
	// could produce two configurations with disjoint majorities. Once an
	// entry of this term has committed, every configuration before it has
	// too (Ongaro, raft-dev, 2015; DESIGN.md, Membership changes).
	if err := n.waitTermCommitLocked(ctx); err != nil {
		return err
	}
	if n.transferTarget != "" {
		return ErrTransferInProgress
	}
	if n.membersIndex > n.commitIndex {
		return ErrChangeInProgress
	}
	next, err := f(n.members)
	if err != nil || next == nil {
		return err
	}
	if len(next.Voters()) == 0 {
		return ErrLastVoter
	}
	e := LogEntry{
		Index:   n.lastLogIndexLocked() + 1,
		Term:    n.currentTerm,
		Type:    EntryConfig,
		Command: EncodeMembership(next),
	}
	if err := n.appendLocked([]LogEntry{e}); err != nil {
		return err
	}
	n.matchIndex[n.cfg.ID] = e.Index
	n.advanceCommitLocked() // the new configuration decides the majority
	n.broadcastLocked()
	return n.waitCommittedLocked(ctx, e.Index, e.Term)
}

// waitCommittedLocked waits until the entry at index with term has
// committed. It releases the lock while it waits and returns with it held.
// Membership changes are rare, so it polls rather than adding a wakeup to
// every commit.
func (n *Node) waitCommittedLocked(ctx context.Context, index, term uint64) error {
	t := time.NewTicker(tickInterval)
	defer t.Stop()
	for {
		if n.commitIndex >= index {
			if index > n.log[0].Index {
				if n.termAtLocked(index) == term {
					return nil
				}
				return ErrNotLeader // another leader's entry took the index
			}
			// Compacted already. Our own entry, if we still lead in its
			// term: a leader never overwrites its own entries.
			if n.state == Leader && n.currentTerm == term {
				return nil
			}
			return ErrNotLeader
		}
		switch {
		case n.stopped:
			return ErrStopped
		case n.state != Leader || n.currentTerm != term:
			return ErrNotLeader
		}
		n.mu.Unlock()
		select {
		case <-t.C:
		case <-ctx.Done():
			n.mu.Lock()
			return ctx.Err()
		}
		n.mu.Lock()
	}
}

// catchUp waits until the non-voter id has caught up with the leader's
// log (thesis section 4.2.1). It works in rounds: each round waits until
// id holds every entry the leader had when the round began. A round that
// takes less than ElectionTimeoutMin shows id is close behind, so making
// it a voter won't hold up commits for long. After maxCatchUpRounds
// slower rounds it gives up with ErrNotCaughtUp.
func (n *Node) catchUp(ctx context.Context, id string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	t := time.NewTicker(tickInterval)
	defer t.Stop()
	term := n.currentTerm
	for round := 1; round <= maxCatchUpRounds; round++ {
		target, start := n.lastLogIndexLocked(), time.Now()
		for n.matchIndex[id] < target {
			switch {
			case n.stopped:
				return ErrStopped
			case n.state != Leader || n.currentTerm != term:
				return ErrNotLeader
			case !n.isPeerLocked(id):
				return fmt.Errorf("raft: %s was removed while it caught up", id)
			}
			n.mu.Unlock()
			select {
			case <-t.C:
			case <-ctx.Done():
				n.mu.Lock()
				return ctx.Err()
			}
			n.mu.Lock()
		}
		if took := time.Since(start); took < n.cfg.ElectionTimeoutMin {
			n.logf("%s caught up in round %d", id, round)
			return nil
		}
	}
	return fmt.Errorf("%w: %s after %d rounds", ErrNotCaughtUp, id, maxCatchUpRounds)
}

// membershipAtLocked returns the configuration in force at index, which
// must be in the log or the snapshot, and the index it came from: the last
// configuration entry at or before index, or else the one the snapshot
// holds.
func (n *Node) membershipAtLocked(index uint64) (Membership, uint64) {
	base := n.log[0].Index
	for i := index; i > base; i-- {
		e := n.log[i-base]
		if e.Type != EntryConfig {
			continue
		}
		m, err := DecodeMembership(e.Command)
		if err != nil {
			// appendLocked and NewNode check every configuration entry.
			panic(fmt.Sprintf("raft: %s holds a bad configuration entry %d: %v", n.cfg.ID, i, err))
		}
		return m, i
	}
	return n.snapMembers, base
}

// refreshMembersLocked sets the configuration from the log, after entries
// were removed from it.
func (n *Node) refreshMembersLocked() {
	n.setMembersLocked(n.membershipAtLocked(n.lastLogIndexLocked()))
}

// setMembersLocked installs m, taken from the entry at index, as the
// node's configuration.
func (n *Node) setMembersLocked(m Membership, index uint64) {
	same := slices.Equal(m, n.members)
	n.members, n.membersIndex = m, index
	if !same {
		n.membersChangedLocked()
	}
}

// membersChangedLocked brings everything that depends on the
// configuration in line with n.members.
func (n *Node) membersChangedLocked() {
	n.peers = n.peers[:0:0]
	for _, m := range n.members {
		if m.ID != n.cfg.ID {
			n.peers = append(n.peers, m.ID)
		}
	}
	if n.state == Leader {
		n.syncPeersLocked()
	}
	n.logf("membership is now %v", n.members)
	if n.cfg.MembershipChanged != nil {
		n.cfg.MembershipChanged(slices.Clone(n.members))
	}
}

// syncPeersLocked starts tracking new peers and forgets removed ones
// (leader only).
func (n *Node) syncPeersLocked() {
	now := time.Now()
	for _, p := range n.peers {
		if _, ok := n.nextIndex[p]; ok {
			continue
		}
		// Start a new peer at the oldest entry the leader still has. An
		// empty server then gets the snapshot, or the log from the start,
		// after one failed check instead of backing up one entry at a time
		// from the end. Count it as reachable, so the transfer starts now.
		n.nextIndex[p] = n.log[0].Index + 1
		n.matchIndex[p] = 0
		n.lastAck[p] = now
	}
	for p := range n.nextIndex {
		if n.isPeerLocked(p) {
			continue
		}
		for _, inflight := range []map[string]*inFlight{n.appendInFlight, n.sendingSnapshot} {
			inflight[p].stop()
			delete(inflight, p)
		}
		delete(n.nextIndex, p)
		delete(n.matchIndex, p)
		delete(n.lastAck, p)
		delete(n.ackedSeq, p)
		delete(n.wholeSnapshots, p)
		delete(n.snapshotRetryAt, p)
	}
}

// isPeerLocked reports whether id is another member of the configuration.
func (n *Node) isPeerLocked(id string) bool {
	return slices.Contains(n.peers, id)
}
