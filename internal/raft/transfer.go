package raft

import (
	"context"
	"fmt"
	"time"
)

// Leadership transfer (thesis section 3.10; DESIGN.md, Leadership
// transfer). The leader stops accepting new entries, brings the target's
// log up to date, and sends it TimeoutNow. The target starts an election
// at once, skipping PreVote, and wins it: its log is as up to date as the
// leader's, and its higher term makes the old leader step down. The
// cluster changes leader in about one round trip instead of waiting out
// an election timeout.

// TransferLeadership hands leadership to the voting member id, or, if id
// is empty, to the voter whose log is furthest along. Only the leader
// accepts it. While the transfer runs, Propose and membership changes
// fail with ErrTransferInProgress; reads still work.
//
// It returns nil once id leads, ErrTransferFailed if id hasn't taken over
// within ElectionTimeoutMax (this node then leads on as before),
// ErrNotVoter if id can't lead, or ErrNotLeader on a follower.
// Transferring to the current leader is a no-op success, so a caller that
// names its target can retry safely.
func (n *Node) TransferLeadership(ctx context.Context, id string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	switch {
	case n.stopped:
		return ErrStopped
	case n.state != Leader:
		return ErrNotLeader
	case n.transferTarget != "":
		return ErrTransferInProgress
	}
	if id == "" {
		if id = n.bestTransferTargetLocked(); id == "" {
			return fmt.Errorf("%w: there is no other voting member", ErrNotVoter)
		}
	}
	if id == n.cfg.ID {
		return nil
	}
	if !n.members.IsVoter(id) {
		return fmt.Errorf("%w: %s", ErrNotVoter, id)
	}

	term := n.currentTerm
	deadline := time.Now().Add(n.cfg.ElectionTimeoutMax)
	n.transferTarget, n.transferSent, n.transferDeadline = id, false, deadline
	n.logf("transferring leadership to %s in term %d", id, term)
	if !n.maybeTimeoutNowLocked() {
		n.replicateLocked(id) // send what it's missing; the reply sends TimeoutNow
	}

	t := time.NewTicker(tickInterval)
	defer t.Stop()
	for {
		switch {
		case n.leaderID == id && n.currentTerm > term:
			return nil
		case n.stopped:
			return ErrStopped
		case n.state == Leader && n.currentTerm == term && n.transferTarget == "":
			return ErrTransferFailed // timed out in tick; still leading
		case n.state != Leader && n.leaderID != "" && n.leaderID != id:
			return fmt.Errorf("raft: %s became leader instead of %s", n.leaderID, id)
		case n.state != Leader && time.Now().After(deadline.Add(n.cfg.ElectionTimeoutMax)):
			return ErrTransferFailed // stepped down, but no word from a new leader
		}
		n.mu.Unlock()
		select {
		case <-t.C:
		case <-ctx.Done():
			n.mu.Lock()
			if n.state == Leader && n.currentTerm == term && n.transferTarget == id {
				n.transferTarget = "" // give up; accept requests again
			}
			return ctx.Err()
		}
		n.mu.Lock()
	}
}

// bestTransferTargetLocked returns the other voter with the most of the
// log, or "" if there is none. Ties go to the lowest ID.
func (n *Node) bestTransferTargetLocked() string {
	best := ""
	for _, p := range n.voterPeersLocked() {
		if best == "" || n.matchIndex[p] > n.matchIndex[best] {
			best = p
		}
	}
	return best
}

// maybeTimeoutNowLocked sends TimeoutNow to the transfer target once it
// holds the leader's whole log, and reports whether it did. No new entries
// are appended during a transfer, so the log can't move on before then.
func (n *Node) maybeTimeoutNowLocked() bool {
	t := n.transferTarget
	if t == "" || n.transferSent || n.matchIndex[t] < n.lastLogIndexLocked() {
		return false
	}
	n.transferSent = true
	n.sendTimeoutNowLocked(t)
	return true
}

// sendTimeoutNowLocked sends TimeoutNow to peer in the background.
func (n *Node) sendTimeoutNowLocked(peer string) {
	args := &TimeoutNowArgs{Term: n.currentTerm, LeaderID: n.cfg.ID}
	n.logf("sending TimeoutNow to %s", peer)
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout)
		defer cancel()
		reply, err := n.cfg.Transport.TimeoutNow(ctx, peer, args)
		if err != nil {
			return // the transfer times out in tick
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		if !n.stopped && reply.Term > n.currentTerm {
			n.stepDownLocked(reply.Term)
		}
	}()
}

// handOffLocked is called when this leader has just committed its own
// removal (or demotion). If a voter holds the whole log, it gets TimeoutNow,
// so the cluster has a new leader in about one round trip rather than
// after an election timeout. Then the node steps down.
func (n *Node) handOffLocked() {
	target := n.bestTransferTargetLocked()
	caughtUp := target != "" && n.matchIndex[target] >= n.lastLogIndexLocked()
	n.logf("no longer a voting member; stepping down in term %d", n.currentTerm)
	n.stepDownLocked(n.currentTerm) // same term: nothing to persist
	n.leaderID = ""
	if caughtUp {
		n.sendTimeoutNowLocked(target)
	}
}

// HandleTimeoutNow processes a leader's request to take over: if this node
// votes, it starts an election at once. It skips PreVote, which would fail:
// the others have just heard from the leader and would refuse.
func (n *Node) HandleTimeoutNow(args *TimeoutNowArgs) (*TimeoutNowReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return nil, ErrStopped
	}
	if args.Term < n.currentTerm {
		return &TimeoutNowReply{Term: n.currentTerm}, nil
	}
	if args.Term > n.currentTerm {
		if err := n.stepDownLocked(args.Term); err != nil {
			return nil, err
		}
	}
	if n.state == Leader || !n.members.IsVoter(n.cfg.ID) {
		return &TimeoutNowReply{Term: n.currentTerm}, nil
	}
	n.logf("%s is handing over leadership; starting an election now", args.LeaderID)
	n.startElectionLocked()
	return &TimeoutNowReply{Term: n.currentTerm}, nil
}
