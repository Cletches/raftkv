package raft

import (
	"context"
	"testing"
	"time"
)

func mustPreVote(t *testing.T, n *Node, args RequestVoteArgs) *RequestVoteReply {
	t.Helper()
	args.PreVote = true
	return mustVote(t, n, args)
}

// heartbeat delivers an empty AppendEntries from leader in term.
func heartbeat(t *testing.T, n *Node, leader string, term uint64, entries ...LogEntry) {
	t.Helper()
	reply, err := n.HandleAppendEntries(&AppendEntriesArgs{Term: term, LeaderID: leader, Entries: entries})
	if err != nil || !reply.Success {
		t.Fatalf("AppendEntries from %s in term %d: reply %+v, err %v", leader, term, reply, err)
	}
}

// forgetLeader moves the node's last leader contact back past the pre-vote
// lease, as if the leader had gone quiet.
func forgetLeader(n *Node) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.lastLeaderContact = time.Now().Add(-n.cfg.ElectionTimeoutMin)
}

// Granting a pre-vote promises nothing, so it must change nothing: not the
// term, not the vote, not the election timer.
func TestPreVoteGrantChangesNoState(t *testing.T) {
	stable := &memStable{}
	n := newTestNode(t, stable)
	n.mu.Lock()
	deadline := n.electionDeadline
	n.mu.Unlock()

	reply := mustPreVote(t, n, RequestVoteArgs{Term: 1, CandidateID: "b"})
	if !reply.VoteGranted || reply.Term != 0 {
		t.Fatalf("pre-vote reply = %+v, want granted in term 0", reply)
	}
	term, vote, _ := stable.LoadState()
	if term != 0 || vote != "" {
		t.Fatalf("stable state after a pre-vote = term %d vote %q, want 0 and none", term, vote)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.currentTerm != 0 || n.votedFor != "" || n.state != Follower {
		t.Fatalf("after a pre-vote: term %d vote %q state %s, want 0, none, follower", n.currentTerm, n.votedFor, n.state)
	}
	if !n.electionDeadline.Equal(deadline) {
		t.Fatal("a pre-vote reset the election timer")
	}
}

func TestPreVoteRejections(t *testing.T) {
	t.Run("term not ahead of ours", func(t *testing.T) {
		n := newTestNode(t, &memStable{})
		mustVote(t, n, RequestVoteArgs{Term: 3, CandidateID: "b"}) // now in term 3
		if r := mustPreVote(t, n, RequestVoteArgs{Term: 3, CandidateID: "c"}); r.VoteGranted || r.Term != 3 {
			t.Fatalf("pre-vote for our own term: %+v, want refused with term 3", r)
		}
		// Having voted in term 3 says nothing about term 4.
		if r := mustPreVote(t, n, RequestVoteArgs{Term: 4, CandidateID: "c"}); !r.VoteGranted {
			t.Fatalf("pre-vote for term 4: %+v, want granted", r)
		}
	})

	t.Run("recent leader contact", func(t *testing.T) {
		n := newTestNode(t, &memStable{})
		heartbeat(t, n, "b", 1)
		if r := mustPreVote(t, n, RequestVoteArgs{Term: 2, CandidateID: "c"}); r.VoteGranted {
			t.Fatal("pre-vote granted moments after hearing from the leader")
		}
		forgetLeader(n)
		if r := mustPreVote(t, n, RequestVoteArgs{Term: 2, CandidateID: "c"}); !r.VoteGranted {
			t.Fatal("pre-vote refused after the leader went quiet")
		}
		if term, _, _ := n.Status(); term != 1 {
			t.Fatalf("term moved to %d; pre-votes must not change it", term)
		}
	})

	t.Run("we are leader", func(t *testing.T) {
		n := newTestNode(t, &memStable{})
		n.mu.Lock()
		n.state = Leader
		n.mu.Unlock()
		if r := mustPreVote(t, n, RequestVoteArgs{Term: 1, CandidateID: "c"}); r.VoteGranted {
			t.Fatal("a leader granted a pre-vote")
		}
		if _, state, _ := n.Status(); state != Leader {
			t.Fatalf("a pre-vote made the leader a %s", state)
		}
	})

	t.Run("candidate log behind", func(t *testing.T) {
		n := newTestNode(t, &memStable{})
		heartbeat(t, n, "b", 2, LogEntry{Index: 1, Term: 2})
		forgetLeader(n)
		if r := mustPreVote(t, n, RequestVoteArgs{Term: 3, CandidateID: "c"}); r.VoteGranted {
			t.Fatal("pre-vote granted to a candidate with an empty log")
		}
		if r := mustPreVote(t, n, RequestVoteArgs{Term: 3, CandidateID: "c", LastLogIndex: 1, LastLogTerm: 2}); !r.VoteGranted {
			t.Fatal("pre-vote refused to a candidate with an equal log")
		}
	})
}

// voteTransport answers every RequestVote with answer(args) and fails every
// AppendEntries.
type voteTransport struct {
	noTransport
	answer func(*RequestVoteArgs) *RequestVoteReply
}

func (v voteTransport) RequestVote(_ context.Context, _ string, args *RequestVoteArgs) (*RequestVoteReply, error) {
	return v.answer(args), nil
}

func newVoteNode(t *testing.T, answer func(*RequestVoteArgs) *RequestVoteReply) *Node {
	t.Helper()
	n, err := NewNode(Config{
		ID: "a", Peers: []string{"a", "b", "c"},
		Transport: voteTransport{answer: answer},
		Stable:    &memStable{}, Log: &memLog{}, Seed: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Stop)
	return n
}

// A node from before PreVote ignores the flag and casts a real vote, so its
// grant carries the candidate's next term. That still counts as a yes, and
// the election that follows runs in that same term rather than one beyond.
func TestPreVoteGrantFromOldNode(t *testing.T) {
	n := newVoteNode(t, func(args *RequestVoteArgs) *RequestVoteReply {
		return &RequestVoteReply{Term: args.Term, VoteGranted: true}
	})
	n.mu.Lock()
	n.startPreVoteLocked()
	n.mu.Unlock()
	waitFor(t, time.Second, func() bool { _, s, _ := n.Status(); return s == Leader }, "a to win")
	if term, _, _ := n.Status(); term != 1 {
		t.Fatalf("won term %d, want 1", term)
	}
}

// A refusal carrying a newer term means the pre-candidate was behind. It
// adopts that term, as a follower with no vote cast.
func TestPreVoteRefusalWithNewerTerm(t *testing.T) {
	n := newVoteNode(t, func(*RequestVoteArgs) *RequestVoteReply {
		return &RequestVoteReply{Term: 5}
	})
	n.mu.Lock()
	n.startPreVoteLocked()
	n.mu.Unlock()
	waitFor(t, time.Second, func() bool { term, _, _ := n.Status(); return term == 5 }, "a to adopt term 5")
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.state != Follower || n.votedFor != "" {
		t.Fatalf("after adopting term 5: state %s vote %q, want follower with no vote", n.state, n.votedFor)
	}
}

// The case PreVote exists for. One follower loses its link to the leader
// but can still reach everyone else. Without PreVote it times out, raises
// its term, and the others' replies to the leader force it to step down:
// an election for nothing. With PreVote the others, who still hear the
// leader, refuse it, and nothing changes.
func TestPreVoteStopsDisruptiveFollower(t *testing.T) {
	c := newCluster(t, 5, 31)
	leader := c.checkOneLeader()
	term := c.term(leader)
	f := c.without(leader)[0]
	c.waitKnowsLeader(f, leader)
	c.cutLink(leader, f)

	time.Sleep(5 * DefaultElectionTimeoutMax)
	for _, id := range c.ids {
		if got := c.term(id); got != term {
			t.Fatalf("node %s moved from term %d to %d after %s lost its link to leader %s", id, term, got, f, leader)
		}
	}
	if got := c.currentLeader(); got != leader {
		t.Fatalf("leader is %q, want %s unchanged", got, leader)
	}
}

// A node cut off on its own keeps timing out, but with PreVote no round
// ever succeeds, so its term stays put and rejoining disturbs no one.
func TestRejoiningNodeDoesNotDisrupt(t *testing.T) {
	c := newCluster(t, 5, 32)
	leader := c.checkOneLeader()
	term := c.term(leader)
	f := c.without(leader)[0]
	c.waitKnowsLeader(f, leader)

	c.disconnect(f)
	time.Sleep(5 * DefaultElectionTimeoutMax)
	if got := c.term(f); got != term {
		t.Fatalf("cut-off node %s raised its term from %d to %d", f, term, got)
	}
	c.connect(f)
	c.propose("after", 3*time.Second) // f must catch up

	for _, id := range c.ids {
		if got := c.term(id); got != term {
			t.Fatalf("node %s moved from term %d to %d after %s rejoined", id, term, got, f)
		}
	}
	if got := c.currentLeader(); got != leader {
		t.Fatalf("leader is %q, want %s unchanged", got, leader)
	}
}

// A leader cut off from a majority steps down on its own, in its own term,
// within about ElectionTimeoutMax. Turned off, it keeps believing it leads.
func TestCheckQuorumLeaderStepsDown(t *testing.T) {
	t.Run("on", func(t *testing.T) {
		c := newCluster(t, 5, 33)
		old := c.checkOneLeader()
		oldTerm := c.term(old)
		c.partition(old)

		waitFor(t, 3*DefaultElectionTimeoutMax, func() bool {
			_, state, _ := c.node(old).Status()
			return state != Leader
		}, "cut-off leader %s to step down", old)
		term, state, leaderID := c.node(old).Status()
		if term != oldTerm || state != Follower || leaderID != "" {
			t.Fatalf("after stepping down: term %d state %s leader %q, want term %d follower with no leader",
				term, state, leaderID, oldTerm)
		}
		if _, _, ok, _ := c.node(old).Propose([]byte("x")); ok {
			t.Fatal("a stepped-down leader accepted a proposal")
		}
		c.heal()
		c.checkOneLeader()
	})

	t.Run("off", func(t *testing.T) {
		c := newClusterWith(t, 5, 34, func(cfg *Config) { cfg.DisableCheckQuorum = true })
		old := c.checkOneLeader()
		c.partition(old)
		time.Sleep(3 * DefaultElectionTimeoutMax)
		if _, state, _ := c.node(old).Status(); state != Leader {
			t.Fatalf("with check-quorum off, cut-off leader %s is %s, want still leader", old, state)
		}
	})
}

// waitKnowsLeader waits until id has heard from leader, and so is in its
// term. checkOneLeader returns as soon as a leader has won, which it can
// do without id's vote, before id hears of it.
func (c *cluster) waitKnowsLeader(id, leader string) {
	c.t.Helper()
	waitFor(c.t, DefaultElectionTimeoutMax, func() bool {
		_, _, l := c.node(id).Status()
		return l == leader
	}, "%s never heard from leader %s", id, leader)
}
