package raft

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"
)

// --- encoding ---------------------------------------------------------------

func TestMembershipEncodingRoundTrip(t *testing.T) {
	for _, m := range []Membership{
		{{ID: "a", Voter: true}},
		{{ID: "a", Addr: "10.0.0.1:7000", Voter: true}, {ID: "b", Addr: "10.0.0.2:7000"}, {ID: "c", Voter: true}},
	} {
		got, err := DecodeMembership(EncodeMembership(m))
		if err != nil {
			t.Fatalf("DecodeMembership(EncodeMembership(%v)): %v", m, err)
		}
		if !reflect.DeepEqual(got, m) {
			t.Fatalf("round trip gave %+v, want %+v", got, m)
		}
	}
}

func TestDecodeMembershipRejectsMalformed(t *testing.T) {
	oneMember := EncodeMembership(Membership{{ID: "a", Voter: true}})
	badFlag := slices.Clone(oneMember)
	badFlag[2] = 2 // version, count, then the voter flag
	for name, b := range map[string][]byte{
		"empty":       nil,
		"bad version": {2, 0},
		"bad flag":    badFlag,
		"truncated":   oneMember[:len(oneMember)-1],
		"trailing":    append(slices.Clone(oneMember), 0),
		"huge count":  {1, 0xff, 0xff, 0xff, 0xff, 0x0f},
		"unsorted":    EncodeMembership(Membership{{ID: "b"}, {ID: "a"}}),
		"repeated":    EncodeMembership(Membership{{ID: "a"}, {ID: "a"}}),
		"empty ID":    EncodeMembership(Membership{{ID: ""}}),
	} {
		if m, err := DecodeMembership(b); err == nil {
			t.Errorf("%s: DecodeMembership(%x) = %v, want an error", name, b, m)
		}
	}
}

func FuzzDecodeMembership(f *testing.F) {
	f.Add(EncodeMembership(Membership{{ID: "a", Addr: "h:1", Voter: true}, {ID: "b"}}))
	f.Add([]byte{1, 0})
	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := DecodeMembership(b)
		if err != nil {
			return
		}
		again, err := DecodeMembership(EncodeMembership(m))
		if err != nil || !reflect.DeepEqual(again, m) {
			t.Fatalf("re-encoding %+v gave %+v, %v", m, again, err)
		}
	})
}

// --- cluster helpers --------------------------------------------------------

// change runs a membership change on whichever node leads, retrying until
// it succeeds or timeout passes.
func (c *cluster) change(timeout time.Duration, f func(ctx context.Context, leader *Node) error) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	var err error
	for time.Now().Before(deadline) {
		leader := c.checkOneLeader()
		ctx, cancel := context.WithTimeout(context.Background(), time.Until(deadline))
		err = f(ctx, c.node(leader))
		cancel()
		if err == nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("membership change did not succeed within %v: %v", timeout, err)
}

// waitMembers waits until node id's configuration prints as want.
func (c *cluster) waitMembers(id, want string) {
	c.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if c.node(id).Membership().String() == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatalf("%s has membership %v, want %s", id, c.node(id).Membership(), want)
}

func (n *Node) membersIndexAndBase() (membersIndex, base uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.membersIndex, n.log[0].Index
}

// --- adding -----------------------------------------------------------------

func TestAddServer(t *testing.T) {
	c := newCluster(t, 3, 1)
	var want []string
	for i := range 5 {
		cmd := fmt.Sprintf("x%d", i)
		c.propose(cmd, 2*time.Second)
		want = append(want, cmd)
	}

	c.addNode("d")
	// Outside every configuration, d waits to be added; it never starts
	// an election of its own.
	time.Sleep(3 * DefaultElectionTimeoutMax)
	if term := c.term("d"); term != 0 {
		t.Fatalf("d, waiting to join, reached term %d; it should not campaign", term)
	}

	c.change(5*time.Second, func(ctx context.Context, leader *Node) error {
		return leader.AddServer(ctx, "d", "addr-d")
	})
	for _, id := range c.ids {
		c.waitMembers(id, "[a b c d]")
	}
	if m, _ := c.node("a").Membership().Get("d"); m.Addr != "addr-d" {
		t.Fatalf("d's address in the configuration is %q, want addr-d", m.Addr)
	}
	c.propose("after", 2*time.Second)
	if got := c.appliedCmds("d"); !reflect.DeepEqual(got, append(want, "after")) {
		t.Fatalf("d applied %v, want %v", got, append(want, "after"))
	}
	// Adding it again is a no-op success.
	c.change(time.Second, func(ctx context.Context, leader *Node) error {
		return leader.AddServer(ctx, "d", "addr-d")
	})

	// d now counts toward the majority: 3 of 4. Cut d and one more
	// follower, and the leader's 2 of 4 can't commit. Had d stayed a
	// non-voter, 2 of 3 would.
	leader := c.checkOneLeader()
	var cut []string
	for _, id := range []string{"d", "a", "b", "c"} {
		if id != leader && len(cut) < 2 {
			cut = append(cut, id)
		}
	}
	for _, id := range cut {
		c.disconnect(id)
	}
	idx, _, ok, err := c.node(leader).Propose([]byte("stuck"))
	if !ok || err != nil {
		t.Fatalf("Propose on leader %s: ok=%v err=%v", leader, ok, err)
	}
	time.Sleep(500 * time.Millisecond)
	if ci := c.node(leader).CommitIndex(); ci >= idx {
		t.Fatalf("leader %s committed index %d with %v cut off: only 2 of 4 voters hold it", leader, ci, cut)
	}
	for _, id := range cut {
		c.connect(id)
	}
	c.propose("healed", 3*time.Second)
}

// A new server that is far behind gets the leader's snapshot, then
// becomes a voter.
func TestAddServerCatchesUpFromSnapshot(t *testing.T) {
	c := newClusterWith(t, 3, 2, smallSnapshots(5))
	for i := range 30 {
		c.propose(fmt.Sprintf("x%d", i), 2*time.Second)
	}
	c.addNode("d")
	c.change(5*time.Second, func(ctx context.Context, leader *Node) error {
		return leader.AddServer(ctx, "d", "")
	})
	if c.restoreCount("d") == 0 {
		t.Fatal("d caught up without installing a snapshot")
	}
	c.propose("after", 2*time.Second)
	if got, want := c.appliedCmds("d"), c.appliedCmds("a"); !reflect.DeepEqual(got, want) {
		t.Fatalf("d applied %v, a applied %v", got, want)
	}
	c.waitMembers("d", "[a b c d]")
}

// --- removing ---------------------------------------------------------------

func TestRemoveServers(t *testing.T) {
	c := newCluster(t, 5, 3)
	c.propose("x", 2*time.Second)
	leader := c.checkOneLeader()
	term := c.term(leader)
	gone := c.without(leader)[:2]
	for _, id := range gone {
		c.change(5*time.Second, func(ctx context.Context, l *Node) error { return l.RemoveServer(ctx, id) })
		c.retire(id)
	}
	want := fmt.Sprint(Membership{{ID: c.ids[0], Voter: true}, {ID: c.ids[1], Voter: true}, {ID: c.ids[2], Voter: true}})
	for _, id := range c.ids {
		c.waitMembers(id, want)
	}
	// Removing a server that is not a member succeeds.
	c.change(time.Second, func(ctx context.Context, l *Node) error { return l.RemoveServer(ctx, gone[0]) })

	// The removed servers are still running and connected, but never
	// learn they were removed. Their election timers fire; PreVote keeps
	// them from disrupting the leader.
	time.Sleep(time.Second)
	if l := c.checkOneLeader(); l != leader || c.term(l) != term {
		t.Fatalf("leader is %s in term %d, want %s still in term %d", l, c.term(l), leader, term)
	}

	// Three voters now: the leader and one follower are a majority, which
	// two of the original five would not have been.
	c.disconnect(c.without(leader)[0])
	c.propose("with two of three", 2*time.Second)
}

// A leader can remove itself. It keeps leading until the change commits,
// then steps down; being out of the configuration, it never campaigns.
//
// PreVote is off, so nothing but the rule that only voters campaign keeps
// the removed leader quiet.
func TestRemoveLeader(t *testing.T) {
	c := newClusterWith(t, 3, 4, func(cfg *Config) { cfg.DisablePreVote = true })
	c.propose("x", 2*time.Second)
	old := c.checkOneLeader()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.node(old).RemoveServer(ctx, old); err != nil {
		t.Fatalf("leader %s removing itself: %v", old, err)
	}
	c.retire(old)
	if _, state, _ := c.node(old).Status(); state == Leader {
		t.Fatalf("%s is still leader after its removal committed", old)
	}
	if l := c.checkOneLeader(); l == old {
		t.Fatalf("removed node %s is leader", old)
	}
	c.propose("after", 2*time.Second)
	// It may have learned the new leader's term from the handover; from
	// here on nothing contacts it, so only campaigning could change it.
	oldTerm := c.term(old)
	time.Sleep(3 * DefaultElectionTimeoutMax)
	if term := c.term(old); term != oldTerm {
		t.Fatalf("removed leader %s moved from term %d to %d; it should not campaign", old, oldTerm, term)
	}
	c.waitMembers(c.ids[0], fmt.Sprint(Membership{{ID: c.ids[0], Voter: true}, {ID: c.ids[1], Voter: true}}))
}

func TestCannotRemoveLastVoter(t *testing.T) {
	n, err := NewNode(Config{ID: "a", Peers: []string{"a"}, Transport: noTransport{}, Stable: &memStable{}, Log: &memLog{}, Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	n.Start()
	defer n.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for {
		if _, state, _ := n.Status(); state == Leader {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := n.RemoveServer(ctx, "a"); !errors.Is(err, ErrLastVoter) {
		t.Fatalf("RemoveServer(last voter) = %v, want ErrLastVoter", err)
	}
	// Removing a server that is not a member is a no-op success.
	if err := n.RemoveServer(ctx, "nobody"); err != nil {
		t.Fatal(err)
	}
}

// A server that hasn't caught up stays a non-voter, and a non-voter
// doesn't count toward the majority.
func TestNonVoterDoesNotCount(t *testing.T) {
	c := newCluster(t, 3, 7)
	c.propose("x", 2*time.Second)
	c.addNode("d")
	c.disconnect("d") // it can never catch up
	leader := c.checkOneLeader()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.node(leader).AddServer(ctx, "d", ""); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("AddServer for an unreachable server = %v, want DeadlineExceeded", err)
	}
	for _, id := range c.without("d") {
		c.waitMembers(id, "[a b c d(non-voter)]")
	}
	// Leader plus one follower: 2 of 3 voters. Counting d would make it
	// 2 of 4.
	c.disconnect(c.without(leader, "d")[0])
	c.propose("without d", 2*time.Second)
}

// --- one change at a time ---------------------------------------------------

func TestOneChangeAtATime(t *testing.T) {
	c := newClusterWith(t, 3, 5, func(cfg *Config) { cfg.DisableCheckQuorum = true })
	// Commit in the leader's term first, or the change would wait for that
	// (TestChangeWaitsForCommitInLeadersTerm) and never be appended.
	c.propose("x", 2*time.Second)
	leader := c.checkOneLeader()
	for _, id := range c.without(leader) {
		c.disconnect(id)
	}
	// Cut off, the leader can append the change but not commit it.
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := c.node(leader).AddServer(ctx, "d", ""); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("AddServer while cut off = %v, want DeadlineExceeded", err)
	}
	// It takes effect at once, before committing.
	if m, ok := c.node(leader).Membership().Get("d"); !ok || m.Voter {
		t.Fatalf("leader's membership is %v, want d as a non-voter", c.node(leader).Membership())
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	if err := c.node(leader).RemoveServer(ctx2, c.without(leader)[0]); !errors.Is(err, ErrChangeInProgress) {
		t.Fatalf("second change = %v, want ErrChangeInProgress", err)
	}
	for _, id := range c.without(leader) {
		c.connect(id)
	}
	// Once the first change commits, the next one goes through.
	c.change(3*time.Second, func(ctx context.Context, l *Node) error { return l.RemoveServer(ctx, "d") })
	for _, id := range c.ids {
		c.waitMembers(id, "[a b c]")
	}
}

// A new leader must not change the configuration until an entry of its own
// term has committed: an uncommitted configuration from an earlier term
// could still be overwritten (DESIGN.md, Membership changes).
func TestChangeWaitsForCommitInLeadersTerm(t *testing.T) {
	n, err := NewNode(Config{ID: "a", Peers: []string{"a", "b", "c"}, Transport: noTransport{}, Stable: &memStable{}, Log: &memLog{}, Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Stop()
	n.mu.Lock()
	if err := n.persistLocked(1, "a"); err != nil {
		t.Fatal(err)
	}
	n.becomeLeaderLocked() // appends a no-op that can't commit: no one answers
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := n.RemoveServer(ctx, "b"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("RemoveServer before the no-op committed = %v, want DeadlineExceeded", err)
	}
	if _, last := n.logBounds(); last != 1 {
		t.Fatalf("log ends at %d, want 1 (just the no-op): the change was appended", last)
	}
	if got := n.Membership().String(); got != "[a b c]" {
		t.Fatalf("membership is %s, want [a b c]", got)
	}
}

// --- followers --------------------------------------------------------------

// A configuration takes effect on a follower when appended, and is undone
// if the entry is overwritten.
func TestUncommittedConfigurationRolledBack(t *testing.T) {
	var seen []string
	n, err := NewNode(Config{
		ID: "a", Peers: []string{"a", "b", "c"},
		Transport: noTransport{}, Stable: &memStable{}, Log: &memLog{}, Seed: 1,
		MembershipChanged: func(m Membership) { seen = append(seen, m.String()) },
	})
	if err != nil {
		t.Fatal(err)
	}
	withD := Membership{{ID: "a", Voter: true}, {ID: "b", Voter: true}, {ID: "c", Voter: true}, {ID: "d"}}
	appendEntries := func(term uint64, leader string, prev, prevTerm uint64, e LogEntry) (*AppendEntriesReply, error) {
		return n.HandleAppendEntries(&AppendEntriesArgs{Term: term, LeaderID: leader, PrevLogIndex: prev, PrevLogTerm: prevTerm, Entries: []LogEntry{e}})
	}
	if r, err := appendEntries(1, "b", 0, 0, LogEntry{Index: 1, Term: 1, Type: EntryConfig, Command: EncodeMembership(withD)}); err != nil || !r.Success {
		t.Fatalf("append config entry: %+v, %v", r, err)
	}
	if got := n.Membership().String(); got != "[a b c d(non-voter)]" {
		t.Fatalf("after appending: membership %s", got)
	}
	// A new leader overwrites index 1 with an entry of its own.
	if r, err := appendEntries(2, "c", 0, 0, LogEntry{Index: 1, Term: 2}); err != nil || !r.Success {
		t.Fatalf("append conflicting entry: %+v, %v", r, err)
	}
	if got := n.Membership().String(); got != "[a b c]" {
		t.Fatalf("after the entry was overwritten: membership %s, want [a b c]", got)
	}
	if want := []string{"[a b c]", "[a b c d(non-voter)]", "[a b c]"}; !reflect.DeepEqual(seen, want) {
		t.Fatalf("MembershipChanged saw %v, want %v", seen, want)
	}
	// A configuration entry that doesn't decode is refused, and nothing
	// is appended.
	if _, err := appendEntries(2, "c", 1, 2, LogEntry{Index: 2, Term: 2, Type: EntryConfig, Command: []byte{9}}); err == nil {
		t.Fatal("a malformed configuration entry was accepted")
	}
	if _, last := n.logBounds(); last != 1 {
		t.Fatalf("log ends at %d after the refused entry, want 1", last)
	}
}

// --- persistence ------------------------------------------------------------

// The configuration survives a restart, first from the log, then, once a
// snapshot has compacted the configuration entry away, from the snapshot.
func TestMembershipSurvivesRestart(t *testing.T) {
	c := newClusterWith(t, 3, 6, smallSnapshots(10))
	c.addNode("d")
	c.change(5*time.Second, func(ctx context.Context, leader *Node) error {
		return leader.AddServer(ctx, "d", "addr-d")
	})
	want := "[a b c d]"

	// From the log: no snapshot has been taken yet.
	follower := c.without(c.checkOneLeader(), "d")[0]
	c.restart(follower)
	if mi, base := c.node(follower).membersIndexAndBase(); mi <= base {
		t.Fatalf("%s: configuration from index %d, log base %d; expected it from a log entry", follower, mi, base)
	}
	c.waitMembers(follower, want)

	for i := range 30 {
		c.propose(fmt.Sprintf("x%d", i), 2*time.Second)
	}
	// From the snapshot: the entry is compacted away everywhere.
	for _, id := range c.ids {
		c.restart(id)
		if mi, base := c.node(id).membersIndexAndBase(); mi != base || base == 0 {
			t.Fatalf("%s: configuration from index %d, log base %d; expected it from the snapshot", id, mi, base)
		}
		c.waitMembers(id, want)
	}
	if m, _ := c.node("a").Membership().Get("d"); m.Addr != "addr-d" {
		t.Fatalf("d's address after restart is %q, want addr-d", m.Addr)
	}
	c.propose("after restarts", 3*time.Second)
}
