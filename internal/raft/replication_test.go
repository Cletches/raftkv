package raft

import (
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"
)

// --- unit tests on the handlers -------------------------------------------

func newFollower(t *testing.T, log ...LogEntry) (*Node, *memLog) {
	t.Helper()
	ml := &memLog{}
	if err := ml.Append(log); err != nil {
		t.Fatal(err)
	}
	stable := &memStable{}
	_ = stable.SaveState(10, "")
	n, err := NewNode(Config{
		ID: "a", Peers: []string{"a", "b", "c", "d", "e"},
		Transport: noTransport{}, Stable: stable, Log: ml, Seed: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	return n, ml
}

func e(index, term uint64, cmd string) LogEntry {
	return LogEntry{Index: index, Term: term, Command: []byte(cmd)}
}

func mustAppend(t *testing.T, n *Node, args AppendEntriesArgs) *AppendEntriesReply {
	t.Helper()
	if args.Term == 0 {
		args.Term = 10
	}
	if args.LeaderID == "" {
		args.LeaderID = "b"
	}
	r, err := n.HandleAppendEntries(&args)
	if err != nil {
		t.Fatalf("HandleAppendEntries: %v", err)
	}
	return r
}

func terms(entries []LogEntry) string {
	var b strings.Builder
	for _, e := range entries {
		fmt.Fprintf(&b, "%d:%d ", e.Index, e.Term)
	}
	return strings.TrimSpace(b.String())
}

func TestAppendStoresEntriesOnDiskFirst(t *testing.T) {
	n, ml := newFollower(t)
	r := mustAppend(t, n, AppendEntriesArgs{Entries: []LogEntry{e(1, 3, "x"), e(2, 3, "y")}})
	if !r.Success {
		t.Fatal("append to an empty log failed")
	}
	stored, _ := ml.Load()
	if got := terms(stored); got != "1:3 2:3" {
		t.Fatalf("stored log = %q, want \"1:3 2:3\"", got)
	}
}

func TestAppendTruncatesOnlyAtConflict(t *testing.T) {
	n, ml := newFollower(t, e(1, 1, ""), e(2, 1, ""), e(3, 2, "old"), e(4, 2, "old"))

	// Index 3 conflicts (term 2 vs 3): 3 and 4 are replaced.
	r := mustAppend(t, n, AppendEntriesArgs{PrevLogIndex: 2, PrevLogTerm: 1, Entries: []LogEntry{e(3, 3, "new")}})
	if !r.Success {
		t.Fatal("append with a matching prev entry failed")
	}
	stored, _ := ml.Load()
	if got := terms(stored); got != "1:1 2:1 3:3" {
		t.Fatalf("after conflict, stored log = %q, want \"1:1 2:1 3:3\"", got)
	}

	// The leader then sends index 4. A delayed copy of the earlier request
	// arrives afterwards; every entry in it matches, so nothing is cut.
	mustAppend(t, n, AppendEntriesArgs{PrevLogIndex: 3, PrevLogTerm: 3, Entries: []LogEntry{e(4, 3, "next")}})
	mustAppend(t, n, AppendEntriesArgs{PrevLogIndex: 2, PrevLogTerm: 1, Entries: []LogEntry{e(3, 3, "new")}})
	stored, _ = ml.Load()
	if got := terms(stored); got != "1:1 2:1 3:3 4:3" {
		t.Fatalf("a stale request truncated the log: %q", got)
	}
}

func TestAppendCommitIndexRule(t *testing.T) {
	n, _ := newFollower(t, e(1, 1, ""), e(2, 1, ""), e(3, 1, ""))

	// The leader has committed 5, but this request only proves entries up
	// to index 2 match. The extra entry 3 might still be overwritten.
	mustAppend(t, n, AppendEntriesArgs{PrevLogIndex: 1, PrevLogTerm: 1, Entries: []LogEntry{e(2, 1, "")}, LeaderCommit: 5})
	if got := n.CommitIndex(); got != 2 {
		t.Fatalf("commitIndex = %d, want 2 (min of leaderCommit and the last new entry)", got)
	}

	// A heartbeat that proves less never moves commitIndex backwards.
	mustAppend(t, n, AppendEntriesArgs{PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 5})
	if got := n.CommitIndex(); got != 2 {
		t.Fatalf("commitIndex moved backwards to %d", got)
	}
}

// Figure 8 of the Raft paper: a leader must not commit an entry from an
// earlier term just because a majority stores it.
func TestCommitRuleFigure8(t *testing.T) {
	n, _ := newFollower(t, e(1, 1, ""), e(2, 2, "from term 2"))
	n.mu.Lock()
	defer n.mu.Unlock()
	n.currentTerm = 4
	n.state = Leader
	n.matchIndex = map[string]uint64{"a": 2, "b": 2, "c": 2, "d": 0, "e": 0}

	n.advanceCommitLocked()
	if n.commitIndex != 0 {
		t.Fatalf("committed index %d from term 2 by counting replicas in term 4", n.commitIndex)
	}

	if err := n.appendLocked([]LogEntry{e(3, 4, "from term 4")}); err != nil {
		t.Fatal(err)
	}
	n.matchIndex["a"], n.matchIndex["b"], n.matchIndex["c"] = 3, 3, 3
	n.advanceCommitLocked()
	if n.commitIndex != 3 {
		t.Fatalf("commitIndex = %d, want 3 once a term-4 entry is on a majority", n.commitIndex)
	}
}

func TestProposeOnlyOnLeader(t *testing.T) {
	n, _ := newFollower(t)
	if _, _, ok, err := n.Propose([]byte("x")); ok || err != nil {
		t.Fatalf("follower Propose: ok=%v err=%v, want false, nil", ok, err)
	}
}

func TestLoadRejectsEntryNewerThanTerm(t *testing.T) {
	ml := &memLog{}
	_ = ml.Append([]LogEntry{e(1, 7, "")})
	_, err := NewNode(Config{
		ID: "a", Peers: []string{"a"}, Transport: noTransport{},
		Stable: &memStable{term: 3}, Log: ml,
	})
	if err == nil {
		t.Fatal("NewNode accepted a log entry with a term above the stored term")
	}
}

// --- cluster tests --------------------------------------------------------

func checkSameApplied(t *testing.T, c *cluster, want []string) {
	t.Helper()
	waitFor(t, 3*time.Second, func() bool {
		for _, id := range c.ids {
			if !slices.Equal(c.appliedCmds(id), want) {
				return false
			}
		}
		return true
	}, "every node to apply %d commands in the same order", len(want))
}

func TestBasicAgreement(t *testing.T) {
	c := newCluster(t, 5, 11)
	var want []string
	for i := range 10 {
		cmd := fmt.Sprintf("cmd-%d", i)
		c.propose(cmd, 3*time.Second)
		want = append(want, cmd)
	}
	checkSameApplied(t, c, want)
}

func TestFollowersCatchUpAfterReconnect(t *testing.T) {
	c := newCluster(t, 5, 12)
	leader := c.checkOneLeader()

	// Two followers miss everything, including more entries than one
	// AppendEntries carries, so catch-up takes several batches.
	var down []string
	for _, id := range c.ids {
		if id != leader && len(down) < 2 {
			down = append(down, id)
			c.disconnect(id)
		}
	}
	var want []string
	for i := range DefaultMaxEntriesPerAppend + 50 {
		cmd := fmt.Sprintf("v%d", i)
		if _, _, ok, err := c.node(leader).Propose([]byte(cmd)); !ok || err != nil {
			t.Fatalf("Propose %d on leader: ok=%v err=%v", i, ok, err)
		}
		want = append(want, cmd)
	}
	for _, id := range down {
		c.connect(id)
	}
	checkSameApplied(t, c, want)
}

// A leader cut off with a minority keeps accepting proposals, but they never
// commit. The majority side elects a new leader, and when the old leader
// rejoins, its uncommitted entries are overwritten.
func TestMinorityLeaderEntriesAreDiscarded(t *testing.T) {
	c := newCluster(t, 5, 13)
	c.propose("before", 3*time.Second)

	old := c.checkOneLeader()
	minority := []string{old}
	for _, id := range c.ids {
		if id != old && len(minority) < 2 {
			minority = append(minority, id)
		}
	}
	// {old, x} can still talk to each other, so the lost entries reach x
	// too. Neither can commit them: 2 of 5 is not a majority.
	c.partition(minority...)
	for i := range 5 {
		if _, _, ok, _ := c.node(old).Propose([]byte(fmt.Sprintf("lost-%d", i))); !ok {
			t.Fatal("old leader stopped accepting proposals while cut off")
		}
	}
	time.Sleep(100 * time.Millisecond) // let them replicate to x

	// The majority side elects its own leader and writes different
	// entries at the same indexes.
	waitFor(t, 3*time.Second, func() bool {
		for _, id := range c.ids {
			if slices.Contains(minority, id) {
				continue
			}
			if _, state, _ := c.node(id).Status(); state == Leader {
				return true
			}
		}
		return false
	}, "the majority side to elect a leader")
	for _, id := range minority {
		c.disconnect(id) // keep c.propose on the majority side
	}
	c.propose("after-1", 3*time.Second)
	c.propose("after-2", 3*time.Second)

	// Restart the majority's leader so a fresh election resets nextIndex
	// past the indexes where the minority diverged. The new leader's first
	// AppendEntries to them then has a prevLogIndex they hold with a
	// different term, so only the prevLogTerm check stops them from
	// keeping the lost entries.
	for _, id := range c.ids {
		if _, state, _ := c.node(id).Status(); state == Leader && !slices.Contains(minority, id) {
			c.restart(id)
		}
	}
	c.propose("after-3", 3*time.Second)

	c.heal()
	for _, id := range minority {
		c.connect(id)
	}
	c.propose("healed", 3*time.Second)
	checkSameApplied(t, c, []string{"before", "after-1", "after-2", "after-3", "healed"})
}

func TestRestartReplaysLog(t *testing.T) {
	c := newCluster(t, 5, 14)
	want := []string{"a", "b", "c"}
	for _, cmd := range want {
		c.propose(cmd, 3*time.Second)
	}
	for _, id := range c.ids {
		c.restart(id)
	}
	c.propose("d", 5*time.Second)
	checkSameApplied(t, c, append(want, "d"))
}

// Proposals keep flowing through message loss, delay, partitions, and
// crashes. The harness fails the test on any Election Safety or State
// Machine Safety violation; at the end every node must agree on the log.
//
// By default it runs seed 15 only; RAFT_CHAOS_SEEDS=n runs seeds 15 to
// 15+n-1, each a subtest that can be rerun on its own:
//
//	RAFT_CHAOS_SEEDS=100 go test -race -run TestReplicationUnderChaos ./internal/raft/
//	go test -race -run 'TestReplicationUnderChaos/snapshots/seed=42$' ./internal/raft/
func TestReplicationUnderChaos(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	for seed := int64(15); seed < 15+int64(chaosSeeds(t, 1)); seed++ {
		t.Run(fmt.Sprintf("full log/seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			runReplicationChaos(t, seed, nil)
		})
		// Snapshots every 20 entries, while followers fall behind,
		// restart, and are sent snapshots mid-chaos.
		t.Run(fmt.Sprintf("snapshots/seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			runReplicationChaos(t, seed, smallSnapshots(20))
		})
	}
}

func runReplicationChaos(t *testing.T, seed int64, tune func(*Config)) {
	c := newClusterWith(t, 5, seed, tune)
	c.net.setUnreliable(0.1, 20*time.Millisecond)
	rng := rand.New(rand.NewSource(seed))

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			for _, id := range c.ids {
				c.node(id).Propose([]byte(fmt.Sprintf("chaos-%d", i)))
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()

	for range 15 {
		var cut []string
		for _, i := range rng.Perm(len(c.ids))[:rng.Intn(3)] {
			cut = append(cut, c.ids[i])
			c.disconnect(c.ids[i])
		}
		if rng.Intn(3) == 0 {
			c.restart(c.ids[rng.Intn(len(c.ids))])
		}
		time.Sleep(time.Duration(100+rng.Intn(300)) * time.Millisecond)
		for _, id := range cut {
			c.connect(id)
		}
	}
	close(stop)
	<-done

	c.net.setUnreliable(0, 0)
	c.propose("final", 5*time.Second)
	ref := c.appliedCmds(c.ids[0])
	if len(ref) < 10 {
		t.Fatalf("only %d commands committed during chaos; expected progress", len(ref))
	}
	checkSameApplied(t, c, ref)
	restores := 0
	for _, id := range c.ids {
		restores += c.restoreCount(id)
	}
	t.Logf("%d commands committed, %d snapshots restored", len(ref), restores)
	if tune != nil && restores == 0 {
		t.Fatal("no node restored a snapshot; the snapshot variant tested nothing")
	}
}

// Entries that take longer to deliver than the RPC timeout must still
// commit: a large batch on a slow link can't arrive within the 100 ms meant
// for heartbeats. Here each 512 KiB command takes 250 ms on a 2 MiB/s link.
// Meanwhile the leader keeps at most one batch in flight per follower
// rather than resending it on every heartbeat, and the heartbeats keep the
// followers from starting elections.
func TestSlowEntriesStillCommit(t *testing.T) {
	c := newCluster(t, 3, 17)
	leader := c.checkOneLeader()
	term := c.term(leader)
	c.net.mu.Lock()
	c.net.bandwidth = 2 << 20
	c.net.mu.Unlock()

	big := strings.Repeat("x", 512<<10)
	for i := range 3 {
		c.propose(fmt.Sprintf("%d-%s", i, big), 5*time.Second)
	}
	c.net.mu.Lock()
	maxInflight := c.net.maxInflight
	c.net.mu.Unlock()
	if maxInflight != 1 {
		t.Fatalf("up to %d AppendEntries with entries were in flight on one link, want 1", maxInflight)
	}
	if got := c.currentLeader(); got != leader || c.term(leader) != term {
		t.Fatalf("leadership changed during slow transfers: leader %q term %d, want %s term %d", got, c.term(leader), leader, term)
	}
}

// A transfer sent to a follower that then drops off must not hold up its
// catch-up once it returns. The leader cancels the transfer when the
// follower stops answering heartbeats, instead of waiting out a timeout
// sized for a large payload. While the follower is away, the leader sends
// it heartbeats only, not fresh copies of the entries.
func TestTransferToVanishedFollowerIsCancelled(t *testing.T) {
	c := newClusterWith(t, 3, 18, func(cfg *Config) { cfg.MinTransferRate = 1 }) // ~10 s for a 10-byte batch
	c.propose("warm-up", 3*time.Second)
	leader := c.checkOneLeader()
	f := c.without(leader)[0]

	c.disconnect(f)
	c.propose("while-away", 3*time.Second) // a transfer to f starts and hangs
	time.Sleep(2 * DefaultElectionTimeoutMax)
	c.net.mu.Lock()
	before := c.net.transfers[[2]string{leader, f}]
	c.net.mu.Unlock()
	time.Sleep(4 * DefaultElectionTimeoutMax)
	c.net.mu.Lock()
	sentWhileAway := c.net.transfers[[2]string{leader, f}] - before
	c.net.mu.Unlock()
	if sentWhileAway > 0 {
		t.Fatalf("leader sent %d batches of entries to %s while it was unreachable; want heartbeats only", sentWhileAway, f)
	}
	c.connect(f)
	c.propose("back", 3*time.Second) // needs f to catch up within 3 s
}
