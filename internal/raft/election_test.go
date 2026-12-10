package raft

import (
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strconv"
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

// The leader ends up on the minority side of a two-sided partition. The
// majority side elects a new leader in a higher term; the minority side
// cannot. After the partition heals, the old leader learns the newer term
// and the whole cluster agrees on one leader again.
func TestLeaderInMinorityPartition(t *testing.T) {
	c := newCluster(t, 5, 6)

	old := c.checkOneLeader()
	oldTerm := c.term(old)
	rest := c.without(old)
	minority := []string{old, rest[0]}
	majority := rest[1:]
	c.split(minority, majority)

	next := c.checkOneLeaderIn(majority)
	nextTerm := c.term(next)
	if nextTerm <= oldTerm {
		t.Fatalf("majority leader %s has term %d, want > %d", next, nextTerm, oldTerm)
	}
	// No minority node may lead a term at or above the majority's.
	for _, id := range minority {
		if term, state, _ := c.node(id).Status(); state == Leader && term >= nextTerm {
			t.Fatalf("minority node %s leads term %d, majority leads term %d", id, term, nextTerm)
		}
	}
	// Check-quorum: having heard from only one peer, the old leader steps
	// down rather than keep believing it leads.
	waitFor(t, 3*DefaultElectionTimeoutMax, func() bool {
		_, state, _ := c.node(old).Status()
		return state != Leader
	}, "old leader %s to step down in the minority", old)

	c.heal()
	c.checkOneLeader()
	waitFor(t, time.Second, func() bool { return c.term(old) > oldTerm },
		"old leader %s to move past term %d after the partition heals", old, oldTerm)
}

// A three-way split leaves no side with a majority, so no new leader can be
// elected anywhere. Check-quorum makes the old leader, alone on its side,
// step down; PreVote means no follower can even raise its term, since no
// side can grant a majority of pre-votes.
func TestNoLeaderWhenNoSideHasMajority(t *testing.T) {
	c := newCluster(t, 5, 7)

	old := c.checkOneLeader()
	oldTerm := c.term(old)
	rest := c.without(old)
	c.split([]string{old}, rest[:2], rest[2:])

	// Several election timeouts pass while the four followers keep trying.
	time.Sleep(4 * DefaultElectionTimeoutMax)
	// No leader anywhere. This also fails if the split did nothing, since
	// the old leader would then still be leading.
	for _, id := range c.ids {
		term, state, _ := c.node(id).Status()
		if state == Leader {
			t.Fatalf("node %s leads term %d with no majority on its side", id, term)
		}
		if term != oldTerm {
			t.Fatalf("node %s moved from term %d to %d; no pre-vote round should succeed", id, oldTerm, term)
		}
	}

	c.heal()
	c.checkOneLeader()
}

// chaosSeedsEnv sets how many seeds TestElectionSafetyUnderChaos and
// TestReplicationUnderChaos run.
// An environment variable rather than a flag, so `go test ./...` still
// works: a custom flag would be rejected by packages that don't define it.
const chaosSeedsEnv = "RAFT_CHAOS_SEEDS"

const (
	defaultChaosSeeds = 8
	chaosRounds       = 20
)

// Election Safety under message loss, delay, unplugged nodes, and two- and
// three-sided partitions, once per seed. The cluster's watcher fails a run
// if two nodes ever lead the same term, or if two nodes apply different
// entries at one index (each new leader's no-op is replicated and applied).
//
// Each seed is a subtest, so a failure names its seed and can be rerun on
// its own. The seed fixes the sequence of faults and the nodes' timeouts,
// but not goroutine scheduling, so a rerun is likely, not certain, to hit
// the same interleaving.
//
//	RAFT_CHAOS_SEEDS=200 go test -race -run TestElectionSafetyUnderChaos ./internal/raft/
//	go test -race -run 'TestElectionSafetyUnderChaos/seed=17$' ./internal/raft/
func TestElectionSafetyUnderChaos(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	for seed := int64(1); seed <= int64(chaosSeeds(t, defaultChaosSeeds)); seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			runElectionChaos(t, seed)
		})
	}
}

// chaosSeeds is how many seeds a chaos test runs: RAFT_CHAOS_SEEDS if
// set, else def.
func chaosSeeds(t *testing.T, def int) int {
	v := os.Getenv(chaosSeedsEnv)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		t.Fatalf("%s=%q, want a positive integer", chaosSeedsEnv, v)
	}
	return n
}

func runElectionChaos(t *testing.T, seed int64) {
	// Even seeds snapshot every few entries, so snapshots, installs and
	// elections interleave; odd seeds keep the whole log.
	var tune func(*Config)
	if seed%2 == 0 {
		tune = smallSnapshots(3)
	}
	// Registered before the cluster, so it runs after the cluster's own
	// cleanup has reported any safety violation.
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("rerun this seed with: go test -race -run 'TestElectionSafetyUnderChaos/seed=%d$' ./internal/raft/", seed)
		}
	})

	c := newClusterWith(t, 5, seed, tune)
	c.net.setUnreliable(0.1, 20*time.Millisecond)
	// A different stream from the network's own rng, which also starts
	// from seed.
	rng := rand.New(rand.NewSource(seed ^ 0x5eed))

	shuffled := func() []string {
		ids := slices.Clone(c.ids)
		rng.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
		return ids
	}

	for range chaosRounds {
		switch rng.Intn(4) {
		case 0:
			// A calm round, so elections can finish between faults.
		case 1:
			// Unplug one or two nodes, which always leaves a majority.
			for _, id := range shuffled()[:1+rng.Intn(2)] {
				c.disconnect(id)
			}
		case 2:
			// Two sides, minority and majority. Half the time, put the
			// current leader in the minority to force a new election.
			ids := shuffled()
			if leader := c.currentLeader(); leader != "" && rng.Intn(2) == 0 {
				i := slices.Index(ids, leader)
				ids[0], ids[i] = ids[i], ids[0]
			}
			k := 1 + rng.Intn(2)
			c.split(ids[:k], ids[k:])
		case 3:
			// Three sides of 2, 2 and 1: no side has a majority.
			ids := shuffled()
			c.split(ids[:2], ids[2:4], ids[4:])
		}
		time.Sleep(time.Duration(100+rng.Intn(300)) * time.Millisecond)
		c.heal()
		for _, id := range c.ids {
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
