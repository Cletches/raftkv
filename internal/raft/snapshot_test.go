package raft

import (
	"fmt"
	"reflect"
	"testing"
	"time"
)

// logBounds reports the snapshot index (the sentinel) and the last index.
func (n *Node) logBounds() (snap, last uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.log[0].Index, n.lastLogIndexLocked()
}

// smallSnapshots snapshots every threshold entries and sends snapshots
// in 512-byte pieces, so tests with snapshots exercise sending them in
// pieces too.
func smallSnapshots(threshold uint64) func(*Config) {
	return func(cfg *Config) {
		cfg.SnapshotThreshold = threshold
		cfg.SnapshotChunkSize = 512
	}
}

// --- loading after a crash ------------------------------------------------

// snapNode builds an unstarted node over the given stores. restored
// records every snapshot handed to the state machine.
func snapNode(t *testing.T, ml *memLog, ms *memSnap, term uint64) (*Node, *[]Snapshot, error) {
	t.Helper()
	var restored []Snapshot
	n, err := NewNode(Config{
		ID: "a", Peers: []string{"a", "b", "c"},
		Transport: noTransport{}, Stable: &memStable{term: term}, Log: ml, Snapshots: ms,
		TakeSnapshot:    func() ([]byte, error) { return []byte("image"), nil },
		RestoreSnapshot: func(s Snapshot) error { restored = append(restored, s); return nil },
		Seed:            1,
	})
	return n, &restored, err
}

func logOf(n *Node) []LogEntry {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]LogEntry(nil), n.log...)
}

func TestLoadWithSnapshot(t *testing.T) {
	snap := Snapshot{Index: 5, Term: 2, Data: []byte("state at 5")}
	for _, tc := range []struct {
		name     string
		log      []LogEntry
		wantLog  []LogEntry // in memory, sentinel first
		wantDisk []LogEntry
	}{{
		name:     "compacted log",
		log:      []LogEntry{e(6, 2, "f"), e(7, 3, "g")},
		wantLog:  []LogEntry{{Index: 5, Term: 2}, e(6, 2, "f"), e(7, 3, "g")},
		wantDisk: []LogEntry{e(6, 2, "f"), e(7, 3, "g")},
	}, {
		// Crashed after saving the snapshot, before compacting.
		name:     "log not yet compacted",
		log:      []LogEntry{e(1, 1, "a"), e(2, 1, "b"), e(3, 2, "c"), e(4, 2, "d"), e(5, 2, "e"), e(6, 3, "f")},
		wantLog:  []LogEntry{{Index: 5, Term: 2}, e(6, 3, "f")},
		wantDisk: []LogEntry{e(6, 3, "f")},
	}, {
		// Crashed while installing a snapshot from the leader: entry 5
		// has another term, so 6 came from an overruled log.
		name:     "log conflicts with snapshot",
		log:      []LogEntry{e(4, 1, "d"), e(5, 1, "x"), e(6, 1, "y")},
		wantLog:  []LogEntry{{Index: 5, Term: 2}},
		wantDisk: nil,
	}, {
		name:     "log shorter than snapshot",
		log:      []LogEntry{e(1, 1, "a"), e(2, 1, "b")},
		wantLog:  []LogEntry{{Index: 5, Term: 2}},
		wantDisk: nil,
	}} {
		t.Run(tc.name, func(t *testing.T) {
			ml := &memLog{entries: append([]LogEntry(nil), tc.log...)}
			ms := &memSnap{snap: snap}
			n, restored, err := snapNode(t, ml, ms, 3)
			if err != nil {
				t.Fatal(err)
			}
			if got := logOf(n); !reflect.DeepEqual(got, tc.wantLog) {
				t.Fatalf("log in memory = %v, want %v", got, tc.wantLog)
			}
			if !reflect.DeepEqual(ml.entries, tc.wantDisk) {
				t.Fatalf("log on disk = %v, want %v", ml.entries, tc.wantDisk)
			}
			// The next append continues right after the log.
			last := tc.wantLog[len(tc.wantLog)-1].Index
			if err := ml.Append([]LogEntry{e(last+1, 3, "next")}); err != nil {
				t.Fatalf("append after load: %v", err)
			}
			if len(*restored) != 1 || (*restored)[0].Index != 5 {
				t.Fatalf("restored %v, want the snapshot at 5 once", *restored)
			}
			if n.CommitIndex() != 5 {
				t.Fatalf("commitIndex = %d, want 5", n.CommitIndex())
			}
		})
	}
}

func TestLoadRejectsBadSnapshotState(t *testing.T) {
	for name, tc := range map[string]struct {
		log  []LogEntry
		snap Snapshot
		term uint64
	}{
		"compacted log with no snapshot": {log: []LogEntry{e(7, 1, "")}, term: 1},
		"gap after the snapshot":         {log: []LogEntry{e(7, 1, "")}, snap: Snapshot{Index: 5, Term: 1}, term: 1},
		"snapshot term above stored":     {snap: Snapshot{Index: 5, Term: 4}, term: 3},
		"gap inside the log":             {log: []LogEntry{e(1, 1, ""), e(3, 1, "")}, term: 1},
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, err := snapNode(t, &memLog{entries: tc.log}, &memSnap{snap: tc.snap}, tc.term); err == nil {
				t.Fatal("NewNode accepted it")
			}
		})
	}
	// The three snapshot settings go together.
	cfg := Config{ID: "a", Peers: []string{"a"}, Transport: noTransport{}, Stable: &memStable{}, Log: &memLog{}, Snapshots: &memSnap{}}
	if _, err := NewNode(cfg); err == nil {
		t.Fatal("NewNode accepted a snapshot store without TakeSnapshot and RestoreSnapshot")
	}
}

// --- InstallSnapshot and AppendEntries below the snapshot -----------------

func mustInstall(t *testing.T, n *Node, term uint64, snap Snapshot) *InstallSnapshotReply {
	t.Helper()
	r, err := n.HandleInstallSnapshot(&InstallSnapshotArgs{Term: term, LeaderID: "b", Snapshot: snap})
	if err != nil {
		t.Fatalf("InstallSnapshot(%+v): %v", snap, err)
	}
	return r
}

func TestInstallSnapshot(t *testing.T) {
	snap := Snapshot{Index: 4, Term: 2, Data: []byte("state at 4")}

	t.Run("stale term is refused", func(t *testing.T) {
		ms := &memSnap{}
		n, _, _ := snapNode(t, &memLog{}, ms, 3)
		if r := mustInstall(t, n, 2, snap); r.Term != 3 {
			t.Fatalf("reply term %d, want 3", r.Term)
		}
		if ms.saves != 0 || n.CommitIndex() != 0 {
			t.Fatal("a snapshot from a stale leader was installed")
		}
	})

	t.Run("matching log keeps entries after it", func(t *testing.T) {
		ml := &memLog{}
		ms := &memSnap{}
		n, _, _ := snapNode(t, ml, ms, 2)
		mustAppend(t, n, AppendEntriesArgs{Term: 2, Entries: []LogEntry{e(1, 1, "a"), e(2, 1, "b"), e(3, 2, "c"), e(4, 2, "d"), e(5, 2, "e")}})
		mustInstall(t, n, 2, snap)
		if want := []LogEntry{{Index: 4, Term: 2}, e(5, 2, "e")}; !reflect.DeepEqual(logOf(n), want) {
			t.Fatalf("log = %v, want %v", logOf(n), want)
		}
		if !reflect.DeepEqual(ml.entries, []LogEntry{e(5, 2, "e")}) {
			t.Fatalf("log on disk = %v, want only entry 5", ml.entries)
		}
		if ms.snap.Index != 4 || string(ms.snap.Data) != "state at 4" {
			t.Fatalf("stored snapshot = %+v", ms.snap)
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.commitIndex != 4 || n.lastApplied != 4 || n.pendingRestore == nil || n.pendingRestore.Index != 4 {
			t.Fatalf("commit %d applied %d pending %v; want 4, 4, the snapshot", n.commitIndex, n.lastApplied, n.pendingRestore)
		}
	})

	t.Run("conflicting log is discarded", func(t *testing.T) {
		ml := &memLog{}
		n, _, _ := snapNode(t, ml, &memSnap{}, 2)
		// Entry 4 has term 1 here but term 2 in the snapshot.
		mustAppend(t, n, AppendEntriesArgs{Term: 2, Entries: []LogEntry{e(1, 1, "a"), e(2, 1, "b"), e(3, 1, "x"), e(4, 1, "y"), e(5, 1, "z")}})
		mustInstall(t, n, 2, snap)
		if want := []LogEntry{{Index: 4, Term: 2}}; !reflect.DeepEqual(logOf(n), want) {
			t.Fatalf("log = %v, want only the snapshot", logOf(n))
		}
		if len(ml.entries) != 0 {
			t.Fatalf("log on disk = %v, want empty", ml.entries)
		}
		if err := ml.Append([]LogEntry{e(5, 2, "new")}); err != nil {
			t.Fatalf("disk log doesn't continue after the snapshot: %v", err)
		}
	})

	t.Run("snapshot at or below commit is ignored", func(t *testing.T) {
		ms := &memSnap{}
		n, _, _ := snapNode(t, &memLog{}, ms, 2)
		mustAppend(t, n, AppendEntriesArgs{Term: 2, Entries: []LogEntry{e(1, 1, "a"), e(2, 1, "b"), e(3, 2, "c"), e(4, 2, "d"), e(5, 2, "e")}, LeaderCommit: 5})
		mustInstall(t, n, 2, snap)
		if ms.saves != 0 {
			t.Fatal("installed a snapshot older than what was already committed")
		}
		if got := len(logOf(n)); got != 6 {
			t.Fatalf("log has %d slots, want all 5 entries kept", got-1)
		}
	})
}

// A delayed AppendEntries can start inside what a follower has already
// compacted. Those entries are committed, so they match by definition: the
// follower skips them and takes the rest.
func TestAppendEntriesBelowSnapshot(t *testing.T) {
	n, _, err := snapNode(t, &memLog{}, &memSnap{snap: Snapshot{Index: 4, Term: 2}}, 2)
	if err != nil {
		t.Fatal(err)
	}
	r := mustAppend(t, n, AppendEntriesArgs{Term: 2, PrevLogIndex: 2, PrevLogTerm: 1,
		Entries: []LogEntry{e(3, 2, "c"), e(4, 2, "d"), e(5, 2, "e"), e(6, 2, "f")}})
	if !r.Success {
		t.Fatal("rejected an AppendEntries that overlaps the snapshot")
	}
	if want := []LogEntry{{Index: 4, Term: 2}, e(5, 2, "e"), e(6, 2, "f")}; !reflect.DeepEqual(logOf(n), want) {
		t.Fatalf("log = %v, want %v", logOf(n), want)
	}
	// Entirely below the snapshot: nothing to add, still a success.
	if r := mustAppend(t, n, AppendEntriesArgs{Term: 2, PrevLogIndex: 1, PrevLogTerm: 1, Entries: []LogEntry{e(2, 1, "b")}}); !r.Success {
		t.Fatal("rejected an AppendEntries wholly inside the snapshot")
	}
}

// --- whole clusters ----------------------------------------------------------

func proposeN(c *cluster, prefix string, count int) {
	c.t.Helper()
	for i := range count {
		c.propose(fmt.Sprintf("%s-%d", prefix, i), 3*time.Second)
	}
}

// Every node takes snapshots as it applies, and its log stays short.
func TestSnapshotCompactsLog(t *testing.T) {
	c := newClusterWith(t, 3, 41, smallSnapshots(10))
	proposeN(c, "cmd", 45)
	for _, id := range c.ids {
		snap, last := c.node(id).logBounds()
		if snap < 30 {
			t.Fatalf("node %s: snapshot at %d after %d entries; expected compaction", id, snap, last)
		}
		if last-snap > 10 {
			t.Fatalf("node %s holds %d entries after its snapshot, want at most the threshold", id, last-snap)
		}
		if stored, _ := c.snaps[id].LoadSnapshot(); stored.Index != snap {
			t.Fatalf("node %s: stored snapshot at %d, in-memory sentinel at %d", id, stored.Index, snap)
		}
	}
}

// Restarted nodes rebuild their state from the snapshot plus the log after
// it, one at a time and all at once.
func TestRestartFromSnapshot(t *testing.T) {
	c := newClusterWith(t, 3, 42, smallSnapshots(10))
	proposeN(c, "before", 25)

	follower := c.without(c.checkOneLeader())[0]
	c.restart(follower)
	if c.restoreCount(follower) == 0 {
		t.Fatalf("restarted node %s did not restore a snapshot", follower)
	}
	c.propose("after-one", 3*time.Second)

	for _, id := range c.ids {
		c.node(id).Stop()
	}
	for _, id := range c.ids {
		c.startNode(id)
	}
	c.propose("after-all", 3*time.Second)
	ref := c.appliedCmds(c.ids[0])
	if len(ref) != 27 {
		t.Fatalf("node %s applied %d commands, want 27", c.ids[0], len(ref))
	}
	checkSameApplied(t, c, ref)
}

// A follower that was away while the leader compacted catches up through
// InstallSnapshot, then through ordinary AppendEntries.
func TestLaggingFollowerGetsSnapshot(t *testing.T) {
	c := newClusterWith(t, 5, 43, smallSnapshots(10))
	c.propose("first", 3*time.Second)
	leader := c.checkOneLeader()
	f := c.without(leader)[0]

	c.disconnect(f)
	proposeN(c, "while-away", 40)
	if snap, _ := c.node(leader).logBounds(); snap < 20 {
		t.Fatalf("leader's snapshot is at %d; it should have compacted past what %s holds", snap, f)
	}
	c.connect(f)
	c.propose("back", 3*time.Second) // waits for f too
	checkSameApplied(t, c, c.appliedCmds(leader))
	if c.restoreCount(f) == 0 {
		t.Fatalf("%s caught up without installing a snapshot", f)
	}
}

// The old leader and a follower are cut off together and log entries the
// rest never see. The majority commits far enough to compact past them.
// When the partition heals, the two must drop those entries and take the
// snapshot: nothing they logged alone may be applied anywhere.
func TestSnapshotReplacesConflictingLog(t *testing.T) {
	c := newClusterWith(t, 5, 44, smallSnapshots(10))
	c.propose("before", 3*time.Second)
	old := c.checkOneLeader()
	minority := []string{old, c.without(old)[0]}
	majority := c.without(minority...)
	c.partition(minority...)
	for i := range 5 {
		c.node(old).Propose([]byte(fmt.Sprintf("lost-%d", i)))
	}

	next := c.checkOneLeaderIn(majority)
	for _, id := range minority {
		c.disconnect(id) // keep c.propose on the majority side
	}
	proposeN(c, "majority", 30)
	if snap, _ := c.node(next).logBounds(); snap < 15 {
		t.Fatalf("new leader's snapshot is at %d, want compaction past the lost entries", snap)
	}

	c.heal()
	for _, id := range minority {
		c.connect(id)
	}
	c.propose("healed", 5*time.Second)
	ref := c.appliedCmds(next)
	for _, cmd := range ref {
		if len(cmd) > 5 && cmd[:5] == "lost-" {
			t.Fatalf("entry %q from the cut-off leader was applied", cmd)
		}
	}
	checkSameApplied(t, c, ref)
	for _, id := range minority {
		if c.restoreCount(id) == 0 {
			t.Fatalf("%s caught up without a snapshot", id)
		}
	}
}
