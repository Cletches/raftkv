package raft

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// --- receiving pieces -----------------------------------------------------

// piece is one InstallSnapshot RPC carrying data[off:end] of snap.
func piece(term uint64, snap Snapshot, data []byte, off, end int) *InstallSnapshotArgs {
	s := snap
	s.Data = data[off:end]
	return &InstallSnapshotArgs{Term: term, LeaderID: "b", Snapshot: s, Offset: uint64(off), Size: uint64(len(data)), More: end < len(data)}
}

func TestInstallSnapshotInPieces(t *testing.T) {
	data := []byte("the state machine at index four")
	snap := Snapshot{Index: 4, Term: 2, Membership: Membership{{ID: "a", Voter: true}, {ID: "b", Voter: true}, {ID: "c", Voter: true}}}

	t.Run("stored only after the last piece", func(t *testing.T) {
		ms := &memSnap{}
		n, _, _ := snapNode(t, &memLog{}, ms, 2)
		for _, r := range [][2]int{{0, 10}, {10, 20}} {
			if _, err := n.HandleInstallSnapshot(piece(2, snap, data, r[0], r[1])); err != nil {
				t.Fatalf("piece %v: %v", r, err)
			}
			if ms.saves != 0 || n.CommitIndex() != 0 {
				t.Fatalf("after piece %v: snapshot stored or committed before the last piece", r)
			}
		}
		if _, err := n.HandleInstallSnapshot(piece(2, snap, data, 20, len(data))); err != nil {
			t.Fatal(err)
		}
		if ms.saves != 1 || string(ms.snap.Data) != string(data) || ms.snap.Index != 4 || len(ms.snap.Membership) != 3 {
			t.Fatalf("stored snapshot = %+v (saves %d), want all of it", ms.snap, ms.saves)
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.commitIndex != 4 || n.pendingRestore == nil || string(n.pendingRestore.Data) != string(data) {
			t.Fatalf("commit %d, pending restore %+v; want 4 and the whole snapshot", n.commitIndex, n.pendingRestore)
		}
	})

	t.Run("pieces out of order are refused", func(t *testing.T) {
		ms := &memSnap{}
		n, _, _ := snapNode(t, &memLog{}, ms, 2)
		if _, err := n.HandleInstallSnapshot(piece(2, snap, data, 10, 20)); !errors.Is(err, ErrSnapshotOutOfOrder) {
			t.Fatalf("piece without a start = %v, want ErrSnapshotOutOfOrder", err)
		}
		if _, err := n.HandleInstallSnapshot(piece(2, snap, data, 0, 10)); err != nil {
			t.Fatal(err)
		}
		if _, err := n.HandleInstallSnapshot(piece(2, snap, data, 20, len(data))); !errors.Is(err, ErrSnapshotOutOfOrder) {
			t.Fatalf("piece past a gap = %v, want ErrSnapshotOutOfOrder", err)
		}
		other := snap
		other.Index = 5
		if _, err := n.HandleInstallSnapshot(piece(2, other, data, 10, 20)); !errors.Is(err, ErrSnapshotOutOfOrder) {
			t.Fatalf("piece of another snapshot = %v, want ErrSnapshotOutOfOrder", err)
		}
		if ms.saves != 0 {
			t.Fatal("stored a snapshot from pieces out of order")
		}
		// Starting again from the beginning works.
		for _, r := range [][2]int{{0, 15}, {15, len(data)}} {
			if _, err := n.HandleInstallSnapshot(piece(2, snap, data, r[0], r[1])); err != nil {
				t.Fatalf("piece %v after a restart: %v", r, err)
			}
		}
		if ms.saves != 1 || string(ms.snap.Data) != string(data) {
			t.Fatalf("stored %q, want the whole snapshot", ms.snap.Data)
		}
	})

	t.Run("short snapshot is refused", func(t *testing.T) {
		ms := &memSnap{}
		n, _, _ := snapNode(t, &memLog{}, ms, 2)
		if _, err := n.HandleInstallSnapshot(piece(2, snap, data, 0, 10)); err != nil {
			t.Fatal(err)
		}
		last := piece(2, snap, data, 10, 20)
		last.More = false // claims to be the end, 10 bytes short of Size
		if _, err := n.HandleInstallSnapshot(last); err == nil {
			t.Fatal("a snapshot shorter than its size was accepted")
		}
		if ms.saves != 0 || n.CommitIndex() != 0 {
			t.Fatal("a short snapshot was stored")
		}
	})

	t.Run("committed past it while receiving", func(t *testing.T) {
		ms := &memSnap{}
		n, _, _ := snapNode(t, &memLog{}, ms, 2)
		if _, err := n.HandleInstallSnapshot(piece(2, snap, data, 0, 10)); err != nil {
			t.Fatal(err)
		}
		mustAppend(t, n, AppendEntriesArgs{Term: 2, Entries: []LogEntry{e(1, 1, "a"), e(2, 1, "b"), e(3, 2, "c"), e(4, 2, "d"), e(5, 2, "e")}, LeaderCommit: 5})
		if _, err := n.HandleInstallSnapshot(piece(2, snap, data, 10, len(data))); err != nil {
			t.Fatal(err)
		}
		if ms.saves != 0 || len(logOf(n)) != 6 {
			t.Fatal("installed a snapshot older than what was committed while it arrived")
		}
	})
}

// --- sending pieces -------------------------------------------------------

// pieceTransport records the snapshot RPCs each node receives, and can
// refuse pieces like a node older than v1.8, or fail one piece.
type pieceTransport struct {
	Transport
	mu     *sync.Mutex
	got    map[string][]InstallSnapshotArgs // by receiver; Data not kept
	at     map[string][]time.Time           // when each was sent
	whole  map[string]bool                  // receivers that refuse pieces
	failAt map[string]uint64                // fail the first piece at this offset (>0) once
	// laterTerm receivers answer every piece, undelivered, with a later
	// term than the sender's.
	laterTerm map[string]bool
}

func (p *pieceTransport) InstallSnapshot(ctx context.Context, peer string, args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	p.mu.Lock()
	a := *args
	a.Snapshot.Data = nil
	p.got[peer] = append(p.got[peer], a)
	p.at[peer] = append(p.at[peer], time.Now())
	isPiece := args.Offset > 0 || args.More
	if isPiece && p.whole[peer] {
		p.mu.Unlock()
		return nil, ErrSnapshotChunksUnsupported
	}
	if isPiece && p.laterTerm[peer] {
		p.mu.Unlock()
		return &InstallSnapshotReply{Term: args.Term + 1}, nil
	}
	if off, ok := p.failAt[peer]; ok && args.Offset == off {
		delete(p.failAt, peer)
		p.mu.Unlock()
		return nil, errors.New("piece lost")
	}
	p.mu.Unlock()
	return p.Transport.InstallSnapshot(ctx, peer, args)
}

// received reports how many snapshot RPCs peer got, and how many of them
// were pieces of a larger snapshot.
func (p *pieceTransport) received(peer string) (rpcs, pieces int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, a := range p.got[peer] {
		rpcs++
		if a.Offset > 0 || a.More {
			pieces++
		}
	}
	return rpcs, pieces
}

// pieceCluster is a cluster that snapshots every 10 entries and sends
// snapshots 64 bytes at a time, through a pieceTransport.
func pieceCluster(t *testing.T, seed int64, setup func(*pieceTransport)) (*cluster, *pieceTransport) {
	pt := &pieceTransport{mu: &sync.Mutex{}, got: map[string][]InstallSnapshotArgs{}, at: map[string][]time.Time{}, whole: map[string]bool{}, failAt: map[string]uint64{}, laterTerm: map[string]bool{}}
	if setup != nil {
		setup(pt)
	}
	c := newClusterWith(t, 3, seed, func(cfg *Config) {
		cfg.SnapshotThreshold = 10
		cfg.SnapshotChunkSize = 64
		cfg.Transport = &pieceTransport{Transport: cfg.Transport, mu: pt.mu, got: pt.got, at: pt.at, whole: pt.whole, failAt: pt.failAt, laterTerm: pt.laterTerm}
	})
	return c, pt
}

// lagBehindSnapshot cuts a follower off while the leader writes past its
// snapshot threshold, then reconnects it, so it can only catch up through
// InstallSnapshot.
func lagBehindSnapshot(t *testing.T, c *cluster) (leader, f string) {
	t.Helper()
	c.propose("first", 3*time.Second)
	leader = c.checkOneLeader()
	f = c.without(leader)[0]
	c.disconnect(f)
	proposeN(c, "while-away", 40)
	if snap, _ := c.node(leader).logBounds(); snap < 20 {
		t.Fatalf("leader's snapshot is at %d; it should have compacted past %s", snap, f)
	}
	c.connect(f)
	c.propose("back", 3*time.Second) // waits for f too
	checkSameApplied(t, c, c.appliedCmds(leader))
	if c.restoreCount(f) == 0 {
		t.Fatalf("%s caught up without installing a snapshot", f)
	}
	return leader, f
}

// A snapshot larger than SnapshotChunkSize goes in pieces, and the
// follower ends up with all of it.
func TestLaggingFollowerGetsSnapshotInPieces(t *testing.T) {
	c, pt := pieceCluster(t, 51, nil)
	_, f := lagBehindSnapshot(t, c)
	if _, pieces := pt.received(f); pieces < 3 {
		t.Fatalf("%s got %d snapshot pieces; a snapshot of 40+ entries at 64 bytes a piece needs many", f, pieces)
	}
}

// A node that takes snapshots only whole (v1.7 and older) refuses the
// first piece; the leader sends it the whole snapshot instead.
func TestSnapshotFallsBackToWhole(t *testing.T) {
	var target string
	c, pt := pieceCluster(t, 52, nil)
	c.propose("first", 3*time.Second)
	leader := c.checkOneLeader()
	target = c.without(leader)[0]
	pt.mu.Lock()
	pt.whole[target] = true
	pt.mu.Unlock()

	c.disconnect(target)
	proposeN(c, "while-away", 40)
	c.connect(target)
	c.propose("back", 3*time.Second)
	checkSameApplied(t, c, c.appliedCmds(leader))
	if c.restoreCount(target) == 0 {
		t.Fatalf("%s caught up without installing a snapshot", target)
	}
	rpcs, pieces := pt.received(target)
	if pieces == 0 || rpcs <= pieces {
		t.Fatalf("%s got %d snapshot RPCs, %d of them pieces; want a refused piece, then a whole snapshot", target, rpcs, pieces)
	}
}

// A piece lost in the middle ends the send; the next one starts over from
// the beginning, after snapshotRetryInterval, and the follower installs
// nothing half-received.
func TestLostPieceRestartsSnapshot(t *testing.T) {
	var target string
	c, pt := pieceCluster(t, 53, nil)
	c.propose("first", 3*time.Second)
	leader := c.checkOneLeader()
	target = c.without(leader)[0]
	pt.mu.Lock()
	pt.failAt[target] = 128 // the third piece
	pt.mu.Unlock()

	c.disconnect(target)
	proposeN(c, "while-away", 40)
	c.connect(target)
	c.propose("back", 3*time.Second)
	checkSameApplied(t, c, c.appliedCmds(leader))

	pt.mu.Lock()
	defer pt.mu.Unlock()
	var failed, restarted time.Time
	for i, a := range pt.got[target] {
		switch {
		case a.Offset == 128 && failed.IsZero():
			failed = pt.at[target][i]
		case a.Offset == 0 && !failed.IsZero() && restarted.IsZero():
			restarted = pt.at[target][i]
		}
	}
	if failed.IsZero() || restarted.IsZero() {
		t.Fatalf("piece lost at %v, send restarted at %v; want both", failed, restarted)
	}
	if gap := restarted.Sub(failed); gap < snapshotRetryInterval*9/10 {
		t.Fatalf("send restarted %v after the lost piece; want it to wait %v", gap, snapshotRetryInterval)
	}
}

// --- AppendEntries batch size ---------------------------------------------

// appendSizer records the command bytes and entry count of every
// AppendEntries that carries entries.
type appendSizer struct {
	Transport
	mu      *sync.Mutex
	batches *[][2]int // bytes, entries
}

func (a *appendSizer) AppendEntries(ctx context.Context, peer string, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	if len(args.Entries) > 0 {
		size := 0
		for _, e := range args.Entries {
			size += len(e.Command)
		}
		a.mu.Lock()
		*a.batches = append(*a.batches, [2]int{size, len(args.Entries)})
		a.mu.Unlock()
	}
	return a.Transport.AppendEntries(ctx, peer, args)
}

// A follower catching up gets batches capped by MaxAppendBytes, not just
// by entry count, so large entries never add up to a message the
// transport can't carry. An entry larger than the cap still goes, alone.
func TestAppendBatchesCappedByBytes(t *testing.T) {
	var mu sync.Mutex
	var batches [][2]int
	c := newClusterWith(t, 3, 54, func(cfg *Config) {
		cfg.MaxAppendBytes = 100
		cfg.Transport = &appendSizer{Transport: cfg.Transport, mu: &mu, batches: &batches}
	})
	c.propose("first", 3*time.Second)
	leader := c.checkOneLeader()
	f := c.without(leader)[0]
	c.disconnect(f)
	var want []string
	for i := range 30 {
		cmd := fmt.Sprintf("entry-%02d-%s", i, strings.Repeat("x", 30)) // 39 bytes
		if i == 10 {
			cmd = strings.Repeat("big", 50) // 150 bytes, over the cap
		}
		if _, _, ok, err := c.node(leader).Propose([]byte(cmd)); !ok || err != nil {
			t.Fatalf("Propose %d: ok=%v err=%v", i, ok, err)
		}
		want = append(want, cmd)
	}
	c.connect(f)
	checkSameApplied(t, c, append([]string{"first"}, want...))

	mu.Lock()
	defer mu.Unlock()
	multi := 0
	for _, b := range batches {
		if b[0] > 100 && b[1] > 1 {
			t.Fatalf("a batch of %d entries carried %d bytes, over the 100-byte cap", b[1], b[0])
		}
		if b[1] > 1 {
			multi++
		}
	}
	if multi == 0 {
		t.Fatal("no batch carried more than one entry; the cap is cutting too much")
	}
}

// A reply from a later term ends the send at once: the leader steps down
// instead of sending the rest of the snapshot.
func TestLaterTermStopsSnapshotSend(t *testing.T) {
	c, pt := pieceCluster(t, 55, nil)
	c.propose("first", 3*time.Second)
	leader := c.checkOneLeader()
	target := c.without(leader)[0]
	c.disconnect(target)
	proposeN(c, "while-away", 40)
	pt.mu.Lock()
	pt.laterTerm[target] = true
	pt.mu.Unlock()
	term := c.term(leader)
	c.connect(target)

	waitFor(t, 3*time.Second, func() bool { return c.term(leader) > term },
		"%s to step down for the later term in a piece's reply", leader)
	pt.mu.Lock()
	defer pt.mu.Unlock()
	for _, a := range pt.got[target] {
		if a.Offset > 0 {
			t.Fatalf("%s was sent the piece at offset %d after a reply from a later term", target, a.Offset)
		}
	}
	if len(pt.got[target]) == 0 {
		t.Fatalf("%s was never sent a snapshot", target)
	}
}

// abortCounter is a SnapshotStreamer over a memSnap that counts the
// snapshots it was writing and had to discard.
type abortCounter struct {
	*memSnap
	aborts int
}

func (a *abortCounter) OpenSnapshot() (Snapshot, SnapshotReader, error) {
	return openSnapshot(a.memSnap)
}

func (a *abortCounter) CreateSnapshot(meta Snapshot, size uint64) (SnapshotWriter, error) {
	w, err := createSnapshot(a.memSnap, meta, size)
	return &countingWriter{SnapshotWriter: w, aborts: &a.aborts}, err
}

type countingWriter struct {
	SnapshotWriter
	aborts *int
}

func (w *countingWriter) Abort() { *w.aborts++; w.SnapshotWriter.Abort() }

// Stopping a node discards the snapshot it was receiving, so a file store
// doesn't keep a half-written snapshot open.
func TestStopDiscardsIncomingSnapshot(t *testing.T) {
	store := &abortCounter{memSnap: &memSnap{}}
	n, err := NewNode(Config{
		ID: "a", Peers: []string{"a", "b", "c"},
		Transport: noTransport{}, Stable: &memStable{term: 2}, Log: &memLog{}, Snapshots: store,
		TakeSnapshot:    func() ([]byte, error) { return nil, nil },
		RestoreSnapshot: func(Snapshot) error { return nil },
		Seed:            1,
	})
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("a snapshot in two pieces")
	if _, err := n.HandleInstallSnapshot(piece(2, Snapshot{Index: 4, Term: 2}, data, 0, 10)); err != nil {
		t.Fatal(err)
	}
	n.Stop()
	if store.aborts != 1 || store.saves != 0 {
		t.Fatalf("after Stop: %d aborts, %d saves; want the partial snapshot discarded", store.aborts, store.saves)
	}
}
