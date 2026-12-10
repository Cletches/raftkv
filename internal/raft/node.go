package raft

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"slices"
	"sync"
	"time"
)

// tickInterval is how often the background loop checks its timers. It is
// small next to the 150 ms minimum election timeout.
const tickInterval = 10 * time.Millisecond

// Node is one member of a Raft cluster.
//
// It covers leader election, log replication, the commit rule, and the
// apply loop. Client handling and the KV state machine sit on top of it
// (see DESIGN.md).
type Node struct {
	cfg Config
	// peers is every other member, voter or not: the nodes a leader
	// replicates to. It follows members.
	peers []string

	mu sync.Mutex

	// Durable state. Changed only through persistLocked, appendLocked, and
	// truncateLocked, which write to disk before memory, so the node never
	// acts on a term, vote, or entry that a crash could lose.
	currentTerm uint64
	votedFor    string
	// log[0] is a sentinel standing for everything the latest snapshot
	// covers: its Index and Term are the snapshot's (0 and 0 with no
	// snapshot). The entry at index i is log[i-log[0].Index]; use
	// entryLocked and termAtLocked rather than indexing directly.
	log []LogEntry

	// Membership (DESIGN.md, Membership changes). members is the latest
	// configuration in the log, committed or not; it takes effect as soon
	// as it is appended. membersIndex is the index of the entry it came
	// from, or log[0].Index if it came from the snapshot or Config.Peers.
	// snapMembers is the configuration as of log[0]: the snapshot's, or
	// the starting one from Config.Peers.
	members      Membership
	membersIndex uint64
	snapMembers  Membership

	// Volatile state.
	state       State
	leaderID    string
	commitIndex uint64
	lastApplied uint64

	// Leader-only state, reset on every election win.
	nextIndex  map[string]uint64
	matchIndex map[string]uint64

	// ReadIndex state (DESIGN.md, Reads). readSeq numbers leadership
	// checks: every AppendEntries carries the readSeq current when it was
	// sent, and ackedSeq holds the highest one each peer has answered in
	// this term. A read registered at seq s is confirmed once a majority,
	// counting the leader, has answered s or later.
	readSeq  uint64
	ackedSeq map[string]uint64
	reads    []*pendingRead
	// termCommitted is closed once this leader commits an entry from its
	// own term, or when it stops leading. Until then its commitIndex may
	// not cover everything earlier leaders committed, so reads wait.
	termCommitted chan struct{}

	// PreVote state (DESIGN.md, PreVote). preVoteRound numbers this
	// node's pre-vote rounds; hearing from a leader or starting a new
	// round bumps it, so replies to an abandoned round are ignored.
	preVoteRound uint64
	// lastLeaderContact is when this node last accepted AppendEntries from
	// a leader. Within ElectionTimeoutMin of it, the node refuses
	// pre-votes: it has a working leader and sees no reason to replace it.
	lastLeaderContact time.Time

	// Check-quorum state (leader only, DESIGN.md, Check-quorum): when each
	// peer last answered an AppendEntries in this term.
	lastAck map[string]time.Time

	// Snapshot state (DESIGN.md, Snapshots). pendingRestore is a snapshot
	// installed from the leader that the apply goroutine has yet to hand
	// to the state machine. sendingSnapshot holds, per peer, the
	// InstallSnapshot send in flight (leader only), so
	// heartbeats don't start a second copy. wholeSnapshots marks the
	// peers that only take snapshots whole (leader only). incoming is a
	// snapshot being received in pieces (follower).
	pendingRestore  *Snapshot
	sendingSnapshot map[string]*inFlight
	wholeSnapshots  map[string]bool
	// snapshotRetryAt is when a peer whose snapshot send failed may be
	// sent one again (leader only).
	snapshotRetryAt map[string]time.Time
	incoming        *incomingSnapshot
	// appendInFlight holds, per peer, the AppendEntries carrying entries
	// that is still in flight (leader
	// only). Until it returns, heartbeats to that peer go without entries,
	// so a slow transfer is not resent on every heartbeat.
	appendInFlight map[string]*inFlight

	// Leadership transfer (leader only, DESIGN.md, Leadership transfer).
	// transferTarget is the node being handed leadership, or "" when no
	// transfer is running; no entries are appended while it is set.
	// transferSent records that TimeoutNow has gone out, and the transfer
	// is abandoned at transferDeadline.
	transferTarget   string
	transferSent     bool
	transferDeadline time.Time

	electionDeadline time.Time
	nextHeartbeat    time.Time
	rng              *rand.Rand

	applyCh chan struct{} // wakes the apply loop; buffered, size 1
	stopped bool
	stopCh  chan struct{}
	// ctx is cancelled by Stop. Every outgoing RPC derives its context from
	// it, so Stop cuts in-flight calls short instead of waiting out the
	// RPC timeout.
	ctx    context.Context
	cancel context.CancelFunc
	// wg counts the two loops and every RPC goroutine. Add is only called
	// under mu while the node is running, and Stop sets stopped under mu
	// before it waits, so no Add can race with the Wait.
	wg sync.WaitGroup
}

// NewNode builds a node from its config and loads its durable state. It
// starts as a follower and does nothing until Start is called.
func NewNode(cfg Config) (*Node, error) {
	c, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	term, votedFor, err := c.Stable.LoadState()
	if err != nil {
		return nil, fmt.Errorf("raft: load state: %w", err)
	}
	var snap Snapshot
	if c.Snapshots != nil {
		if snap, err = c.Snapshots.LoadSnapshot(); err != nil {
			return nil, fmt.Errorf("raft: load snapshot: %w", err)
		}
	}
	if snap.Term > term {
		return nil, fmt.Errorf("raft: snapshot has term %d, newer than stored term %d", snap.Term, term)
	}
	stored, err := c.Log.Load()
	if err != nil {
		return nil, fmt.Errorf("raft: load log: %w", err)
	}
	keep, discard, err := reconcileLog(snap, stored, term)
	if err != nil {
		return nil, err
	}
	for _, e := range keep {
		if e.Type == EntryConfig {
			if _, err := DecodeMembership(e.Command); err != nil {
				return nil, fmt.Errorf("raft: log entry %d: %w", e.Index, err)
			}
		}
	}
	// Bring the log on disk in line, in case a crash came between saving
	// a snapshot and compacting the log. Compact also tells a store whose
	// log is empty where the next entry goes.
	if discard {
		if err := c.Log.TruncateFrom(stored[0].Index); err != nil {
			return nil, fmt.Errorf("raft: drop log that conflicts with the snapshot: %w", err)
		}
	}
	if snap.Index > 0 {
		if err := c.Log.Compact(snap.Index); err != nil {
			return nil, fmt.Errorf("raft: compact log: %w", err)
		}
		if err := c.RestoreSnapshot(snap); err != nil {
			return nil, fmt.Errorf("raft: restore snapshot at index %d: %w", snap.Index, err)
		}
	}
	log := make([]LogEntry, 1, len(keep)+1)
	log[0] = LogEntry{Index: snap.Index, Term: snap.Term}
	log = append(log, keep...)
	snapMembers := snap.Membership
	if len(snapMembers) == 0 {
		snapMembers = startingMembership(c)
	}
	n := &Node{
		cfg:         c,
		currentTerm: term,
		votedFor:    votedFor,
		log:         log,
		// Everything in the snapshot is committed and already applied.
		commitIndex: snap.Index,
		lastApplied: snap.Index,
		state:       Follower,
		rng:         rand.New(rand.NewSource(c.Seed)),
		applyCh:     make(chan struct{}, 1),
		stopCh:      make(chan struct{}),
		snapMembers: snapMembers,
	}
	n.ctx, n.cancel = context.WithCancel(context.Background())
	n.members, n.membersIndex = n.membershipAtLocked(n.lastLogIndexLocked())
	n.membersChangedLocked()
	n.resetElectionTimerLocked()
	return n, nil
}

// startingMembership is the configuration Config.Peers describes: every
// peer a voter.
func startingMembership(c Config) Membership {
	var m Membership
	for _, id := range c.Peers {
		m = m.with(Member{ID: id, Addr: c.PeerAddrs[id], Voter: true})
	}
	return m
}

// reconcileLog checks the stored log against the stored snapshot and
// returns the entries to keep: those after the snapshot. discard reports
// that the stored entries conflict with the snapshot and must all go.
//
// After a crash the log can still hold entries the snapshot covers (the
// node saved the snapshot but crashed before compacting), so those are
// dropped here. If the log holds the snapshot's last entry with a
// different term, its later entries came from a log the leader has
// overruled, and none can be kept (thesis section 5.3 / Figure 5.3).
func reconcileLog(snap Snapshot, stored []LogEntry, term uint64) (keep []LogEntry, discard bool, err error) {
	for i, e := range stored {
		if e.Index == 0 || (i > 0 && e.Index != stored[i-1].Index+1) {
			return nil, false, fmt.Errorf("raft: log entry %d has index %d after %d", i, e.Index, stored[max(i, 1)-1].Index)
		}
		if e.Term > term {
			return nil, false, fmt.Errorf("raft: log entry %d has term %d, newer than stored term %d", e.Index, e.Term, term)
		}
	}
	if len(stored) == 0 {
		return nil, false, nil
	}
	first, last := stored[0].Index, stored[len(stored)-1].Index
	switch {
	case first > snap.Index+1:
		return nil, false, fmt.Errorf("raft: log starts at entry %d, but the snapshot only covers through %d", first, snap.Index)
	case snap.Index < first:
		return stored, false, nil // first == snap.Index+1
	case snap.Index > last:
		return nil, false, nil // the snapshot covers the whole log
	case stored[snap.Index-first].Term != snap.Term:
		return nil, true, nil
	default:
		return stored[snap.Index-first+1:], false, nil
	}
}

// Start runs the background loops: one fires elections and heartbeats, the
// other applies committed entries.
func (n *Node) Start() {
	n.mu.Lock()
	n.resetElectionTimerLocked()
	n.mu.Unlock()

	n.wg.Add(2)
	go n.run()
	go n.applyLoop()
}

// Stop halts the node. It cancels every outgoing RPC and waits for both
// loops and all RPC goroutines to exit, so nothing the node started is
// still running when Stop returns. After Stop the RPC handlers return
// ErrStopped and Propose refuses. Stop is safe to call more than once.
func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	close(n.stopCh)
	n.cancel()
	n.dropIncomingLocked()
	n.endLeadershipLocked(ErrStopped)
	n.mu.Unlock()
	n.wg.Wait()
}

// Status reports the node's term, role, and the leader it knows of.
func (n *Node) Status() (term uint64, state State, leaderID string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm, n.state, n.leaderID
}

// CommitIndex reports the highest index the node knows is committed.
func (n *Node) CommitIndex() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.commitIndex
}

// ID returns the node's ID.
func (n *Node) ID() string { return n.cfg.ID }

// Propose appends a command to the leader's log and starts replicating it.
// It returns the index and term the entry got. A true isLeader does not
// mean the entry will commit: leadership can be lost first. Callers learn
// the outcome from Apply: the entry committed only if the entry applied at
// that index has the same term.
func (n *Node) Propose(cmd []byte) (index, term uint64, isLeader bool, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return 0, 0, false, ErrStopped
	}
	if n.state != Leader {
		return 0, 0, false, nil
	}
	if n.transferTarget != "" {
		return 0, 0, true, ErrTransferInProgress
	}
	e := LogEntry{Index: n.lastLogIndexLocked() + 1, Term: n.currentTerm, Command: cmd}
	if err := n.appendLocked([]LogEntry{e}); err != nil {
		return 0, 0, true, err
	}
	n.matchIndex[n.cfg.ID] = e.Index
	n.advanceCommitLocked() // a 1-node cluster commits on its own
	for _, peer := range n.peers {
		n.replicateLocked(peer)
	}
	return e.Index, e.Term, true, nil
}

// --- reads ---------------------------------------------------------------

// pendingRead is a ReadIndex call waiting for a majority to confirm that
// this node is still leader.
type pendingRead struct {
	index uint64
	seq   uint64
	done  chan error // buffered, size 1
}

// ReadIndex returns an index at which a linearizable read can be served
// without writing to the log (Raft thesis, section 6.4). Once the state
// machine has applied through the returned index, reading it reflects
// every write that committed before ReadIndex was called.
//
// Only the leader answers. Before returning it does two things. It waits
// until an entry from its own term has committed, so its commitIndex
// covers everything earlier leaders committed. Then it records that
// commitIndex and confirms it is still leader: a majority must answer an
// AppendEntries sent after the index was recorded. A leader cut off from
// a majority never confirms, so it can't serve a stale read; the call
// ends with the context instead.
//
// It returns ErrNotLeader if the node is not leader or stops leading
// first, ErrStopped after Stop, or the context's error.
func (n *Node) ReadIndex(ctx context.Context) (uint64, error) {
	n.mu.Lock()
	if err := n.waitTermCommitLocked(ctx); err != nil {
		n.mu.Unlock()
		return 0, err
	}

	n.readSeq++
	r := &pendingRead{index: n.commitIndex, seq: n.readSeq, done: make(chan error, 1)}
	n.reads = append(n.reads, r)
	n.confirmReadsLocked() // a 1-node cluster confirms on its own
	if len(n.reads) > 0 {
		// Every AppendEntries sent from here on carries the new readSeq,
		// and any answer to one in this term counts as a confirmation.
		n.broadcastLocked()
	}
	n.mu.Unlock()

	select {
	case err := <-r.done:
		if err != nil {
			return 0, err
		}
		return r.index, nil
	case <-ctx.Done():
		n.mu.Lock()
		n.reads = slices.DeleteFunc(n.reads, func(p *pendingRead) bool { return p == r })
		n.mu.Unlock()
		return 0, ctx.Err()
	}
}

// waitTermCommitLocked returns once this leader has committed an entry
// from its own term; until then its commitIndex may not cover everything
// earlier leaders committed. It releases the lock while it waits and
// returns with it held. It fails with ErrNotLeader if the node stops
// leading, ErrStopped after Stop, or the context's error.
func (n *Node) waitTermCommitLocked(ctx context.Context) error {
	for {
		if n.stopped {
			return ErrStopped
		}
		if n.state != Leader {
			return ErrNotLeader
		}
		if n.termAtLocked(n.commitIndex) == n.currentTerm {
			return nil
		}
		// Newly elected: wait for the no-op (or any entry of this term)
		// to commit, then check again.
		wait := n.termCommitted
		n.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			n.mu.Lock()
			return ctx.Err()
		}
		n.mu.Lock()
	}
}

// confirmReadsLocked completes every pending read that a majority,
// counting this leader, has confirmed.
func (n *Node) confirmReadsLocked() {
	if len(n.reads) == 0 {
		return
	}
	keep := n.reads[:0]
	for _, r := range n.reads {
		if n.quorumLocked(func(id string) bool { return id == n.cfg.ID || n.ackedSeq[id] >= r.seq }) {
			r.done <- nil
		} else {
			keep = append(keep, r)
		}
	}
	clear(n.reads[len(keep):])
	n.reads = keep
}

// endLeadershipLocked fails every pending read with err and wakes reads
// waiting for this term's first commit, so they see the node no longer
// leads. Call it whenever the node stops being leader, and on Stop.
func (n *Node) endLeadershipLocked(err error) {
	n.transferTarget = ""
	for _, r := range n.reads {
		r.done <- err
	}
	n.reads = nil
	if n.termCommitted != nil {
		close(n.termCommitted)
		n.termCommitted = nil
	}
}

func (n *Node) run() {
	defer n.wg.Done()
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case now := <-ticker.C:
			n.tick(now)
		}
	}
}

func (n *Node) tick(now time.Time) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	switch n.state {
	case Leader:
		if !n.cfg.DisableCheckQuorum && !n.quorumActiveLocked(now) {
			// Keep the term: nothing newer has been seen, and raising it
			// would disrupt the majority when the partition heals.
			n.logf("no majority heard from within %v; stepping down in term %d",
				n.cfg.ElectionTimeoutMax, n.currentTerm)
			n.stepDownLocked(n.currentTerm) // same term: nothing to persist
			n.leaderID = ""
			return
		}
		if n.transferTarget != "" && now.After(n.transferDeadline) {
			n.logf("leadership transfer to %s timed out; accepting requests again", n.transferTarget)
			n.transferTarget = ""
		}
		if !now.Before(n.nextHeartbeat) {
			n.broadcastLocked()
		}
	default:
		if !n.members.IsVoter(n.cfg.ID) {
			// A node outside the configuration, or not yet promoted to
			// voter, never campaigns. It waits for a leader to contact it.
			n.resetElectionTimerLocked()
			return
		}
		if !now.Before(n.electionDeadline) {
			if n.cfg.DisablePreVote {
				n.startElectionLocked()
			} else {
				n.startPreVoteLocked()
			}
		}
	}
}

// quorumActiveLocked reports whether a majority, counting this leader, has
// answered within ElectionTimeoutMax. Any answer in the current term
// counts, matching log or not: it shows the peer still accepts us.
func (n *Node) quorumActiveLocked(now time.Time) bool {
	return n.quorumLocked(func(id string) bool {
		return id == n.cfg.ID || now.Sub(n.lastAck[id]) < n.cfg.ElectionTimeoutMax
	})
}

// --- elections -----------------------------------------------------------

// startPreVoteLocked asks every peer whether it would vote for this node in
// the next term. Nothing changes here: no term, no vote, no role. Only
// when a majority says yes does the node start a real election, so a node
// that can't win (cut off, or behind on its log) never raises its term.
func (n *Node) startPreVoteLocked() {
	n.resetElectionTimerLocked() // no answer in time: try again
	n.preVoteRound++
	round := n.preVoteRound
	args := &RequestVoteArgs{
		Term:         n.currentTerm + 1,
		CandidateID:  n.cfg.ID,
		LastLogIndex: n.lastLogIndexLocked(),
		LastLogTerm:  n.lastLogTermLocked(),
		PreVote:      true,
	}
	granted := map[string]bool{n.cfg.ID: true} // our own; guarded by mu
	if n.quorumLocked(func(id string) bool { return granted[id] }) {
		n.startElectionLocked()
		return
	}
	n.logf("starting pre-vote for term %d", args.Term)
	for _, peer := range n.voterPeersLocked() {
		n.wg.Add(1)
		go n.requestPreVote(peer, args, round, granted)
	}
}

func (n *Node) requestPreVote(peer string, args *RequestVoteArgs, round uint64, granted map[string]bool) {
	defer n.wg.Done()
	ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout)
	defer cancel()
	reply, err := n.cfg.Transport.RequestVote(ctx, peer, args)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	// A refusal carries the peer's term; if it is newer, we were behind.
	// A grant can carry a newer term too, from a node that predates
	// PreVote and took this for a real vote; adopting it would push our
	// election a term further for nothing.
	if !reply.VoteGranted && reply.Term > n.currentTerm {
		n.stepDownLocked(reply.Term)
		return
	}
	// Ignore replies to a round we have abandoned, or that no longer
	// matches our term.
	if !reply.VoteGranted || round != n.preVoteRound || n.state == Leader || n.currentTerm+1 != args.Term {
		return
	}
	granted[peer] = true
	if n.quorumLocked(func(id string) bool { return granted[id] }) {
		n.preVoteRound++ // later grants for this round change nothing
		n.startElectionLocked()
	}
}

func (n *Node) startElectionLocked() {
	term := n.currentTerm + 1
	if err := n.persistLocked(term, n.cfg.ID); err != nil {
		// We could not record our own vote, so we must not ask for others.
		// Try again after another timeout.
		n.logf("persist before election failed: %v", err)
		n.resetElectionTimerLocked()
		return
	}
	n.state = Candidate
	n.leaderID = ""
	n.resetElectionTimerLocked()
	n.logf("starting election for term %d", term)

	args := &RequestVoteArgs{
		Term:         term,
		CandidateID:  n.cfg.ID,
		LastLogIndex: n.lastLogIndexLocked(),
		LastLogTerm:  n.lastLogTermLocked(),
	}
	granted := map[string]bool{n.cfg.ID: true} // our own; guarded by mu
	if n.quorumLocked(func(id string) bool { return granted[id] }) {
		n.becomeLeaderLocked()
		return
	}
	for _, peer := range n.voterPeersLocked() {
		n.wg.Add(1)
		go n.requestVote(peer, args, granted)
	}
}

func (n *Node) requestVote(peer string, args *RequestVoteArgs, granted map[string]bool) {
	defer n.wg.Done()
	ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout)
	defer cancel()
	reply, err := n.cfg.Transport.RequestVote(ctx, peer, args)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	if reply.Term > n.currentTerm {
		n.stepDownLocked(reply.Term)
		return
	}
	// Ignore replies to an election we are no longer running.
	if n.state != Candidate || n.currentTerm != args.Term || !reply.VoteGranted {
		return
	}
	granted[peer] = true
	if n.quorumLocked(func(id string) bool { return granted[id] }) {
		n.becomeLeaderLocked()
	}
}

func (n *Node) becomeLeaderLocked() {
	n.state = Leader
	n.leaderID = n.cfg.ID
	n.logf("became leader for term %d", n.currentTerm)

	last := n.lastLogIndexLocked()
	n.nextIndex = make(map[string]uint64, len(n.peers))
	n.matchIndex = make(map[string]uint64, len(n.peers)+1)
	for _, p := range n.peers {
		n.nextIndex[p] = last + 1
		n.matchIndex[p] = 0
	}
	n.matchIndex[n.cfg.ID] = last
	// Acknowledgements from an earlier term must not confirm reads in
	// this one.
	n.ackedSeq = make(map[string]uint64, len(n.peers))
	n.termCommitted = make(chan struct{})
	// Check-quorum gives every peer a full window from the moment we win.
	now := time.Now()
	n.lastAck = make(map[string]time.Time, len(n.peers))
	for _, p := range n.peers {
		n.lastAck[p] = now
	}
	n.sendingSnapshot = make(map[string]*inFlight, len(n.peers))
	n.wholeSnapshots = make(map[string]bool, len(n.peers))
	n.snapshotRetryAt = make(map[string]time.Time, len(n.peers))
	n.appendInFlight = make(map[string]*inFlight, len(n.peers))

	// A no-op in the new term lets entries from earlier terms commit
	// without waiting for a client write (DESIGN.md, leader rule 5).
	noop := LogEntry{Index: last + 1, Term: n.currentTerm}
	if err := n.appendLocked([]LogEntry{noop}); err != nil {
		// Without it on disk we cannot lead safely. Step back and let the
		// election timer try again.
		n.logf("persist no-op failed: %v", err)
		n.endLeadershipLocked(ErrNotLeader)
		n.state = Follower
		n.leaderID = ""
		n.resetElectionTimerLocked()
		return
	}
	n.matchIndex[n.cfg.ID] = noop.Index
	n.advanceCommitLocked()
	n.broadcastLocked()
}

// quorumLocked reports whether a majority of the voting members satisfy
// ok. Non-voters never count, and neither does this node unless it votes:
// a leader that is removing itself still leads until the change commits,
// but no longer counts toward majorities (thesis section 4.2.2).
func (n *Node) quorumLocked(ok func(id string) bool) bool {
	voters, yes := 0, 0
	for _, m := range n.members {
		if !m.Voter {
			continue
		}
		voters++
		if ok(m.ID) {
			yes++
		}
	}
	return voters > 0 && yes > voters/2
}

// voterPeersLocked returns the other voting members: the nodes asked for
// votes.
func (n *Node) voterPeersLocked() []string {
	var out []string
	for _, m := range n.members {
		if m.Voter && m.ID != n.cfg.ID {
			out = append(out, m.ID)
		}
	}
	return out
}

// --- replication ---------------------------------------------------------

// broadcastLocked sends every follower whatever it is missing, or an empty
// heartbeat if it is up to date.
func (n *Node) broadcastLocked() {
	n.nextHeartbeat = time.Now().Add(n.cfg.HeartbeatInterval)
	for _, peer := range n.peers {
		n.replicateLocked(peer)
	}
}

// replicateLocked sends one AppendEntries to peer, starting at its
// nextIndex, in the background (DESIGN.md, Flow control).
//
// Entries and snapshots can be large, so they get a timeout scaled to
// their size (transferTimeoutLocked), go out one at a time per peer, and
// only to a peer that has answered within ElectionTimeoutMax. A transfer
// already in flight to a peer that has since gone quiet is cancelled: a
// transfer sent into a partition would otherwise hang for its whole
// timeout and hold up the next one that long after the peer returns.
// Every call still sends something: when a transfer can't go, it sends a
// heartbeat (no entries), which keeps the peer from timing out and, once
// answered, marks it reachable again.
func (n *Node) replicateLocked(peer string) {
	next := n.nextIndex[peer]
	last := n.lastLogIndexLocked()
	if next < 1 {
		next = 1
	}
	if next > last+1 {
		next = last + 1
	}
	reachable := time.Since(n.lastAck[peer]) < n.cfg.ElectionTimeoutMax
	if !reachable {
		n.appendInFlight[peer].stop()
		n.sendingSnapshot[peer].stop()
	}
	heartbeatOnly := !reachable || n.appendInFlight[peer] != nil
	base := n.log[0].Index
	if next <= base {
		// The entries this peer needs were compacted into the snapshot.
		if reachable {
			n.sendSnapshotLocked(peer) // no-op if one is in flight
		}
		// Heartbeat from just after the snapshot. If the peer already
		// holds entry base, this succeeds and no snapshot is needed.
		next = base + 1
		heartbeatOnly = true
	}
	end := min(last+1, next+uint64(n.cfg.MaxEntriesPerAppend))
	if heartbeatOnly {
		end = next
	}
	// Cap the batch's bytes too, so it stays far below the transport's
	// message limit however large the entries are. The first entry
	// always goes, so even one larger than the cap gets through.
	for i, bytes := next, 0; i < end; i++ {
		bytes += len(n.log[i-base].Command)
		if bytes > n.cfg.MaxAppendBytes && i > next {
			end = i
			break
		}
	}
	args := &AppendEntriesArgs{
		Term:         n.currentTerm,
		LeaderID:     n.cfg.ID,
		PrevLogIndex: next - 1,
		PrevLogTerm:  n.termAtLocked(next - 1),
		// Copy: the slice is read after the lock is released.
		Entries:      append([]LogEntry(nil), n.log[next-base:end-base]...),
		LeaderCommit: n.commitIndex,
	}
	timeout := n.cfg.RPCTimeout
	if len(args.Entries) > 0 {
		size := 0
		for _, e := range args.Entries {
			size += len(e.Command) + 16 // index and term
		}
		timeout = n.transferTimeoutLocked(size)
	}
	ctx, cancel := context.WithTimeout(n.ctx, timeout)
	var f *inFlight // only sends with entries are tracked
	if len(args.Entries) > 0 {
		f = &inFlight{cancel}
		n.appendInFlight[peer] = f
	}
	n.wg.Add(1)
	go n.sendAppend(ctx, cancel, f, peer, args, n.readSeq)
}

// transferTimeoutLocked is how long an RPC carrying size bytes may take:
// the RPC timeout, plus the time to send size bytes at MinTransferRate.
// Small batches keep a timeout close to RPCTimeout, so a lost one is
// retried quickly; large ones get as long as a slow link needs.
func (n *Node) transferTimeoutLocked(size int) time.Duration {
	return n.cfg.RPCTimeout + time.Duration(float64(size)/float64(n.cfg.MinTransferRate)*float64(time.Second))
}

// sendAppend sends args to peer and handles the reply. readSeq is the
// node's readSeq when args was built; an answer in this term confirms
// leadership for every read registered at or before it. f is its entry
// in appendInFlight, or nil if it carries no entries.
func (n *Node) sendAppend(ctx context.Context, cancel context.CancelFunc, f *inFlight, peer string, args *AppendEntriesArgs, readSeq uint64) {
	defer n.wg.Done()
	defer cancel()
	reply, err := n.cfg.Transport.AppendEntries(ctx, peer, args)

	n.mu.Lock()
	defer n.mu.Unlock()
	if f != nil && n.appendInFlight[peer] == f {
		delete(n.appendInFlight, peer)
	}
	if n.stopped || err != nil {
		return // the next heartbeat retries
	}
	if reply.Term > n.currentTerm {
		n.stepDownLocked(reply.Term)
		return
	}
	// Ignore replies from an earlier term, after losing leadership, or
	// from a peer that has since left the configuration.
	if n.state != Leader || n.currentTerm != args.Term || !n.isPeerLocked(peer) {
		return
	}
	// The peer answered in our term, so it still accepts us as leader,
	// whether or not its log matched. That is what confirms reads and
	// keeps check-quorum satisfied.
	n.lastAck[peer] = time.Now()
	if readSeq > n.ackedSeq[peer] {
		n.ackedSeq[peer] = readSeq
		n.confirmReadsLocked()
	}
	if reply.Success {
		match := args.PrevLogIndex + uint64(len(args.Entries))
		// Replies can arrive out of order; never move backwards.
		if match > n.matchIndex[peer] {
			n.matchIndex[peer] = match
		}
		if match+1 > n.nextIndex[peer] {
			n.nextIndex[peer] = match + 1
		}
		n.advanceCommitLocked()
		if peer == n.transferTarget {
			n.maybeTimeoutNowLocked()
		}
		// More to send, and no transfer in flight that will carry it.
		// Checking keeps a heartbeat's reply from triggering another
		// heartbeat while a transfer is still under way.
		if n.nextIndex[peer] <= n.lastLogIndexLocked() && n.appendInFlight[peer] == nil {
			n.replicateLocked(peer)
		}
		return
	}
	// The consistency check failed: back up one entry and retry right away.
	// Only react if nextIndex still points where this request did, so a
	// stale rejection doesn't push it back twice.
	if n.nextIndex[peer] == args.PrevLogIndex+1 && args.PrevLogIndex > 0 {
		n.nextIndex[peer] = args.PrevLogIndex
		n.replicateLocked(peer)
	}
}

// sendSnapshotLocked starts sending the latest snapshot to peer, unless a
// send is already in flight.
func (n *Node) sendSnapshotLocked(peer string) {
	if n.sendingSnapshot[peer] != nil || time.Now().Before(n.snapshotRetryAt[peer]) {
		return
	}
	// The timeout depends on the snapshot's size, known only once it is
	// read; replicateLocked can cancel through this context before then.
	ctx, cancel := context.WithCancel(n.ctx)
	f := &inFlight{cancel}
	n.sendingSnapshot[peer] = f
	n.wg.Add(1)
	chunk := uint64(n.cfg.SnapshotChunkSize)
	if n.wholeSnapshots[peer] {
		chunk = 0 // all of it
	}
	go n.sendSnapshot(ctx, f, peer, n.currentTerm, chunk, n.readSeq)
}

// inFlight is an RPC to a peer that is still running: an entry in
// appendInFlight or sendingSnapshot. Each send has its own, so the
// goroutine running it clears only its own entry, not one a later send
// to the same peer made after this one was cancelled.
type inFlight struct {
	cancel context.CancelFunc
}

// stop cancels the RPC, if there is one.
func (f *inFlight) stop() {
	if f != nil {
		f.cancel()
	}
}

// snapshotRetryInterval is how long a leader waits before sending a
// snapshot again to a peer after a failed send.
const snapshotRetryInterval = time.Second

// errSnapshotSendStopped ends a snapshot send whose leadership is over.
var errSnapshotSendStopped = errors.New("raft: snapshot send stopped")

// sendSnapshot sends the latest snapshot to peer, chunk bytes of data per
// RPC (0: all in one). It reads the store without the lock: whatever
// snapshot is stored is committed state, so a newer one than the caller
// saw is just as good. Pieces are read from the store one at a time, so a
// store that streams never holds the whole snapshot in memory.
func (n *Node) sendSnapshot(ctx context.Context, f *inFlight, peer string, term, chunk, readSeq uint64) {
	defer n.wg.Done()
	defer f.cancel()
	snap, r, err := openSnapshot(n.cfg.Snapshots)
	if err == nil && r == nil {
		err = errors.New("raft: no snapshot to send")
	}
	var reply *InstallSnapshotReply
	if err == nil {
		defer r.Close()
		reply, err = n.sendSnapshotPieces(ctx, peer, term, chunk, snap, r)
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	// A send cancelled because peer left, or from an earlier leadership,
	// is no longer the entry; it must not touch a later send's state.
	if n.sendingSnapshot[peer] == f {
		delete(n.sendingSnapshot, peer)
		switch {
		case errors.Is(err, ErrSnapshotChunksUnsupported):
			n.wholeSnapshots[peer] = true // the next heartbeat retries, whole
		case err != nil && !errors.Is(err, errSnapshotSendStopped):
			// Each try reads the whole snapshot from disk: don't let a
			// peer that keeps failing cost one every heartbeat.
			n.snapshotRetryAt[peer] = time.Now().Add(snapshotRetryInterval)
		}
	}
	if n.stopped || err != nil {
		if err != nil && !errors.Is(err, errSnapshotSendStopped) && ctx.Err() == nil {
			n.logf("send snapshot at %d to %s: %v", snap.Index, peer, err)
		}
		return // the next heartbeat retries
	}
	if reply.Term > n.currentTerm {
		n.stepDownLocked(reply.Term)
		return
	}
	if n.state != Leader || n.currentTerm != term || !n.isPeerLocked(peer) {
		return
	}
	// As with AppendEntries, any answer in our term confirms leadership.
	n.lastAck[peer] = time.Now()
	if readSeq > n.ackedSeq[peer] {
		n.ackedSeq[peer] = readSeq
		n.confirmReadsLocked()
	}
	// The peer now holds everything the snapshot covers: either it
	// installed it, or it had already committed that far.
	if snap.Index > n.matchIndex[peer] {
		n.matchIndex[peer] = snap.Index
	}
	if snap.Index+1 > n.nextIndex[peer] {
		n.nextIndex[peer] = snap.Index + 1
	}
	n.advanceCommitLocked()
	if peer == n.transferTarget {
		n.maybeTimeoutNowLocked()
	}
	if n.nextIndex[peer] <= n.lastLogIndexLocked() && n.appendInFlight[peer] == nil {
		n.replicateLocked(peer)
	}
}

// sendSnapshotPieces sends snap's data from r to peer in order, chunk
// bytes per RPC, and returns the reply to the last piece, or to the first
// from a later term, which the caller steps down for. The end of this
// leadership stops the send too.
func (n *Node) sendSnapshotPieces(ctx context.Context, peer string, term, chunk uint64, snap Snapshot, r SnapshotReader) (*InstallSnapshotReply, error) {
	size := r.Size()
	if chunk == 0 {
		chunk = max(size, 1)
	}
	for off := uint64(0); ; {
		end := min(size, off+chunk)
		buf := make([]byte, end-off)
		if _, err := r.ReadAt(buf, int64(off)); err != nil && !(errors.Is(err, io.EOF) && end == size) {
			return nil, fmt.Errorf("read snapshot: %w", err)
		}
		args := &InstallSnapshotArgs{Term: term, LeaderID: n.cfg.ID, Snapshot: snap, More: end < size}
		args.Snapshot.Data = buf
		if args.More || off > 0 {
			args.Offset, args.Size = off, size
		}
		n.mu.Lock()
		timeout := n.transferTimeoutLocked(len(buf))
		n.mu.Unlock()
		rctx, rcancel := context.WithTimeout(ctx, timeout)
		reply, err := n.cfg.Transport.InstallSnapshot(rctx, peer, args)
		rcancel()
		if err != nil || !args.More || reply.Term > term {
			return reply, err
		}
		n.mu.Lock()
		over := n.stopped || n.state != Leader || n.currentTerm != term
		n.mu.Unlock()
		if over {
			return nil, errSnapshotSendStopped
		}
		off = end
	}
}

// advanceCommitLocked moves commitIndex to the highest index stored on a
// majority, but only through an entry of the current term. That term check
// is the Figure 8 rule: counting replicas of an older-term entry is not
// enough, because a later leader could still overwrite it.
func (n *Node) advanceCommitLocked() {
	for idx := n.lastLogIndexLocked(); idx > n.commitIndex; idx-- {
		if n.termAtLocked(idx) != n.currentTerm {
			// Earlier indexes are older terms too (terms never decrease
			// along the log), so none of them can be committed by count.
			return
		}
		if n.quorumLocked(func(id string) bool { return n.matchIndex[id] >= idx }) {
			n.setCommitLocked(idx)
			return
		}
	}
}

func (n *Node) setCommitLocked(idx uint64) {
	if idx <= n.commitIndex {
		return
	}
	n.commitIndex = idx
	select {
	case n.applyCh <- struct{}{}:
	default: // already signalled
	}
	if n.state == Leader && n.termCommitted != nil && n.termAtLocked(idx) == n.currentTerm {
		close(n.termCommitted) // reads can now trust commitIndex
		n.termCommitted = nil
	}
	if n.state == Leader && n.membersIndex <= n.commitIndex && !n.members.IsVoter(n.cfg.ID) {
		// The configuration that removed this leader has committed. The
		// others go on without it (thesis section 4.2.2), and the most
		// up-to-date one is told to take over at once.
		n.handOffLocked()
	}
}

// --- apply loop ----------------------------------------------------------

func (n *Node) applyLoop() {
	defer n.wg.Done()
	for {
		select {
		case <-n.stopCh:
			return
		case <-n.applyCh:
		}
		n.mu.Lock()
		restore := n.pendingRestore
		n.pendingRestore = nil
		var batch []LogEntry
		if n.commitIndex > n.lastApplied {
			base := n.log[0].Index
			batch = append(batch, n.log[n.lastApplied+1-base:n.commitIndex+1-base]...)
			n.lastApplied = n.commitIndex
		}
		n.mu.Unlock()

		// The state machine is only touched here, without the lock, so a
		// slow one can't stall elections or replication. Order is safe:
		// only this goroutine applies, restores and snapshots. A restore
		// comes first: the batch, if any, starts right after it.
		if restore != nil {
			if err := n.cfg.RestoreSnapshot(*restore); err != nil {
				// Carrying on would apply later entries to the wrong
				// state and serve wrong reads.
				panic(fmt.Sprintf("raft: %s could not restore the snapshot at index %d: %v", n.cfg.ID, restore.Index, err))
			}
		}
		for _, e := range batch {
			select {
			case <-n.stopCh:
				return
			default:
			}
			if n.cfg.Apply != nil {
				n.cfg.Apply(e)
			}
		}
		if len(batch) > 0 {
			n.maybeSnapshot(batch[len(batch)-1])
		}
	}
}

// maybeSnapshot takes a snapshot at last, the entry just applied, once
// SnapshotThreshold entries have been applied since the previous one. It
// runs on the apply goroutine, so the state machine is exactly at last.
func (n *Node) maybeSnapshot(last LogEntry) {
	if n.cfg.Snapshots == nil {
		return
	}
	n.mu.Lock()
	due := last.Index >= n.log[0].Index+n.cfg.SnapshotThreshold
	n.mu.Unlock()
	if !due {
		return
	}
	data, err := n.cfg.TakeSnapshot()
	if err != nil {
		n.logf("take snapshot at %d failed: %v", last.Index, err)
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	// A snapshot from the leader may have been installed meanwhile; it is
	// always newer than anything applied.
	if n.stopped || last.Index <= n.log[0].Index {
		return
	}
	// Save the snapshot before compacting: until it is durable, the log
	// is the only record of these entries. Both happen under the lock so
	// an installed snapshot can't be overwritten by this older one.
	members, _ := n.membershipAtLocked(last.Index)
	if err := n.cfg.Snapshots.SaveSnapshot(Snapshot{Index: last.Index, Term: last.Term, Membership: members, Data: data}); err != nil {
		n.logf("save snapshot at %d failed: %v", last.Index, err)
		return
	}
	if err := n.compactLocked(last.Index, true, members); err != nil {
		n.logf("compact log through %d failed: %v", last.Index, err)
		return
	}
	n.logf("snapshot at index %d; log compacted", last.Index)
}

// compactLocked drops every entry through index, on disk and then in
// memory. With keepSuffix false, every entry after index goes too: they
// conflict with a snapshot from the leader. The entry at index (or, if
// the log is too short, the snapshot) becomes the new sentinel, and
// members, the configuration as of index, is remembered in its place.
func (n *Node) compactLocked(index uint64, keepSuffix bool, members Membership) error {
	base := n.log[0].Index
	var keep []LogEntry
	sentinelTerm := uint64(0)
	if keepSuffix {
		keep = n.log[index-base+1:]
		sentinelTerm = n.termAtLocked(index)
	} else if err := n.cfg.Log.TruncateFrom(base + 1); err != nil {
		return err
	}
	if err := n.cfg.Log.Compact(index); err != nil {
		return err
	}
	log := make([]LogEntry, 1, len(keep)+1)
	log[0] = LogEntry{Index: index, Term: sentinelTerm}
	n.log = append(log, keep...)
	n.snapMembers = members
	n.refreshMembersLocked()
	return nil
}

// --- RPC handlers --------------------------------------------------------

// HandleRequestVote processes a vote request from a candidate.
func (n *Node) HandleRequestVote(args *RequestVoteArgs) (*RequestVoteReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return nil, ErrStopped
	}

	if args.PreVote {
		return n.preVoteReplyLocked(args), nil
	}

	if args.Term < n.currentTerm {
		return &RequestVoteReply{Term: n.currentTerm}, nil
	}
	if args.Term > n.currentTerm {
		if err := n.stepDownLocked(args.Term); err != nil {
			return nil, err
		}
	}

	canVote := n.votedFor == "" || n.votedFor == args.CandidateID
	if !canVote || !n.candidateLogUpToDateLocked(args.LastLogIndex, args.LastLogTerm) {
		return &RequestVoteReply{Term: n.currentTerm}, nil
	}

	// The vote must be durable before we reply, or a crash and restart
	// could let us vote twice in this term.
	if err := n.persistLocked(n.currentTerm, args.CandidateID); err != nil {
		return nil, err
	}
	n.resetElectionTimerLocked()
	return &RequestVoteReply{Term: n.currentTerm, VoteGranted: true}, nil
}

// preVoteReplyLocked answers a pre-vote: would this node vote for the
// candidate if it stood in args.Term? It changes no state at all: no
// term, no vote, no timer. A pre-vote promises nothing, so nothing needs
// to be durable.
func (n *Node) preVoteReplyLocked(args *RequestVoteArgs) *RequestVoteReply {
	no := &RequestVoteReply{Term: n.currentTerm}
	switch {
	case args.Term <= n.currentTerm:
		// The candidate is behind; our term in the reply catches it up.
		return no
	case n.state == Leader:
		return no
	case time.Since(n.lastLeaderContact) < n.cfg.ElectionTimeoutMin:
		// We heard from a leader moments ago. The candidate's trouble is
		// its own link, not the leader.
		return no
	case !n.candidateLogUpToDateLocked(args.LastLogIndex, args.LastLogTerm):
		return no
	}
	return &RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
}

// HandleAppendEntries processes an AppendEntries call from a leader.
func (n *Node) HandleAppendEntries(args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return nil, ErrStopped
	}

	if args.Term < n.currentTerm {
		return &AppendEntriesReply{Term: n.currentTerm}, nil
	}
	if args.Term > n.currentTerm {
		if err := n.stepDownLocked(args.Term); err != nil {
			return nil, err
		}
	}
	if n.state == Leader {
		// Two leaders in one term would break Election Safety.
		panic(fmt.Sprintf("raft: %s got AppendEntries from %s as leader of term %d",
			n.cfg.ID, args.LeaderID, n.currentTerm))
	}
	// A valid leader exists for this term.
	n.state = Follower
	n.leaderID = args.LeaderID
	n.resetElectionTimerLocked()
	n.lastLeaderContact = time.Now()
	n.preVoteRound++ // abandon any pre-vote in progress

	// Consistency check: we must hold the entry just before the new ones.
	// Entries at or below our snapshot are committed, so they match the
	// leader's by definition; skip those rather than check them.
	entries := args.Entries
	if base := n.log[0].Index; args.PrevLogIndex < base {
		skip := min(base-args.PrevLogIndex, uint64(len(entries)))
		entries = entries[skip:]
	} else if args.PrevLogIndex > n.lastLogIndexLocked() || n.termAtLocked(args.PrevLogIndex) != args.PrevLogTerm {
		return &AppendEntriesReply{Term: n.currentTerm}, nil
	}

	// Skip entries we already have. Truncate only at a real conflict (same
	// index, different term): a delayed, stale request whose entries all
	// match must not cut off entries that came after it.
	newEntries := entries
	for i, e := range entries {
		if e.Index > n.lastLogIndexLocked() {
			newEntries = entries[i:]
			break
		}
		if n.termAtLocked(e.Index) != e.Term {
			if e.Index <= n.commitIndex {
				panic(fmt.Sprintf("raft: %s asked to overwrite committed entry %d", n.cfg.ID, e.Index))
			}
			if err := n.truncateLocked(e.Index); err != nil {
				return nil, err
			}
			newEntries = entries[i:]
			break
		}
		newEntries = nil
	}
	if err := n.appendLocked(newEntries); err != nil {
		return nil, err
	}

	// Everything up to the last entry in this request now matches the
	// leader, so it is safe to commit up to there.
	lastNew := args.PrevLogIndex + uint64(len(args.Entries))
	n.setCommitLocked(min(args.LeaderCommit, lastNew))
	return &AppendEntriesReply{Term: n.currentTerm, Success: true}, nil
}

// HandleInstallSnapshot processes a snapshot sent by the leader to a
// follower that needs entries the leader has compacted away.
func (n *Node) HandleInstallSnapshot(args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return nil, ErrStopped
	}
	if n.cfg.Snapshots == nil {
		return nil, errors.New("raft: snapshots are not enabled on this node")
	}

	if args.Term < n.currentTerm {
		return &InstallSnapshotReply{Term: n.currentTerm}, nil
	}
	if args.Term > n.currentTerm {
		if err := n.stepDownLocked(args.Term); err != nil {
			return nil, err
		}
	}
	if n.state == Leader {
		panic(fmt.Sprintf("raft: %s got InstallSnapshot from %s as leader of term %d",
			n.cfg.ID, args.LeaderID, n.currentTerm))
	}
	n.state = Follower
	n.leaderID = args.LeaderID
	n.resetElectionTimerLocked()
	n.lastLeaderContact = time.Now()
	n.preVoteRound++

	reply := &InstallSnapshotReply{Term: n.currentTerm}
	snap := args.Snapshot
	if snap.Index <= n.commitIndex {
		// We already hold everything it covers, committed. Installing it
		// would move the state machine backwards.
		n.dropIncomingLocked()
		return reply, nil
	}
	whole := args.Offset == 0 && !args.More
	size := args.Size
	if whole && size == 0 {
		size = uint64(len(snap.Data))
	}
	if args.Offset == 0 {
		n.dropIncomingLocked()
		w, err := createSnapshot(n.cfg.Snapshots, snap, size)
		if err != nil {
			return nil, err
		}
		n.incoming = &incomingSnapshot{index: snap.Index, term: snap.Term, size: size, w: w}
	}
	in := n.incoming
	if in == nil || in.index != snap.Index || in.term != snap.Term || in.size != size || in.next != args.Offset {
		return nil, ErrSnapshotOutOfOrder
	}
	if _, err := in.w.Write(snap.Data); err != nil {
		n.dropIncomingLocked()
		return nil, err
	}
	in.next += uint64(len(snap.Data))
	if args.More {
		return reply, nil
	}
	// The last piece. Durable first: once the log is cut, the snapshot is
	// the only record.
	n.incoming = nil
	if err := in.w.Commit(); err != nil {
		return nil, err
	}
	if !whole {
		// The state machine takes its image in memory: read back what was
		// just stored.
		stored, err := n.cfg.Snapshots.LoadSnapshot()
		if err != nil {
			return nil, err
		}
		if stored.Index != snap.Index || stored.Term != snap.Term {
			return nil, fmt.Errorf("raft: stored snapshot is at %d/%d, not the %d/%d just received", stored.Index, stored.Term, snap.Index, snap.Term)
		}
		snap = stored
	}
	// If our log holds the snapshot's last entry, everything up to it
	// matches the leader and the entries after it can stay. Otherwise
	// none of our log can be trusted against the snapshot.
	keep := snap.Index <= n.lastLogIndexLocked() && n.termAtLocked(snap.Index) == snap.Term
	members := snap.Membership
	if len(members) == 0 {
		// From a leader that predates membership changes: its
		// configuration never changed, so ours is still right.
		members, _ = n.membershipAtLocked(min(snap.Index, n.lastLogIndexLocked()))
	}
	if err := n.compactLocked(snap.Index, keep, members); err != nil {
		return nil, err
	}
	n.log[0].Term = snap.Term
	n.commitIndex = snap.Index
	n.lastApplied = snap.Index // the apply loop restores before applying more
	n.pendingRestore = &snap
	select {
	case n.applyCh <- struct{}{}:
	default:
	}
	n.logf("installed snapshot at index %d from %s", snap.Index, args.LeaderID)
	return reply, nil
}

// incomingSnapshot is a snapshot being received in pieces: the next
// piece must start at next.
type incomingSnapshot struct {
	index, term uint64
	size, next  uint64
	w           SnapshotWriter
}

// dropIncomingLocked discards a snapshot being received, if any.
func (n *Node) dropIncomingLocked() {
	if n.incoming != nil {
		n.incoming.w.Abort()
		n.incoming = nil
	}
}

// --- helpers -------------------------------------------------------------

// stepDownLocked adopts a higher term and becomes a follower.
func (n *Node) stepDownLocked(term uint64) error {
	if term > n.currentTerm {
		if err := n.persistLocked(term, ""); err != nil {
			n.logf("persist on step down failed: %v", err)
			return err
		}
		n.leaderID = ""
	}
	if n.state == Leader {
		// A leader's election deadline went stale while it led. Without a
		// fresh one it would start an election on the next tick and
		// disrupt the new leader.
		n.resetElectionTimerLocked()
		n.endLeadershipLocked(ErrNotLeader)
	}
	if n.state != Follower {
		n.logf("stepping down to follower in term %d", n.currentTerm)
	}
	n.state = Follower
	return nil
}

// persistLocked writes term and vote to stable storage, then updates memory.
func (n *Node) persistLocked(term uint64, votedFor string) error {
	if err := n.cfg.Stable.SaveState(term, votedFor); err != nil {
		return err
	}
	n.currentTerm = term
	n.votedFor = votedFor
	return nil
}

// appendLocked writes entries to disk, then to memory.
//
// A configuration entry takes effect as soon as it is appended, before it
// commits (thesis section 4.1). One that can't be decoded is refused
// before anything is written.
func (n *Node) appendLocked(entries []LogEntry) error {
	if len(entries) == 0 {
		return nil
	}
	var members Membership
	var membersIndex uint64
	for _, e := range entries {
		if e.Type != EntryConfig {
			continue
		}
		m, err := DecodeMembership(e.Command)
		if err != nil {
			return fmt.Errorf("raft: configuration entry %d: %w", e.Index, err)
		}
		members, membersIndex = m, e.Index
	}
	if err := n.cfg.Log.Append(entries); err != nil {
		return fmt.Errorf("raft: append log: %w", err)
	}
	n.log = append(n.log, entries...)
	if membersIndex > 0 {
		n.setMembersLocked(members, membersIndex)
	}
	return nil
}

// truncateLocked deletes the entry at index and everything after it, on
// disk first.
func (n *Node) truncateLocked(index uint64) error {
	if err := n.cfg.Log.TruncateFrom(index); err != nil {
		return fmt.Errorf("raft: truncate log: %w", err)
	}
	// Clip capacity so a later append can't write into a backing array a
	// reader may still hold.
	i := index - n.log[0].Index
	n.log = n.log[:i:i]
	if n.membersIndex >= index {
		// The configuration came from an entry that is gone: fall back to
		// the one before it.
		n.refreshMembersLocked()
	}
	return nil
}

// candidateLogUpToDateLocked applies the vote rule from section 5.4.1.
func (n *Node) candidateLogUpToDateLocked(lastIndex, lastTerm uint64) bool {
	myTerm := n.lastLogTermLocked()
	if lastTerm != myTerm {
		return lastTerm > myTerm
	}
	return lastIndex >= n.lastLogIndexLocked()
}

// termAtLocked returns the term of the entry at index, which must be
// between the snapshot's index and the last entry.
func (n *Node) termAtLocked(index uint64) uint64 { return n.log[index-n.log[0].Index].Term }

func (n *Node) lastLogIndexLocked() uint64 { return n.log[len(n.log)-1].Index }
func (n *Node) lastLogTermLocked() uint64  { return n.log[len(n.log)-1].Term }

func (n *Node) resetElectionTimerLocked() {
	span := n.cfg.ElectionTimeoutMax - n.cfg.ElectionTimeoutMin
	timeout := n.cfg.ElectionTimeoutMin + time.Duration(n.rng.Int63n(int64(span)))
	n.electionDeadline = time.Now().Add(timeout)
}

func (n *Node) logf(format string, args ...any) {
	if n.cfg.Logf != nil {
		n.cfg.Logf("[%s] "+format, append([]any{n.cfg.ID}, args...)...)
	}
}
