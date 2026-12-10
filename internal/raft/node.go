package raft

import (
	"context"
	"fmt"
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
	cfg   Config
	peers []string // every other node's ID

	mu sync.Mutex

	// Durable state. Changed only through persistLocked, appendLocked, and
	// truncateLocked, which write to disk before memory, so the node never
	// acts on a term, vote, or entry that a crash could lose.
	currentTerm uint64
	votedFor    string
	// log[0] is a sentinel with index 0 and term 0, so log[i].Index == i.
	log []LogEntry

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
	stored, err := c.Log.Load()
	if err != nil {
		return nil, fmt.Errorf("raft: load log: %w", err)
	}
	log := make([]LogEntry, 1, len(stored)+1)
	for i, e := range stored {
		if e.Index != uint64(i+1) {
			return nil, fmt.Errorf("raft: log entry %d has index %d", i+1, e.Index)
		}
		if e.Term > term {
			return nil, fmt.Errorf("raft: log entry %d has term %d, newer than stored term %d", e.Index, e.Term, term)
		}
		log = append(log, e)
	}
	n := &Node{
		cfg:         c,
		currentTerm: term,
		votedFor:    votedFor,
		log:         log,
		state:       Follower,
		rng:         rand.New(rand.NewSource(c.Seed)),
		applyCh:     make(chan struct{}, 1),
		stopCh:      make(chan struct{}),
	}
	n.ctx, n.cancel = context.WithCancel(context.Background())
	for _, p := range c.Peers {
		if p != c.ID {
			n.peers = append(n.peers, p)
		}
	}
	n.resetElectionTimerLocked()
	return n, nil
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
	for {
		if n.stopped {
			n.mu.Unlock()
			return 0, ErrStopped
		}
		if n.state != Leader {
			n.mu.Unlock()
			return 0, ErrNotLeader
		}
		if n.log[n.commitIndex].Term == n.currentTerm {
			break
		}
		// Newly elected: wait for the no-op (or any entry of this term)
		// to commit, then check again.
		wait := n.termCommitted
		n.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
		n.mu.Lock()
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

// confirmReadsLocked completes every pending read that a majority,
// counting this leader, has confirmed.
func (n *Node) confirmReadsLocked() {
	if len(n.reads) == 0 {
		return
	}
	keep := n.reads[:0]
	for _, r := range n.reads {
		acks := 1 // this leader
		for _, p := range n.peers {
			if n.ackedSeq[p] >= r.seq {
				acks++
			}
		}
		if n.hasMajority(acks) {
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
		if !now.Before(n.nextHeartbeat) {
			n.broadcastLocked()
		}
	default:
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
	active := 1 // this leader
	for _, p := range n.peers {
		if now.Sub(n.lastAck[p]) < n.cfg.ElectionTimeoutMax {
			active++
		}
	}
	return n.hasMajority(active)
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
	votes := 1 // our own
	if n.hasMajority(votes) {
		n.startElectionLocked()
		return
	}
	n.logf("starting pre-vote for term %d", args.Term)
	for _, peer := range n.peers {
		n.wg.Add(1)
		go n.requestPreVote(peer, args, round, &votes)
	}
}

func (n *Node) requestPreVote(peer string, args *RequestVoteArgs, round uint64, votes *int) {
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
	*votes++
	if n.hasMajority(*votes) {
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
	votes := 1 // our own
	if n.hasMajority(votes) {
		n.becomeLeaderLocked()
		return
	}
	for _, peer := range n.peers {
		n.wg.Add(1)
		go n.requestVote(peer, args, &votes)
	}
}

func (n *Node) requestVote(peer string, args *RequestVoteArgs, votes *int) {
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
	*votes++
	if n.hasMajority(*votes) {
		n.becomeLeaderLocked()
	}
}

func (n *Node) becomeLeaderLocked() {
	n.state = Leader
	n.leaderID = n.cfg.ID
	n.logf("became leader for term %d", n.currentTerm)

	last := n.lastLogIndexLocked()
	n.nextIndex = make(map[string]uint64, len(n.peers))
	n.matchIndex = make(map[string]uint64, len(n.cfg.Peers))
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

func (n *Node) hasMajority(votes int) bool {
	return votes > len(n.cfg.Peers)/2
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
// nextIndex, in the background.
func (n *Node) replicateLocked(peer string) {
	next := n.nextIndex[peer]
	last := n.lastLogIndexLocked()
	if next < 1 {
		next = 1
	}
	if next > last+1 {
		next = last + 1
	}
	end := min(last+1, next+uint64(n.cfg.MaxEntriesPerAppend))
	args := &AppendEntriesArgs{
		Term:         n.currentTerm,
		LeaderID:     n.cfg.ID,
		PrevLogIndex: next - 1,
		PrevLogTerm:  n.log[next-1].Term,
		// Copy: the slice is read after the lock is released.
		Entries:      append([]LogEntry(nil), n.log[next:end]...),
		LeaderCommit: n.commitIndex,
	}
	n.wg.Add(1)
	go n.sendAppend(peer, args, n.readSeq)
}

// sendAppend sends args to peer and handles the reply. readSeq is the
// node's readSeq when args was built; an answer in this term confirms
// leadership for every read registered at or before it.
func (n *Node) sendAppend(peer string, args *AppendEntriesArgs, readSeq uint64) {
	defer n.wg.Done()
	ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout)
	defer cancel()
	reply, err := n.cfg.Transport.AppendEntries(ctx, peer, args)
	if err != nil {
		return // the next heartbeat retries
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
	// Ignore replies from an earlier term or after losing leadership.
	if n.state != Leader || n.currentTerm != args.Term {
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
		if n.nextIndex[peer] <= n.lastLogIndexLocked() {
			n.replicateLocked(peer) // more to send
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

// advanceCommitLocked moves commitIndex to the highest index stored on a
// majority, but only through an entry of the current term. That term check
// is the Figure 8 rule: counting replicas of an older-term entry is not
// enough, because a later leader could still overwrite it.
func (n *Node) advanceCommitLocked() {
	for idx := n.lastLogIndexLocked(); idx > n.commitIndex; idx-- {
		if n.log[idx].Term != n.currentTerm {
			// Earlier indexes are older terms too (terms never decrease
			// along the log), so none of them can be committed by count.
			return
		}
		count := 0
		for _, id := range n.cfg.Peers {
			if n.matchIndex[id] >= idx {
				count++
			}
		}
		if n.hasMajority(count) {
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
	if n.state == Leader && n.termCommitted != nil && n.log[idx].Term == n.currentTerm {
		close(n.termCommitted) // reads can now trust commitIndex
		n.termCommitted = nil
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
		var batch []LogEntry
		if n.commitIndex > n.lastApplied {
			batch = append(batch, n.log[n.lastApplied+1:n.commitIndex+1]...)
			n.lastApplied = n.commitIndex
		}
		n.mu.Unlock()

		// Apply runs without the lock so a slow state machine can't stall
		// elections or replication. Order is safe: only this goroutine
		// applies.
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
	}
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
	if args.PrevLogIndex > n.lastLogIndexLocked() || n.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		return &AppendEntriesReply{Term: n.currentTerm}, nil
	}

	// Skip entries we already have. Truncate only at a real conflict (same
	// index, different term): a delayed, stale request whose entries all
	// match must not cut off entries that came after it.
	newEntries := args.Entries
	for i, e := range args.Entries {
		if e.Index > n.lastLogIndexLocked() {
			newEntries = args.Entries[i:]
			break
		}
		if n.log[e.Index].Term != e.Term {
			if e.Index <= n.commitIndex {
				panic(fmt.Sprintf("raft: %s asked to overwrite committed entry %d", n.cfg.ID, e.Index))
			}
			if err := n.truncateLocked(e.Index); err != nil {
				return nil, err
			}
			newEntries = args.Entries[i:]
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
func (n *Node) appendLocked(entries []LogEntry) error {
	if len(entries) == 0 {
		return nil
	}
	if err := n.cfg.Log.Append(entries); err != nil {
		return fmt.Errorf("raft: append log: %w", err)
	}
	n.log = append(n.log, entries...)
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
	n.log = n.log[:index:index]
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
