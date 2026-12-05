package raft

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// tickInterval is how often the background loop checks its timers. It is
// small next to the 150 ms minimum election timeout.
const tickInterval = 10 * time.Millisecond

// Node is one member of a Raft cluster.
//
// Stage 1 covers leader election and heartbeats. Log replication, commit,
// and the apply loop come in stage 2 (see DESIGN.md).
type Node struct {
	cfg   Config
	peers []string // every other node's ID

	mu sync.Mutex

	// Durable state. Changed only through persist, which writes to the
	// StableStore before memory, so we never act on a term or vote that a
	// crash could lose.
	currentTerm uint64
	votedFor    string

	// The log. log[0] is a sentinel with term 0. In stage 1 nothing appends
	// to it, but elections already compare logs so the vote rule is real.
	log []LogEntry

	state            State
	leaderID         string
	electionDeadline time.Time
	nextHeartbeat    time.Time
	rng              *rand.Rand

	stopped bool
	stopCh  chan struct{}
	wg      sync.WaitGroup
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
	n := &Node{
		cfg:         c,
		currentTerm: term,
		votedFor:    votedFor,
		log:         []LogEntry{{Index: 0, Term: 0}},
		state:       Follower,
		rng:         rand.New(rand.NewSource(c.Seed)),
		stopCh:      make(chan struct{}),
	}
	for _, p := range c.Peers {
		if p != c.ID {
			n.peers = append(n.peers, p)
		}
	}
	n.resetElectionTimerLocked()
	return n, nil
}

// Start runs the background loop that fires elections and heartbeats.
func (n *Node) Start() {
	n.mu.Lock()
	n.resetElectionTimerLocked()
	n.mu.Unlock()

	n.wg.Add(1)
	go n.run()
}

// Stop halts the node and waits for its loop to exit. After Stop the RPC
// handlers return ErrStopped. Stop is safe to call more than once.
func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	close(n.stopCh)
	n.mu.Unlock()
	n.wg.Wait()
}

// Status reports the node's term, role, and the leader it knows of.
func (n *Node) Status() (term uint64, state State, leaderID string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm, n.state, n.leaderID
}

// ID returns the node's ID.
func (n *Node) ID() string { return n.cfg.ID }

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
		if !now.Before(n.nextHeartbeat) {
			n.broadcastHeartbeatLocked()
		}
	default:
		if !now.Before(n.electionDeadline) {
			n.startElectionLocked()
		}
	}
}

// --- elections -----------------------------------------------------------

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
		go n.requestVote(peer, args, &votes)
	}
}

func (n *Node) requestVote(peer string, args *RequestVoteArgs, votes *int) {
	ctx, cancel := context.WithTimeout(context.Background(), n.cfg.RPCTimeout)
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
	n.broadcastHeartbeatLocked()
}

func (n *Node) hasMajority(votes int) bool {
	return votes > len(n.cfg.Peers)/2
}

// --- heartbeats ----------------------------------------------------------

func (n *Node) broadcastHeartbeatLocked() {
	n.nextHeartbeat = time.Now().Add(n.cfg.HeartbeatInterval)
	args := &AppendEntriesArgs{
		Term:         n.currentTerm,
		LeaderID:     n.cfg.ID,
		PrevLogIndex: n.lastLogIndexLocked(),
		PrevLogTerm:  n.lastLogTermLocked(),
	}
	for _, peer := range n.peers {
		go n.sendHeartbeat(peer, args)
	}
}

func (n *Node) sendHeartbeat(peer string, args *AppendEntriesArgs) {
	ctx, cancel := context.WithTimeout(context.Background(), n.cfg.RPCTimeout)
	defer cancel()
	reply, err := n.cfg.Transport.AppendEntries(ctx, peer, args)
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

// HandleAppendEntries processes an AppendEntries call from a leader. In
// stage 1 it handles heartbeats only: it checks the term and the log
// consistency, and does not append entries yet.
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

	if args.PrevLogIndex > n.lastLogIndexLocked() || n.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		return &AppendEntriesReply{Term: n.currentTerm}, nil
	}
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
