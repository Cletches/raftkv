package raft

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// noTransport is for tests that call handlers directly and never start the
// node's loop.
type noTransport struct{}

func (noTransport) RequestVote(context.Context, string, *RequestVoteArgs) (*RequestVoteReply, error) {
	return nil, errUnreachable
}

func (noTransport) AppendEntries(context.Context, string, *AppendEntriesArgs) (*AppendEntriesReply, error) {
	return nil, errUnreachable
}

func (noTransport) InstallSnapshot(context.Context, string, *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	return nil, errUnreachable
}

func (noTransport) TimeoutNow(context.Context, string, *TimeoutNowArgs) (*TimeoutNowReply, error) {
	return nil, errUnreachable
}

type failingStore struct{ memStable }

var errDiskFull = errors.New("disk full")

func (*failingStore) SaveState(uint64, string) error { return errDiskFull }

func newTestNode(t *testing.T, stable StableStore) *Node {
	t.Helper()
	n, err := NewNode(Config{
		ID:        "a",
		Peers:     []string{"a", "b", "c", "d", "e"},
		Transport: noTransport{},
		Stable:    stable,
		Log:       &memLog{},
		Seed:      1,
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func mustVote(t *testing.T, n *Node, args RequestVoteArgs) *RequestVoteReply {
	t.Helper()
	reply, err := n.HandleRequestVote(&args)
	if err != nil {
		t.Fatalf("HandleRequestVote(%+v): %v", args, err)
	}
	return reply
}

func TestVoteRejectsLowerTerm(t *testing.T) {
	store := &memStable{}
	_ = store.SaveState(5, "")
	n := newTestNode(t, store)

	r := mustVote(t, n, RequestVoteArgs{Term: 4, CandidateID: "b"})
	if r.VoteGranted || r.Term != 5 {
		t.Fatalf("reply = %+v, want no vote and term 5", r)
	}
}

func TestVoteOncePerTerm(t *testing.T) {
	store := &memStable{}
	n := newTestNode(t, store)

	if r := mustVote(t, n, RequestVoteArgs{Term: 1, CandidateID: "b"}); !r.VoteGranted {
		t.Fatal("first candidate in term 1 should get the vote")
	}
	if r := mustVote(t, n, RequestVoteArgs{Term: 1, CandidateID: "c"}); r.VoteGranted {
		t.Fatal("second candidate in term 1 got a vote: voted twice in one term")
	}
	// A retried request from the same candidate is answered the same way.
	if r := mustVote(t, n, RequestVoteArgs{Term: 1, CandidateID: "b"}); !r.VoteGranted {
		t.Fatal("repeat request from the candidate we voted for should be granted")
	}
	// A new term clears the vote.
	if r := mustVote(t, n, RequestVoteArgs{Term: 2, CandidateID: "c"}); !r.VoteGranted {
		t.Fatal("candidate in a new term should get the vote")
	}
}

func TestVoteIsPersistedBeforeReply(t *testing.T) {
	store := &memStable{}
	n := newTestNode(t, store)

	mustVote(t, n, RequestVoteArgs{Term: 3, CandidateID: "b"})
	term, vote, _ := store.LoadState()
	if term != 3 || vote != "b" {
		t.Fatalf("stored state = (%d, %q), want (3, \"b\")", term, vote)
	}

	// A restarted node on the same store must not vote again in term 3.
	restarted := newTestNode(t, store)
	if r := mustVote(t, restarted, RequestVoteArgs{Term: 3, CandidateID: "c"}); r.VoteGranted {
		t.Fatal("restarted node voted twice in term 3")
	}
}

func TestNoVoteWhenPersistFails(t *testing.T) {
	n := newTestNode(t, &failingStore{})

	r, err := n.HandleRequestVote(&RequestVoteArgs{Term: 1, CandidateID: "b"})
	if !errors.Is(err, errDiskFull) {
		t.Fatalf("HandleRequestVote error = %v, reply = %+v; want errDiskFull", err, r)
	}
	if term, _, _ := n.Status(); term != 0 {
		t.Fatalf("term moved to %d without being persisted", term)
	}
}

// countingVotes grants every pre-vote and counts the real vote requests it
// sees, which a node must not send if it could not persist its own vote.
type countingVotes struct {
	noTransport
	mu        sync.Mutex
	preVotes  int
	realVotes int
}

func (c *countingVotes) RequestVote(_ context.Context, _ string, args *RequestVoteArgs) (*RequestVoteReply, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if args.PreVote {
		c.preVotes++
		return &RequestVoteReply{Term: args.Term - 1, VoteGranted: true}, nil
	}
	c.realVotes++
	return &RequestVoteReply{Term: args.Term}, nil
}

func (c *countingVotes) counts() (pre, real int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.preVotes, c.realVotes
}

// A node that wins its pre-vote but can't write its new term and vote to
// disk must not ask for votes: a crash would let it forget the vote it cast
// for itself and vote again in that term. It stays a follower in its old
// term and tries again after another timeout.
func TestNoElectionWhenPersistFails(t *testing.T) {
	for _, preVote := range []bool{true, false} {
		t.Run(fmt.Sprintf("prevote=%v", preVote), func(t *testing.T) {
			tr := &countingVotes{}
			n, err := NewNode(Config{
				ID: "a", Peers: []string{"a", "b", "c"},
				Transport: tr, Stable: &failingStore{}, Log: &memLog{}, Seed: 1,
				DisablePreVote: !preVote,
			})
			if err != nil {
				t.Fatal(err)
			}
			n.Start()
			defer n.Stop()

			// Several election timeouts: each one tries, and fails, again.
			time.Sleep(4 * DefaultElectionTimeoutMax)
			pre, real := tr.counts()
			if real != 0 {
				t.Fatalf("sent %d vote requests without persisting its own vote", real)
			}
			if preVote && pre < 4 {
				t.Fatalf("only %d pre-votes in 4 election timeouts; it should keep retrying", pre)
			}
			if term, state, _ := n.Status(); term != 0 || state != Follower {
				t.Fatalf("term %d state %s, want term 0 follower", term, state)
			}
		})
	}
}

// The up-to-date rule from section 5.4.1. The voter's log ends at index 3,
// term 2.
func TestVoteRequiresUpToDateLog(t *testing.T) {
	cases := []struct {
		name                string
		lastIndex, lastTerm uint64
		want                bool
	}{
		{"older last term, longer log", 10, 1, false},
		{"same last term, shorter log", 2, 2, false},
		{"same last term, same length", 3, 2, true},
		{"same last term, longer log", 4, 2, true},
		{"newer last term, shorter log", 1, 3, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := newTestNode(t, &memStable{})
			n.log = []LogEntry{{Index: 0}, {Index: 1, Term: 1}, {Index: 2, Term: 2}, {Index: 3, Term: 2}}

			r := mustVote(t, n, RequestVoteArgs{Term: 5, CandidateID: "b", LastLogIndex: tc.lastIndex, LastLogTerm: tc.lastTerm})
			if r.VoteGranted != tc.want {
				t.Fatalf("VoteGranted = %v, want %v", r.VoteGranted, tc.want)
			}
			// Even a refused vote teaches the voter the newer term.
			if r.Term != 5 {
				t.Fatalf("reply term = %d, want 5", r.Term)
			}
		})
	}
}

func TestHigherTermMakesLeaderStepDown(t *testing.T) {
	n := newTestNode(t, &memStable{})
	n.currentTerm, n.state, n.leaderID = 2, Leader, "a"

	mustVote(t, n, RequestVoteArgs{Term: 3, CandidateID: "b"})
	term, state, leader := n.Status()
	if term != 3 || state != Follower || leader != "" {
		t.Fatalf("status = (%d, %s, %q), want (3, follower, \"\")", term, state, leader)
	}
}

func TestAppendEntriesRules(t *testing.T) {
	t.Run("stale leader is rejected and ignored", func(t *testing.T) {
		store := &memStable{}
		_ = store.SaveState(4, "")
		n := newTestNode(t, store)

		r, err := n.HandleAppendEntries(&AppendEntriesArgs{Term: 3, LeaderID: "b"})
		if err != nil || r.Success || r.Term != 4 {
			t.Fatalf("reply = %+v, %v; want rejection with term 4", r, err)
		}
		if _, _, leader := n.Status(); leader != "" {
			t.Fatalf("stale leader %q was accepted", leader)
		}
	})

	t.Run("candidate steps down for a leader of its term", func(t *testing.T) {
		n := newTestNode(t, &memStable{})
		n.currentTerm, n.state, n.votedFor = 2, Candidate, "a"

		r, err := n.HandleAppendEntries(&AppendEntriesArgs{Term: 2, LeaderID: "b"})
		if err != nil || !r.Success {
			t.Fatalf("reply = %+v, %v; want success", r, err)
		}
		term, state, leader := n.Status()
		if term != 2 || state != Follower || leader != "b" {
			t.Fatalf("status = (%d, %s, %q), want (2, follower, \"b\")", term, state, leader)
		}
	})

	t.Run("missing prev entry fails the consistency check", func(t *testing.T) {
		n := newTestNode(t, &memStable{})

		r, err := n.HandleAppendEntries(&AppendEntriesArgs{Term: 1, LeaderID: "b", PrevLogIndex: 5, PrevLogTerm: 1})
		if err != nil || r.Success {
			t.Fatalf("reply = %+v, %v; want failure", r, err)
		}
	})

	t.Run("prev entry with the wrong term fails the consistency check", func(t *testing.T) {
		n := newTestNode(t, &memStable{})
		n.log = append(n.log, LogEntry{Index: 1, Term: 1})

		r, err := n.HandleAppendEntries(&AppendEntriesArgs{Term: 2, LeaderID: "b", PrevLogIndex: 1, PrevLogTerm: 2})
		if err != nil || r.Success {
			t.Fatalf("reply = %+v, %v; want failure", r, err)
		}
	})
}

func TestStoppedNodeRejectsRPCs(t *testing.T) {
	n := newTestNode(t, &memStable{})
	n.Start()
	n.Stop()

	if _, err := n.HandleRequestVote(&RequestVoteArgs{Term: 1, CandidateID: "b"}); !errors.Is(err, ErrStopped) {
		t.Fatalf("HandleRequestVote after Stop: err = %v, want ErrStopped", err)
	}
	if _, err := n.HandleAppendEntries(&AppendEntriesArgs{Term: 1, LeaderID: "b"}); !errors.Is(err, ErrStopped) {
		t.Fatalf("HandleAppendEntries after Stop: err = %v, want ErrStopped", err)
	}
}

// hangingTransport never finishes a call on its own: each one blocks until
// its context ends. It counts the calls still in flight. With grantVotes
// set, RequestVote answers at once with a granted vote, so the node becomes
// leader and its AppendEntries calls are the ones that hang.
type hangingTransport struct {
	grantVotes bool
	inflight   atomic.Int32
}

func (h *hangingTransport) hang(ctx context.Context) error {
	h.inflight.Add(1)
	defer h.inflight.Add(-1)
	<-ctx.Done()
	return ctx.Err()
}

func (h *hangingTransport) RequestVote(ctx context.Context, _ string, args *RequestVoteArgs) (*RequestVoteReply, error) {
	if h.grantVotes {
		return &RequestVoteReply{Term: args.Term, VoteGranted: true}, nil
	}
	return nil, h.hang(ctx)
}

func (h *hangingTransport) AppendEntries(ctx context.Context, _ string, _ *AppendEntriesArgs) (*AppendEntriesReply, error) {
	return nil, h.hang(ctx)
}

func (h *hangingTransport) InstallSnapshot(ctx context.Context, _ string, _ *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	return nil, h.hang(ctx)
}

func (h *hangingTransport) TimeoutNow(ctx context.Context, _ string, _ *TimeoutNowArgs) (*TimeoutNowReply, error) {
	return nil, h.hang(ctx)
}

// Stop must cancel in-flight RPCs and wait for their goroutines, so nothing
// the node started is still running (or using the transport) after it
// returns. Both kinds of RPC goroutine are covered: vote requests from a
// candidate, and AppendEntries from a leader.
func TestStopWaitsForInFlightRPCs(t *testing.T) {
	for name, grantVotes := range map[string]bool{
		"RequestVote in flight":   false,
		"AppendEntries in flight": true,
	} {
		t.Run(name, func(t *testing.T) {
			tr := &hangingTransport{grantVotes: grantVotes}
			n, err := NewNode(Config{
				ID:        "a",
				Peers:     []string{"a", "b", "c"},
				Transport: tr,
				Stable:    &memStable{},
				Log:       &memLog{},
				Seed:      1,
			})
			if err != nil {
				t.Fatal(err)
			}
			n.Start()

			// The first election timeout fires within 300 ms.
			waitFor(t, time.Second, func() bool { return tr.inflight.Load() > 0 }, "an RPC to be in flight")
			if grantVotes {
				if _, state, _ := n.Status(); state != Leader {
					t.Fatalf("node is %s, want leader so its AppendEntries calls are in flight", state)
				}
			}

			start := time.Now()
			n.Stop()
			if got := tr.inflight.Load(); got != 0 {
				t.Fatalf("%d RPCs still in flight after Stop returned", got)
			}
			// Cancellation, not the 100 ms RPC timeout, should end the calls.
			if elapsed := time.Since(start); elapsed >= DefaultRPCTimeout {
				t.Fatalf("Stop took %v, want it to cancel RPCs rather than wait out the %v timeout", elapsed, DefaultRPCTimeout)
			}
		})
	}
}

func TestConfigValidation(t *testing.T) {
	base := Config{ID: "a", Peers: []string{"a", "b", "c"}, Transport: noTransport{}, Stable: &memStable{}, Log: &memLog{}}

	bad := map[string]func(*Config){
		"missing ID":            func(c *Config) { c.ID = "" },
		"self not in peers":     func(c *Config) { c.Peers = []string{"b", "c"} },
		"no transport":          func(c *Config) { c.Transport = nil },
		"no stable store":       func(c *Config) { c.Stable = nil },
		"no log store":          func(c *Config) { c.Log = nil },
		"duplicate peer":        func(c *Config) { c.Peers = []string{"a", "b", "b"} },
		"empty peer":            func(c *Config) { c.Peers = []string{"a", "b", ""} },
		"negative timeout":      func(c *Config) { c.ElectionTimeoutMin = -time.Millisecond },
		"negative append batch": func(c *Config) { c.MaxEntriesPerAppend = -1 },
		"negative append bytes": func(c *Config) { c.MaxAppendBytes = -1 },
		"negative chunk size":   func(c *Config) { c.SnapshotChunkSize = -1 },
		"rpc timeout too slow":  func(c *Config) { c.RPCTimeout = DefaultElectionTimeoutMin },
		"heartbeat too slow":    func(c *Config) { c.HeartbeatInterval = DefaultElectionTimeoutMin },
		"timeout range flipped": func(c *Config) {
			c.ElectionTimeoutMax = c.ElectionTimeoutMin
			c.ElectionTimeoutMin = DefaultElectionTimeoutMax
		},
	}
	for name, mutate := range bad {
		t.Run(name, func(t *testing.T) {
			cfg := base
			mutate(&cfg)
			if _, err := NewNode(cfg); err == nil {
				t.Fatal("NewNode accepted an invalid config")
			}
		})
	}
	if _, err := NewNode(base); err != nil {
		t.Fatalf("NewNode(valid config): %v", err)
	}
}
