package raft

import (
	"context"
	"errors"
	"testing"

	"github.com/Cletches/raftkv/internal/storage"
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

type failingStore struct{ storage.MemStateStore }

var errDiskFull = errors.New("disk full")

func (*failingStore) SaveState(uint64, string) error { return errDiskFull }

func newTestNode(t *testing.T, stable StableStore) *Node {
	t.Helper()
	n, err := NewNode(Config{
		ID:        "a",
		Peers:     []string{"a", "b", "c", "d", "e"},
		Transport: noTransport{},
		Stable:    stable,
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
	store := &storage.MemStateStore{}
	_ = store.SaveState(5, "")
	n := newTestNode(t, store)

	r := mustVote(t, n, RequestVoteArgs{Term: 4, CandidateID: "b"})
	if r.VoteGranted || r.Term != 5 {
		t.Fatalf("reply = %+v, want no vote and term 5", r)
	}
}

func TestVoteOncePerTerm(t *testing.T) {
	store := &storage.MemStateStore{}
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
	store := &storage.MemStateStore{}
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
			n := newTestNode(t, &storage.MemStateStore{})
			n.log = []LogEntry{{0, 0, nil}, {1, 1, nil}, {2, 2, nil}, {3, 2, nil}}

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
	n := newTestNode(t, &storage.MemStateStore{})
	n.currentTerm, n.state, n.leaderID = 2, Leader, "a"

	mustVote(t, n, RequestVoteArgs{Term: 3, CandidateID: "b"})
	term, state, leader := n.Status()
	if term != 3 || state != Follower || leader != "" {
		t.Fatalf("status = (%d, %s, %q), want (3, follower, \"\")", term, state, leader)
	}
}

func TestAppendEntriesRules(t *testing.T) {
	t.Run("stale leader is rejected and ignored", func(t *testing.T) {
		store := &storage.MemStateStore{}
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
		n := newTestNode(t, &storage.MemStateStore{})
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
		n := newTestNode(t, &storage.MemStateStore{})

		r, err := n.HandleAppendEntries(&AppendEntriesArgs{Term: 1, LeaderID: "b", PrevLogIndex: 5, PrevLogTerm: 1})
		if err != nil || r.Success {
			t.Fatalf("reply = %+v, %v; want failure", r, err)
		}
	})

	t.Run("prev entry with the wrong term fails the consistency check", func(t *testing.T) {
		n := newTestNode(t, &storage.MemStateStore{})
		n.log = append(n.log, LogEntry{Index: 1, Term: 1})

		r, err := n.HandleAppendEntries(&AppendEntriesArgs{Term: 2, LeaderID: "b", PrevLogIndex: 1, PrevLogTerm: 2})
		if err != nil || r.Success {
			t.Fatalf("reply = %+v, %v; want failure", r, err)
		}
	})
}

func TestStoppedNodeRejectsRPCs(t *testing.T) {
	n := newTestNode(t, &storage.MemStateStore{})
	n.Start()
	n.Stop()

	if _, err := n.HandleRequestVote(&RequestVoteArgs{Term: 1, CandidateID: "b"}); !errors.Is(err, ErrStopped) {
		t.Fatalf("HandleRequestVote after Stop: err = %v, want ErrStopped", err)
	}
	if _, err := n.HandleAppendEntries(&AppendEntriesArgs{Term: 1, LeaderID: "b"}); !errors.Is(err, ErrStopped) {
		t.Fatalf("HandleAppendEntries after Stop: err = %v, want ErrStopped", err)
	}
}

func TestConfigValidation(t *testing.T) {
	base := Config{ID: "a", Peers: []string{"a", "b", "c"}, Transport: noTransport{}, Stable: &storage.MemStateStore{}}

	bad := map[string]func(*Config){
		"missing ID":         func(c *Config) { c.ID = "" },
		"self not in peers":  func(c *Config) { c.Peers = []string{"b", "c"} },
		"no transport":       func(c *Config) { c.Transport = nil },
		"heartbeat too slow": func(c *Config) { c.HeartbeatInterval = DefaultElectionTimeoutMin },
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
