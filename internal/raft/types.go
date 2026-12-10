// Package raft implements the Raft consensus algorithm as described in
// "In Search of an Understandable Consensus Algorithm" (Ongaro and Ousterhout).
//
// The package does not know about networks or files. It talks to its peers
// through a Transport and stores its durable state through a StableStore,
// so tests can run whole clusters in one process.
package raft

import (
	"context"
	"errors"
	"fmt"
)

// State is the role a node currently plays.
type State int

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	switch s {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return fmt.Sprintf("State(%d)", int(s))
	}
}

// LogEntry is one entry in the replicated log. Index 0 is a sentinel that
// every log starts with, so real entries begin at index 1.
type LogEntry struct {
	Index   uint64
	Term    uint64
	Command []byte
}

// RequestVoteArgs is sent by candidates to gather votes.
type RequestVoteArgs struct {
	Term         uint64
	CandidateID  string
	LastLogIndex uint64
	LastLogTerm  uint64
	// PreVote marks a pre-vote: Term is the term the candidate would
	// stand in, and the receiver answers whether it would vote without
	// changing its own state (DESIGN.md, PreVote).
	PreVote bool
}

// RequestVoteReply is the answer to RequestVoteArgs.
type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

// AppendEntriesArgs is sent by the leader to replicate entries. An empty
// Entries slice is a heartbeat.
type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []LogEntry
	LeaderCommit uint64
}

// AppendEntriesReply is the answer to AppendEntriesArgs.
type AppendEntriesReply struct {
	Term    uint64
	Success bool
}

// Transport sends RPCs to other nodes. Implementations must respect the
// context deadline so a slow or dead peer can't block the caller.
type Transport interface {
	RequestVote(ctx context.Context, peer string, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, peer string, args *AppendEntriesArgs) (*AppendEntriesReply, error)
}

// StableStore holds the state that must survive a crash: the current term
// and the vote cast in it. SaveState must not return until the data is
// durable (fsynced), because the node replies to RPCs right after it.
type StableStore interface {
	LoadState() (term uint64, votedFor string, err error)
	SaveState(term uint64, votedFor string) error
}

// LogStore holds the replicated log on disk. Entries start at index 1 and
// have no gaps. Append and TruncateFrom must not return until the change
// is durable (fsynced): a follower replies success right after Append.
type LogStore interface {
	Load() ([]LogEntry, error)
	Append(entries []LogEntry) error
	// TruncateFrom deletes the entry at index and all later entries.
	TruncateFrom(index uint64) error
}

// ErrStopped is returned by RPC handlers after the node has been stopped.
var ErrStopped = errors.New("raft: node stopped")

// ErrNotLeader is returned by ReadIndex on a node that is not the leader,
// or that stopped leading before the read was confirmed.
var ErrNotLeader = errors.New("raft: not the leader")
