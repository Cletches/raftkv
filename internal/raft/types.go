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
	"io"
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

// EntryType says what a log entry holds.
type EntryType uint8

const (
	// EntryNormal holds a command for the state machine. An empty Command
	// is a leader's no-op.
	EntryNormal EntryType = iota
	// EntryConfig holds a new cluster configuration, encoded with
	// EncodeMembership (DESIGN.md, Membership changes). It is passed to
	// Apply like any entry; the state machine should skip it.
	EntryConfig
)

// LogEntry is one entry in the replicated log. Real entries begin at
// index 1. Once a snapshot has replaced the start of the log, the entries
// it covers are gone and the log begins after it.
type LogEntry struct {
	Index   uint64
	Term    uint64
	Type    EntryType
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

// InstallSnapshotArgs is sent by the leader to a follower that needs
// entries the leader has already compacted away. The snapshot replaces
// the follower's state machine and every log entry through its Index.
//
// A snapshot larger than Config.SnapshotChunkSize goes in pieces, in
// order, each in its own RPC: Offset is where Snapshot.Data starts in the
// whole snapshot's data, Size is the whole data's length, and More is set
// on every piece but the last. The zero values (Offset 0, Size 0, More
// false) mean Snapshot.Data is the whole snapshot.
type InstallSnapshotArgs struct {
	Term     uint64
	LeaderID string
	// Snapshot's Index, Term and Membership describe the whole snapshot;
	// Data is one piece of it.
	Snapshot Snapshot
	Offset   uint64
	Size     uint64
	More     bool
}

// InstallSnapshotReply is the answer to InstallSnapshotArgs.
type InstallSnapshotReply struct {
	Term uint64
}

// TimeoutNowArgs is sent by a leader handing leadership to a follower: the
// follower starts an election at once, skipping PreVote (DESIGN.md,
// Leadership transfer).
type TimeoutNowArgs struct {
	Term     uint64
	LeaderID string
}

// TimeoutNowReply is the answer to TimeoutNowArgs.
type TimeoutNowReply struct {
	Term uint64
}

// Transport sends RPCs to other nodes. Implementations must respect the
// context deadline so a slow or dead peer can't block the caller.
type Transport interface {
	RequestVote(ctx context.Context, peer string, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, peer string, args *AppendEntriesArgs) (*AppendEntriesReply, error)
	InstallSnapshot(ctx context.Context, peer string, args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
	TimeoutNow(ctx context.Context, peer string, args *TimeoutNowArgs) (*TimeoutNowReply, error)
}

// StableStore holds the state that must survive a crash: the current term
// and the vote cast in it. SaveState must not return until the data is
// durable (fsynced), because the node replies to RPCs right after it.
type StableStore interface {
	LoadState() (term uint64, votedFor string, err error)
	SaveState(term uint64, votedFor string) error
}

// LogStore holds the replicated log on disk. Entries have no gaps; they
// start at index 1, or later once the log has been compacted. Append,
// TruncateFrom and Compact must not return until the change is durable
// (fsynced): a follower replies success right after Append.
type LogStore interface {
	// Load returns every stored entry in index order.
	Load() ([]LogEntry, error)
	Append(entries []LogEntry) error
	// TruncateFrom deletes the entry at index and all later entries.
	TruncateFrom(index uint64) error
	// Compact deletes every entry with an index at or below through. If
	// that empties the log, the next Append starts at through+1. A store
	// may forget that position across a reopen when the log is empty:
	// NewNode calls Compact again with the snapshot's index after Load.
	Compact(through uint64) error
}

// Snapshot is an image of the state machine after applying every log
// entry through Index. Term is that entry's term, kept so the log
// consistency check still works at the snapshot's edge.
type Snapshot struct {
	Index uint64
	Term  uint64
	// Membership is the cluster configuration as of Index. Snapshots
	// written before membership changes existed have none; the node then
	// falls back to Config.Peers.
	Membership Membership
	Data       []byte
}

// SnapshotStore holds a node's most recent snapshot. Save must not return
// until the snapshot is durable, and must replace the old one atomically:
// after a crash, Load returns either the old snapshot or the new one.
type SnapshotStore interface {
	// LoadSnapshot returns the stored snapshot, or a zero Snapshot (Index
	// 0) if there is none.
	LoadSnapshot() (Snapshot, error)
	SaveSnapshot(Snapshot) error
}

// SnapshotStreamer is a SnapshotStore that also reads and writes a
// snapshot's data in pieces, so a snapshot sent to or received from
// another node never has to be in memory all at once. A store without it
// still works: the node then holds each snapshot it sends or receives in
// memory.
type SnapshotStreamer interface {
	// OpenSnapshot returns the stored snapshot's Index, Term and
	// Membership, with no Data, and a reader for its data. With no
	// snapshot stored, it returns a zero Snapshot and a nil reader.
	OpenSnapshot() (Snapshot, SnapshotReader, error)
	// CreateSnapshot starts writing a snapshot described by meta (its
	// Data is ignored) whose data is size bytes. The stored snapshot is
	// replaced only by Commit, durably and atomically. One at a time.
	CreateSnapshot(meta Snapshot, size uint64) (SnapshotWriter, error)
}

// SnapshotReader reads a stored snapshot's data.
type SnapshotReader interface {
	io.ReaderAt
	io.Closer
	Size() uint64
}

// SnapshotWriter writes a snapshot's data in order. Commit fails unless
// exactly the promised size was written. Abort discards it.
type SnapshotWriter interface {
	io.Writer
	Commit() error
	Abort()
}

// ErrSnapshotChunksUnsupported is returned by a Transport for a snapshot
// piece sent to a node that only takes snapshots whole (v1.7 and older).
// The leader then sends that node whole snapshots.
var ErrSnapshotChunksUnsupported = errors.New("raft: peer takes snapshots only whole")

// ErrSnapshotOutOfOrder is returned for a snapshot piece that doesn't
// continue the snapshot being received. The leader starts it again.
var ErrSnapshotOutOfOrder = errors.New("raft: snapshot piece out of order")

// ErrStopped is returned by RPC handlers after the node has been stopped.
var ErrStopped = errors.New("raft: node stopped")

// Errors from AddServer and RemoveServer.
var (
	// ErrChangeInProgress means an earlier membership change has not
	// committed yet. Only one change may be in flight at a time.
	ErrChangeInProgress = errors.New("raft: another membership change is in progress")
	// ErrNotCaughtUp means a new server did not catch up with the leader's
	// log in time. It stays in the configuration as a non-voter; calling
	// AddServer again resumes, and RemoveServer takes it out.
	ErrNotCaughtUp = errors.New("raft: new server did not catch up with the log")
	// ErrLastVoter means the change would leave the cluster with no voters.
	ErrLastVoter = errors.New("raft: cannot remove the last voting member")
	// ErrAddressConflict means a member with that ID exists at another
	// address. Remove it first.
	ErrAddressConflict = errors.New("raft: member exists with a different address")
)

// Errors from TransferLeadership, and from calls refused while a transfer
// is under way.
var (
	// ErrTransferInProgress means the leader is handing leadership to
	// another node. It accepts no new entries meanwhile; retry shortly,
	// at the new leader.
	ErrTransferInProgress = errors.New("raft: leadership transfer in progress")
	// ErrTransferFailed means the target did not take over within
	// ElectionTimeoutMax. This node is still leader and accepts requests
	// again.
	ErrTransferFailed = errors.New("raft: leadership transfer did not complete in time")
	// ErrNotVoter means the target is not a voting member, so it can't
	// become leader.
	ErrNotVoter = errors.New("raft: not a voting member")
)

// ErrNotLeader is returned by ReadIndex on a node that is not the leader,
// or that stopped leading before the read was confirmed.
var ErrNotLeader = errors.New("raft: not the leader")
