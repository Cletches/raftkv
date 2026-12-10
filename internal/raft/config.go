package raft

import (
	"errors"
	"fmt"
	"slices"
	"time"
)

// Default timings. The election timeout range is the one the Raft paper
// recommends (section 9.3). The heartbeat interval and RPC timeout are our
// choices; both stay well under the minimum election timeout. See DESIGN.md.
const (
	DefaultElectionTimeoutMin = 150 * time.Millisecond
	DefaultElectionTimeoutMax = 300 * time.Millisecond
	DefaultHeartbeatInterval  = 50 * time.Millisecond
	DefaultRPCTimeout         = 100 * time.Millisecond

	DefaultMaxEntriesPerAppend = 256
	DefaultMaxAppendBytes      = 4 << 20

	// DefaultSnapshotThreshold is how many entries are applied between
	// snapshots. DefaultMinTransferRate is the slowest link speed, in
	// bytes per second, that entries and snapshots are given time for.
	DefaultSnapshotThreshold = 8192
	DefaultMinTransferRate   = 1 << 20

	// DefaultSnapshotChunkSize is how much snapshot data one
	// InstallSnapshot RPC carries (DESIGN.md, Snapshots).
	DefaultSnapshotChunkSize = 4 << 20
)

// Config describes one node.
type Config struct {
	// ID is this node's unique name.
	ID string
	// Peers lists the voting members of a new cluster, including this
	// node. It is the starting configuration, used only while the log and
	// snapshot hold none; after that, membership changes go through the
	// log (DESIGN.md, Membership changes). Leave it empty on a node that
	// will join an existing cluster: it then waits, never starting an
	// election, until the leader adds it.
	Peers []string
	// PeerAddrs, if set, gives the address of each node in Peers. They are
	// recorded in the starting configuration so nodes added later can
	// learn where everyone is.
	PeerAddrs map[string]string
	// MembershipChanged, if set, is called with the node's configuration
	// whenever it changes, and once from NewNode. A configuration takes
	// effect as soon as it is in the log, before it commits, and can be
	// rolled back if the entry is overwritten. It is called with the
	// node's lock held: it must return quickly and must not call the Node.
	MembershipChanged func(Membership)

	Transport Transport
	Stable    StableStore
	Log       LogStore

	// Apply receives each committed entry exactly once, in index order,
	// from a single goroutine. No-op entries (empty Command) are delivered
	// too, so callers waiting on an index always see it. Nil discards.
	Apply func(LogEntry)

	// Snapshots stores the latest snapshot (DESIGN.md, Snapshots). Nil
	// turns snapshots off and the log is never compacted. When it is set,
	// TakeSnapshot and RestoreSnapshot must be set too.
	Snapshots SnapshotStore
	// TakeSnapshot returns an image of the state machine as of the last
	// entry passed to Apply. It is called on the apply goroutine, between
	// Apply calls, so nothing changes the state machine while it runs.
	TakeSnapshot func() ([]byte, error)
	// RestoreSnapshot replaces the state machine with a snapshot's image.
	// NewNode calls it for the stored snapshot; after that it is called
	// on the apply goroutine when the leader sends a snapshot. Apply then
	// continues with the entry after s.Index.
	RestoreSnapshot func(s Snapshot) error
	// SnapshotThreshold is how many entries are applied after one
	// snapshot before the next is taken and the log compacted. Zero means
	// DefaultSnapshotThreshold.
	SnapshotThreshold uint64
	// SnapshotChunkSize is how many bytes of snapshot data one
	// InstallSnapshot RPC carries. A snapshot larger than this goes in
	// pieces. Zero means DefaultSnapshotChunkSize.
	SnapshotChunkSize int
	// MinTransferRate, in bytes per second, sizes the timeout of an RPC
	// that carries data (AppendEntries with entries, InstallSnapshot):
	// RPCTimeout plus the time to send the payload at this rate. Votes and
	// heartbeats use RPCTimeout alone. Zero means DefaultMinTransferRate.
	MinTransferRate int64

	// MaxEntriesPerAppend caps the entries in one AppendEntries call.
	// Zero means DefaultMaxEntriesPerAppend.
	MaxEntriesPerAppend int
	// MaxAppendBytes caps the command bytes in one AppendEntries call,
	// though one entry always goes, however large. Zero means
	// DefaultMaxAppendBytes.
	MaxAppendBytes int

	// Zero values fall back to the defaults above.
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
	RPCTimeout         time.Duration

	// DisablePreVote turns off the pre-vote round. With it on (the
	// default), a node whose election timer fires first asks the others
	// whether they would vote for it, without raising its term. Only if a
	// majority would does it start a real election. A node that was cut
	// off and rejoins therefore can't force a needless election
	// (DESIGN.md, PreVote).
	DisablePreVote bool
	// DisableCheckQuorum turns off check-quorum. With it on (the default),
	// a leader that has not heard from a majority, counting itself,
	// within ElectionTimeoutMax steps down to follower, so a leader cut
	// off in a minority stops accepting requests (DESIGN.md,
	// Check-quorum).
	DisableCheckQuorum bool

	// Seed for the election timeout jitter. Zero means seed from the clock.
	Seed int64

	// Logf receives debug output. Nil disables logging.
	Logf func(format string, args ...any)
}

func (c *Config) withDefaults() (Config, error) {
	out := *c
	if out.ID == "" {
		return out, errors.New("raft: config needs an ID")
	}
	if len(out.Peers) > 0 && !slices.Contains(out.Peers, out.ID) {
		return out, fmt.Errorf("raft: peers must include this node's ID %q", out.ID)
	}
	// A repeated or empty peer ID would make the majority count wrong.
	seen := make(map[string]bool, len(out.Peers))
	for _, p := range out.Peers {
		if p == "" {
			return out, errors.New("raft: peer IDs must not be empty")
		}
		if seen[p] {
			return out, fmt.Errorf("raft: peer %q is listed more than once", p)
		}
		seen[p] = true
	}
	if out.Transport == nil || out.Stable == nil || out.Log == nil {
		return out, errors.New("raft: config needs a Transport, a StableStore, and a LogStore")
	}
	if (out.Snapshots != nil) != (out.TakeSnapshot != nil) || (out.Snapshots != nil) != (out.RestoreSnapshot != nil) {
		return out, errors.New("raft: Snapshots, TakeSnapshot and RestoreSnapshot must be set together")
	}
	for name, d := range map[string]time.Duration{
		"ElectionTimeoutMin": out.ElectionTimeoutMin,
		"ElectionTimeoutMax": out.ElectionTimeoutMax,
		"HeartbeatInterval":  out.HeartbeatInterval,
		"RPCTimeout":         out.RPCTimeout,
	} {
		if d < 0 {
			return out, fmt.Errorf("raft: %s must not be negative, got %v", name, d)
		}
	}
	if out.MaxEntriesPerAppend < 0 {
		return out, fmt.Errorf("raft: MaxEntriesPerAppend must not be negative, got %d", out.MaxEntriesPerAppend)
	}
	if out.MaxEntriesPerAppend == 0 {
		out.MaxEntriesPerAppend = DefaultMaxEntriesPerAppend
	}
	if out.MaxAppendBytes < 0 {
		return out, fmt.Errorf("raft: MaxAppendBytes must not be negative, got %d", out.MaxAppendBytes)
	}
	if out.MaxAppendBytes == 0 {
		out.MaxAppendBytes = DefaultMaxAppendBytes
	}
	if out.ElectionTimeoutMin == 0 {
		out.ElectionTimeoutMin = DefaultElectionTimeoutMin
	}
	if out.ElectionTimeoutMax == 0 {
		out.ElectionTimeoutMax = DefaultElectionTimeoutMax
	}
	if out.HeartbeatInterval == 0 {
		out.HeartbeatInterval = DefaultHeartbeatInterval
	}
	if out.RPCTimeout == 0 {
		out.RPCTimeout = DefaultRPCTimeout
	}
	if out.SnapshotThreshold == 0 {
		out.SnapshotThreshold = DefaultSnapshotThreshold
	}
	if out.SnapshotChunkSize < 0 {
		return out, fmt.Errorf("raft: SnapshotChunkSize must not be negative, got %d", out.SnapshotChunkSize)
	}
	if out.SnapshotChunkSize == 0 {
		out.SnapshotChunkSize = DefaultSnapshotChunkSize
	}
	if out.MinTransferRate < 0 {
		return out, fmt.Errorf("raft: MinTransferRate must not be negative, got %d", out.MinTransferRate)
	}
	if out.MinTransferRate == 0 {
		out.MinTransferRate = DefaultMinTransferRate
	}
	if out.ElectionTimeoutMax <= out.ElectionTimeoutMin {
		return out, errors.New("raft: ElectionTimeoutMax must be greater than ElectionTimeoutMin")
	}
	if out.HeartbeatInterval >= out.ElectionTimeoutMin {
		return out, errors.New("raft: HeartbeatInterval must be shorter than ElectionTimeoutMin")
	}
	// One hung peer must not hold up a round for longer than a follower
	// waits before starting an election (see DESIGN.md, Timing).
	if out.RPCTimeout >= out.ElectionTimeoutMin {
		return out, errors.New("raft: RPCTimeout must be shorter than ElectionTimeoutMin")
	}
	if out.Seed == 0 {
		out.Seed = time.Now().UnixNano()
	}
	return out, nil
}
