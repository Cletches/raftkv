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
)

// Config describes one node.
type Config struct {
	// ID is this node's unique name.
	ID string
	// Peers lists the IDs of every node in the cluster, including this one.
	Peers []string

	Transport Transport
	Stable    StableStore

	// Zero values fall back to the defaults above.
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
	RPCTimeout         time.Duration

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
	if !slices.Contains(out.Peers, out.ID) {
		return out, fmt.Errorf("raft: peers must include this node's ID %q", out.ID)
	}
	if out.Transport == nil || out.Stable == nil {
		return out, errors.New("raft: config needs a Transport and a StableStore")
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
	if out.ElectionTimeoutMax <= out.ElectionTimeoutMin {
		return out, errors.New("raft: ElectionTimeoutMax must be greater than ElectionTimeoutMin")
	}
	if out.HeartbeatInterval >= out.ElectionTimeoutMin {
		return out, errors.New("raft: HeartbeatInterval must be shorter than ElectionTimeoutMin")
	}
	if out.Seed == 0 {
		out.Seed = time.Now().UnixNano()
	}
	return out, nil
}
