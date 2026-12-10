package kv

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	kvv1 "github.com/Cletches/raftkv/gen/kv/v1"
	"github.com/Cletches/raftkv/internal/raft"
)

// NodeVersion is the newest cluster version this binary supports
// (DESIGN.md, Cluster version). It goes up when a release adds something
// every node must understand before anyone may use it. Binaries older
// than v1.7 don't report a version, and count as 0.
//
//	0  v1.6 and older
//	1  v1.7: every node understands membership changes and sessions
const NodeVersion uint32 = 1

// The cluster version each gated feature needs.
const (
	versionSessions   uint32 = 1 // RegisterClient: pre-v1.6 nodes apply session writes without dedupe
	versionMembership uint32 = 1 // AddServer, RemoveServer: pre-v1.4 nodes don't understand config entries
)

var (
	// ErrVersionTooOld means a member's binary is older than a feature
	// needs. Upgrade it first.
	ErrVersionTooOld = errors.New("kv: a member's version is too old")
	// ErrVersionUnknown means a member didn't answer when asked its
	// version, so the leader can't tell whether a feature is safe yet.
	ErrVersionUnknown = errors.New("kv: a member's version is unknown")
)

const (
	// versionProbeTimeout bounds one GetVersion call to a member.
	versionProbeTimeout = 500 * time.Millisecond
	// versionRetryInterval is how long the leader keeps refusing, without
	// asking again, after it couldn't raise the cluster version. It keeps a
	// dead or old member from costing every request a round of probes. A
	// membership change ends it early.
	versionRetryInterval = 2 * time.Second
)

// versionGate is the Server's state for raising the cluster version.
type versionGate struct {
	mu      sync.Mutex // held while raising, so raises don't race
	err     error      // why the last raise failed
	retryAt time.Time  // when to try again after a failure
	members string     // the membership the failure was for
}

// probeVersion asks the node at addr for its node version. A node that
// doesn't know GetVersion predates versions: 0.
func probeVersion(ctx context.Context, addr string) (uint32, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	resp, err := kvv1.NewClusterClient(conn).GetVersion(ctx, &kvv1.GetVersionRequest{})
	if status.Code(err) == codes.Unimplemented {
		return 0, nil
	}
	return resp.GetNodeVersion(), err
}

// ClusterVersion reports the cluster version this node has applied.
func (s *Server) ClusterVersion() uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sm.Version()
}

// memberVersion is one member's answer to GetVersion.
type memberVersion struct {
	version uint32
	err     error
}

// memberVersions asks every member but skip for its node version, all at
// once. The leader answers for itself. It fails with raft.ErrNotLeader on
// a node that isn't the leader.
func (s *Server) memberVersions(ctx context.Context, skip string) (map[string]memberVersion, error) {
	s.mu.Lock()
	n := s.node
	s.mu.Unlock()
	if n == nil {
		return nil, status.Error(codes.Unavailable, "kv: node not ready")
	}
	_, state, self := n.Status()
	if state != raft.Leader {
		return nil, raft.ErrNotLeader
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	out := map[string]memberVersion{}
	for _, m := range n.Membership() {
		switch m.ID {
		case skip:
			continue
		case self:
			mu.Lock()
			out[m.ID] = memberVersion{version: s.Version}
			mu.Unlock()
			continue
		}
		wg.Add(1)
		go func(m raft.Member) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(ctx, versionProbeTimeout)
			defer cancel()
			v, err := s.VersionOf(ctx, m.Addr)
			mu.Lock()
			out[m.ID] = memberVersion{v, err}
			mu.Unlock()
		}(m)
	}
	wg.Wait()
	return out, nil
}

// checkMembers returns the lowest node version among the members other
// than skip, or an error naming a member that is too old for want or
// didn't answer.
func (s *Server) checkMembers(ctx context.Context, want uint32, skip string) (uint32, error) {
	versions, err := s.memberVersions(ctx, skip)
	if err != nil {
		return 0, err
	}
	lowest := s.Version
	for _, id := range slices.Sorted(maps.Keys(versions)) {
		mv := versions[id]
		switch {
		case mv.err != nil:
			return 0, fmt.Errorf("%w: %s didn't answer: %v", ErrVersionUnknown, id, mv.err)
		case mv.version < want:
			return 0, fmt.Errorf("%w: %s runs version %d; this needs %d on every member (v1.7 or later)", ErrVersionTooOld, id, mv.version, want)
		}
		lowest = min(lowest, mv.version)
	}
	return lowest, nil
}

// ensureVersion makes sure the cluster version is at least want. If it
// isn't, and every member runs want or later, the leader commits the
// lowest member version as the new cluster version.
func (s *Server) ensureVersion(ctx context.Context, want uint32) error {
	if s.ClusterVersion() >= want {
		return nil
	}
	g := &s.gate
	g.mu.Lock()
	defer g.mu.Unlock()
	if s.ClusterVersion() >= want {
		return nil
	}
	s.mu.Lock()
	members := ""
	if s.node != nil {
		members = s.node.Membership().String()
	}
	s.mu.Unlock()
	if time.Now().Before(g.retryAt) && members == g.members {
		return g.err
	}
	lowest, err := s.checkMembers(ctx, want, "")
	if errors.Is(err, ErrVersionTooOld) || errors.Is(err, ErrVersionUnknown) {
		g.err, g.retryAt, g.members = err, time.Now().Add(versionRetryInterval), members
	}
	if err != nil {
		return err
	}
	_, h, err := s.submit(ctx, &kvv1.Command{Op: kvv1.Command_OP_SET_VERSION, ClusterVersion: lowest})
	switch {
	case err != nil:
		return err
	case h.GetNotLeader():
		return raft.ErrNotLeader
	}
	return nil
}

// GetVersion implements kvv1.ClusterServer.
func (c *clusterService) GetVersion(context.Context, *kvv1.GetVersionRequest) (*kvv1.GetVersionResponse, error) {
	return &kvv1.GetVersionResponse{NodeVersion: c.s.Version, ClusterVersion: c.s.ClusterVersion()}, nil
}
