package kv

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	kvv1 "github.com/Cletches/raftkv/gen/kv/v1"
	"github.com/Cletches/raftkv/internal/raft"
)

// clusterService serves the Cluster gRPC service: membership changes and
// the member list (DESIGN.md, Membership changes).
type clusterService struct {
	kvv1.UnimplementedClusterServer
	s *Server
}

func (c *clusterService) node() (Proposer, error) {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	if c.s.node == nil {
		return nil, status.Error(codes.Unavailable, "kv: node not ready")
	}
	return c.s.node, nil
}

// changeResult turns the outcome of a membership change or leadership
// transfer into a response header or a gRPC error. Errors a retry may fix
// (another change in progress, a server still catching up, a transfer that
// timed out) are Unavailable,
// which the client retries; the rest are FailedPrecondition, which it
// doesn't.
func changeResult(n Proposer, err error) (*kvv1.ResponseHeader, error) {
	switch {
	case err == nil:
		return &kvv1.ResponseHeader{}, nil
	case errors.Is(err, raft.ErrNotLeader):
		return notLeader(n), nil
	case errors.Is(err, raft.ErrLastVoter), errors.Is(err, raft.ErrAddressConflict), errors.Is(err, raft.ErrNotVoter),
		errors.Is(err, ErrVersionTooOld):
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	default:
		return nil, status.Error(codes.Unavailable, err.Error())
	}
}

// AddServer implements kvv1.ClusterServer. The cluster version must allow
// membership changes, and the new server must run at least the cluster
// version: it will apply every entry from now on, including ones only
// newer binaries understand.
func (c *clusterService) AddServer(ctx context.Context, req *kvv1.AddServerRequest) (*kvv1.AddServerResponse, error) {
	if req.GetId() == "" || req.GetAddress() == "" {
		return nil, status.Error(codes.InvalidArgument, "kv: AddServer needs an id and an address")
	}
	n, err := c.node()
	if err != nil {
		return nil, err
	}
	h, err := changeResult(n, c.addServer(ctx, n, req.GetId(), req.GetAddress()))
	if err != nil {
		return nil, err
	}
	return &kvv1.AddServerResponse{Header: h}, nil
}

func (c *clusterService) addServer(ctx context.Context, n Proposer, id, addr string) error {
	if err := c.s.ensureVersion(ctx, versionMembership); err != nil {
		return err
	}
	for _, m := range n.Membership() {
		if m.ID == id || m.Addr == addr {
			// A retry, or a conflict Raft refuses: nothing new joins.
			return n.AddServer(ctx, id, addr)
		}
	}
	probe, cancel := context.WithTimeout(ctx, versionProbeTimeout)
	v, err := c.s.VersionOf(probe, addr)
	cancel()
	if err != nil {
		return fmt.Errorf("%w: %s at %s didn't answer: %v", ErrVersionUnknown, id, addr, err)
	}
	if cv := c.s.ClusterVersion(); v < cv {
		return fmt.Errorf("%w: %s runs version %d, below the cluster version %d", ErrVersionTooOld, id, v, cv)
	}
	return n.AddServer(ctx, id, addr)
}

// removeServer checks only the members that stay: the one leaving stops
// getting entries once its removal is appended, so a dead or old member
// can always be removed.
func (c *clusterService) removeServer(ctx context.Context, n Proposer, id string) error {
	if c.s.ClusterVersion() < versionMembership {
		if _, err := c.s.checkMembers(ctx, versionMembership, id); err != nil {
			return err
		}
	}
	return n.RemoveServer(ctx, id)
}

// RemoveServer implements kvv1.ClusterServer.
func (c *clusterService) RemoveServer(ctx context.Context, req *kvv1.RemoveServerRequest) (*kvv1.RemoveServerResponse, error) {
	if req.GetId() == "" {
		return nil, status.Error(codes.InvalidArgument, "kv: RemoveServer needs an id")
	}
	n, err := c.node()
	if err != nil {
		return nil, err
	}
	h, err := changeResult(n, c.removeServer(ctx, n, req.GetId()))
	if err != nil {
		return nil, err
	}
	return &kvv1.RemoveServerResponse{Header: h}, nil
}

// TransferLeadership implements kvv1.ClusterServer.
func (c *clusterService) TransferLeadership(ctx context.Context, req *kvv1.TransferLeadershipRequest) (*kvv1.TransferLeadershipResponse, error) {
	n, err := c.node()
	if err != nil {
		return nil, err
	}
	h, err := changeResult(n, n.TransferLeadership(ctx, req.GetId()))
	if err != nil {
		return nil, err
	}
	return &kvv1.TransferLeadershipResponse{Header: h}, nil
}

// ListMembers implements kvv1.ClusterServer. Only the leader answers, so
// the list is the cluster's latest configuration, not a stale one from a
// node that has fallen behind. It asks each member for its version.
func (c *clusterService) ListMembers(ctx context.Context, _ *kvv1.ListMembersRequest) (*kvv1.ListMembersResponse, error) {
	n, err := c.node()
	if err != nil {
		return nil, err
	}
	versions, err := c.s.memberVersions(ctx, "")
	if errors.Is(err, raft.ErrNotLeader) {
		return &kvv1.ListMembersResponse{Header: notLeader(n)}, nil
	}
	if err != nil {
		return nil, err
	}
	resp := &kvv1.ListMembersResponse{Header: &kvv1.ResponseHeader{}, ClusterVersion: c.s.ClusterVersion()}
	for _, m := range n.Membership() {
		mv, ok := versions[m.ID]
		known := ok && mv.err == nil
		resp.Members = append(resp.Members, &kvv1.Member{Id: m.ID, Address: m.Addr, Voter: m.Voter, Version: mv.version, VersionKnown: known})
	}
	return resp, nil
}
