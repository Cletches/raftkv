package kv

import (
	"context"
	"errors"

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
	case errors.Is(err, raft.ErrLastVoter), errors.Is(err, raft.ErrAddressConflict), errors.Is(err, raft.ErrNotVoter):
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	default:
		return nil, status.Error(codes.Unavailable, err.Error())
	}
}

// AddServer implements kvv1.ClusterServer.
func (c *clusterService) AddServer(ctx context.Context, req *kvv1.AddServerRequest) (*kvv1.AddServerResponse, error) {
	if req.GetId() == "" || req.GetAddress() == "" {
		return nil, status.Error(codes.InvalidArgument, "kv: AddServer needs an id and an address")
	}
	n, err := c.node()
	if err != nil {
		return nil, err
	}
	h, err := changeResult(n, n.AddServer(ctx, req.GetId(), req.GetAddress()))
	if err != nil {
		return nil, err
	}
	return &kvv1.AddServerResponse{Header: h}, nil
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
	h, err := changeResult(n, n.RemoveServer(ctx, req.GetId()))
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
// node that has fallen behind.
func (c *clusterService) ListMembers(_ context.Context, _ *kvv1.ListMembersRequest) (*kvv1.ListMembersResponse, error) {
	n, err := c.node()
	if err != nil {
		return nil, err
	}
	if _, state, _ := n.Status(); state != raft.Leader {
		return &kvv1.ListMembersResponse{Header: notLeader(n)}, nil
	}
	resp := &kvv1.ListMembersResponse{Header: &kvv1.ResponseHeader{}}
	for _, m := range n.Membership() {
		resp.Members = append(resp.Members, &kvv1.Member{Id: m.ID, Address: m.Addr, Voter: m.Voter})
	}
	return resp, nil
}
