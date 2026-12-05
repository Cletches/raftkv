// Package transport carries Raft RPCs between nodes over gRPC.
//
// Client implements raft.Transport for the sending side. Server exposes a
// node's RPC handlers to the other nodes.
package transport

import (
	"context"
	"fmt"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	raftv1 "github.com/Cletches/raftkv/gen/raft/v1"
	"github.com/Cletches/raftkv/internal/raft"
)

// Handler is the receiving side of the Raft RPCs. *raft.Node implements it.
type Handler interface {
	HandleRequestVote(*raft.RequestVoteArgs) (*raft.RequestVoteReply, error)
	HandleAppendEntries(*raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error)
}

// Server serves the Raft gRPC service for one node.
type Server struct {
	raftv1.UnimplementedRaftServer
	h Handler
}

// NewServer wraps a node's handlers.
func NewServer(h Handler) *Server { return &Server{h: h} }

// Register adds the Raft service to a gRPC server.
func (s *Server) Register(g *grpc.Server) { raftv1.RegisterRaftServer(g, s) }

// RequestVote implements raftv1.RaftServer.
func (s *Server) RequestVote(_ context.Context, req *raftv1.RequestVoteRequest) (*raftv1.RequestVoteResponse, error) {
	reply, err := s.h.HandleRequestVote(&raft.RequestVoteArgs{
		Term:         req.GetTerm(),
		CandidateID:  req.GetCandidateId(),
		LastLogIndex: req.GetLastLogIndex(),
		LastLogTerm:  req.GetLastLogTerm(),
	})
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return &raftv1.RequestVoteResponse{Term: reply.Term, VoteGranted: reply.VoteGranted}, nil
}

// AppendEntries implements raftv1.RaftServer.
func (s *Server) AppendEntries(_ context.Context, req *raftv1.AppendEntriesRequest) (*raftv1.AppendEntriesResponse, error) {
	reply, err := s.h.HandleAppendEntries(appendArgsFromProto(req))
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return &raftv1.AppendEntriesResponse{Term: reply.Term, Success: reply.Success}, nil
}

// Client sends Raft RPCs to peers. It opens one connection per peer on
// first use and reuses it. The caller's context sets each RPC's deadline.
type Client struct {
	addrs map[string]string // peer ID -> host:port

	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

var _ raft.Transport = (*Client)(nil)

// NewClient returns a client for the given peers.
func NewClient(addrs map[string]string) *Client {
	return &Client{addrs: addrs, conns: map[string]*grpc.ClientConn{}}
}

func (c *Client) stub(peer string) (raftv1.RaftClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if conn, ok := c.conns[peer]; ok {
		return raftv1.NewRaftClient(conn), nil
	}
	addr, ok := c.addrs[peer]
	if !ok {
		return nil, fmt.Errorf("transport: unknown peer %q", peer)
	}
	// v1 runs without TLS (see DESIGN.md, out of scope).
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("transport: dial %s: %w", peer, err)
	}
	c.conns[peer] = conn
	return raftv1.NewRaftClient(conn), nil
}

// RequestVote implements raft.Transport.
func (c *Client) RequestVote(ctx context.Context, peer string, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	stub, err := c.stub(peer)
	if err != nil {
		return nil, err
	}
	resp, err := stub.RequestVote(ctx, &raftv1.RequestVoteRequest{
		Term:         args.Term,
		CandidateId:  args.CandidateID,
		LastLogIndex: args.LastLogIndex,
		LastLogTerm:  args.LastLogTerm,
	})
	if err != nil {
		return nil, err
	}
	return &raft.RequestVoteReply{Term: resp.GetTerm(), VoteGranted: resp.GetVoteGranted()}, nil
}

// AppendEntries implements raft.Transport.
func (c *Client) AppendEntries(ctx context.Context, peer string, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	stub, err := c.stub(peer)
	if err != nil {
		return nil, err
	}
	resp, err := stub.AppendEntries(ctx, appendArgsToProto(args))
	if err != nil {
		return nil, err
	}
	return &raft.AppendEntriesReply{Term: resp.GetTerm(), Success: resp.GetSuccess()}, nil
}

// Close closes every open connection.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var first error
	for peer, conn := range c.conns {
		if err := conn.Close(); err != nil && first == nil {
			first = err
		}
		delete(c.conns, peer)
	}
	return first
}

func appendArgsToProto(a *raft.AppendEntriesArgs) *raftv1.AppendEntriesRequest {
	req := &raftv1.AppendEntriesRequest{
		Term:         a.Term,
		LeaderId:     a.LeaderID,
		PrevLogIndex: a.PrevLogIndex,
		PrevLogTerm:  a.PrevLogTerm,
		LeaderCommit: a.LeaderCommit,
	}
	for _, e := range a.Entries {
		req.Entries = append(req.Entries, &raftv1.LogEntry{Index: e.Index, Term: e.Term, Command: e.Command})
	}
	return req
}

func appendArgsFromProto(req *raftv1.AppendEntriesRequest) *raft.AppendEntriesArgs {
	a := &raft.AppendEntriesArgs{
		Term:         req.GetTerm(),
		LeaderID:     req.GetLeaderId(),
		PrevLogIndex: req.GetPrevLogIndex(),
		PrevLogTerm:  req.GetPrevLogTerm(),
		LeaderCommit: req.GetLeaderCommit(),
	}
	for _, e := range req.GetEntries() {
		a.Entries = append(a.Entries, raft.LogEntry{Index: e.GetIndex(), Term: e.GetTerm(), Command: e.GetCommand()})
	}
	return a
}
