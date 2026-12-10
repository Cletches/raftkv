// Package transport carries Raft RPCs between nodes over gRPC.
//
// Client implements raft.Transport for the sending side. Server exposes a
// node's RPC handlers to the other nodes.
package transport

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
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
	HandleInstallSnapshot(*raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error)
	HandleTimeoutNow(*raft.TimeoutNowArgs) (*raft.TimeoutNowReply, error)
}

// MaxMessageSize caps one gRPC message in either direction. gRPC's default
// of 4 MiB is too small for a large value, or for a whole snapshot sent to
// a node older than v1.8, which takes snapshots only in one message.
const MaxMessageSize = 256 << 20

// ServerOptions returns the options a gRPC server needs to accept the
// messages Client sends.
func ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{grpc.MaxRecvMsgSize(MaxMessageSize), grpc.MaxSendMsgSize(MaxMessageSize)}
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
		PreVote:      req.GetPreVote(),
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

// InstallSnapshot implements raftv1.RaftServer: a whole snapshot.
func (s *Server) InstallSnapshot(_ context.Context, req *raftv1.InstallSnapshotRequest) (*raftv1.InstallSnapshotResponse, error) {
	return s.installSnapshot(req, 0, 0, false)
}

// InstallSnapshotChunk implements raftv1.RaftServer: one piece.
func (s *Server) InstallSnapshotChunk(_ context.Context, req *raftv1.InstallSnapshotRequest) (*raftv1.InstallSnapshotResponse, error) {
	return s.installSnapshot(req, req.GetOffset(), req.GetSize(), req.GetMore())
}

func (s *Server) installSnapshot(req *raftv1.InstallSnapshotRequest, offset, size uint64, more bool) (*raftv1.InstallSnapshotResponse, error) {
	snap := raft.Snapshot{
		Index: req.GetLastIncludedIndex(),
		Term:  req.GetLastIncludedTerm(),
		Data:  req.GetData(),
	}
	if b := req.GetMembership(); len(b) > 0 {
		m, err := raft.DecodeMembership(b)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		snap.Membership = m
	}
	reply, err := s.h.HandleInstallSnapshot(&raft.InstallSnapshotArgs{
		Term:     req.GetTerm(),
		LeaderID: req.GetLeaderId(),
		Snapshot: snap,
		Offset:   offset,
		Size:     size,
		More:     more,
	})
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return &raftv1.InstallSnapshotResponse{Term: reply.Term}, nil
}

// TimeoutNow implements raftv1.RaftServer.
func (s *Server) TimeoutNow(_ context.Context, req *raftv1.TimeoutNowRequest) (*raftv1.TimeoutNowResponse, error) {
	reply, err := s.h.HandleTimeoutNow(&raft.TimeoutNowArgs{Term: req.GetTerm(), LeaderID: req.GetLeaderId()})
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return &raftv1.TimeoutNowResponse{Term: reply.Term}, nil
}

// reconnectParams keeps gRPC's reconnect backoff under the 150 ms minimum
// election timeout. With gRPC's default (up to 120 s), a leader keeps
// failing to reach a restarted peer long after it is back; the peer hears
// no heartbeats, starts an election, and forces a needless leader change.
var reconnectParams = grpc.ConnectParams{
	Backoff: backoff.Config{
		BaseDelay:  20 * time.Millisecond,
		Multiplier: 1.6,
		Jitter:     0.2,
		MaxDelay:   100 * time.Millisecond,
	},
	MinConnectTimeout: 100 * time.Millisecond,
}

// Client sends Raft RPCs to peers. It opens one connection per peer on
// first use and reuses it. The caller's context sets each RPC's deadline.
type Client struct {
	mu       sync.Mutex
	addrs    map[string]string // peer ID -> host:port
	conns    map[string]*grpc.ClientConn
	failures map[string]int // consecutive failed RPCs per peer
}

// redialAfter is how many RPCs in a row may fail before the connection to
// a peer is thrown away and dialed fresh. A peer whose host vanished
// without closing its sockets (a killed container, a pulled cable) leaves
// a connection gRPC still believes is open; every RPC on it times out
// until keepalive notices, which is far longer than an election timeout.
// At 50 ms heartbeats, three failures is about 150-250 ms.
const redialAfter = 3

// record notes the outcome of one RPC to peer.
func (c *Client) record(peer string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil {
		delete(c.failures, peer)
		return
	}
	c.failures[peer]++
	if c.failures[peer] < redialAfter {
		return
	}
	delete(c.failures, peer)
	if conn, ok := c.conns[peer]; ok {
		conn.Close()
		delete(c.conns, peer)
	}
}

var _ raft.Transport = (*Client)(nil)

// NewClient returns a client for the given peers.
func NewClient(addrs map[string]string) *Client {
	a := maps.Clone(addrs)
	if a == nil {
		a = map[string]string{}
	}
	return &Client{addrs: a, conns: map[string]*grpc.ClientConn{}, failures: map[string]int{}}
}

// SetMembers records the addresses in a cluster configuration, so peers
// added since the client was built can be reached. A peer whose address
// changed is redialed. Members with no address keep the one the client
// already has. Wire it to raft.Config.MembershipChanged.
func (c *Client) SetMembers(m raft.Membership) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, x := range m {
		if x.Addr == "" || c.addrs[x.ID] == x.Addr {
			continue
		}
		c.addrs[x.ID] = x.Addr
		if conn, ok := c.conns[x.ID]; ok {
			conn.Close()
			delete(c.conns, x.ID)
		}
	}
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
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(reconnectParams),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(MaxMessageSize), grpc.MaxCallRecvMsgSize(MaxMessageSize)))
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
		PreVote:      args.PreVote,
	})
	c.record(peer, err)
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
	c.record(peer, err)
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
		req.Entries = append(req.Entries, &raftv1.LogEntry{Index: e.Index, Term: e.Term, Type: raftv1.EntryType(e.Type), Command: e.Command})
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
		a.Entries = append(a.Entries, raft.LogEntry{Index: e.GetIndex(), Term: e.GetTerm(), Type: raft.EntryType(e.GetType()), Command: e.GetCommand()})
	}
	return a
}

// InstallSnapshot implements raft.Transport.
func (c *Client) InstallSnapshot(ctx context.Context, peer string, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	stub, err := c.stub(peer)
	if err != nil {
		return nil, err
	}
	req := &raftv1.InstallSnapshotRequest{
		Term:              args.Term,
		LeaderId:          args.LeaderID,
		LastIncludedIndex: args.Snapshot.Index,
		LastIncludedTerm:  args.Snapshot.Term,
		Data:              args.Snapshot.Data,
	}
	if len(args.Snapshot.Membership) > 0 {
		req.Membership = raft.EncodeMembership(args.Snapshot.Membership)
	}
	var resp *raftv1.InstallSnapshotResponse
	if args.Offset == 0 && !args.More {
		resp, err = stub.InstallSnapshot(ctx, req) // whole: every version takes it
	} else {
		req.Offset, req.Size, req.More = args.Offset, args.Size, args.More
		resp, err = stub.InstallSnapshotChunk(ctx, req)
		if status.Code(err) == codes.Unimplemented {
			return nil, fmt.Errorf("%w: %v", raft.ErrSnapshotChunksUnsupported, err)
		}
	}
	c.record(peer, err)
	if err != nil {
		return nil, err
	}
	return &raft.InstallSnapshotReply{Term: resp.GetTerm()}, nil
}

// TimeoutNow implements raft.Transport.
func (c *Client) TimeoutNow(ctx context.Context, peer string, args *raft.TimeoutNowArgs) (*raft.TimeoutNowReply, error) {
	stub, err := c.stub(peer)
	if err != nil {
		return nil, err
	}
	resp, err := stub.TimeoutNow(ctx, &raftv1.TimeoutNowRequest{Term: args.Term, LeaderId: args.LeaderID})
	c.record(peer, err)
	if err != nil {
		return nil, err
	}
	return &raft.TimeoutNowReply{Term: resp.GetTerm()}, nil
}
