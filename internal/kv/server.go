package kv

import (
	"context"
	"errors"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	kvv1 "github.com/Cletches/raftkv/gen/kv/v1"
	"github.com/Cletches/raftkv/internal/raft"
)

// DefaultApplyTimeout bounds how long the server waits for a proposed
// command to be applied. A client that sees it times out retries; dedupe
// makes the retry safe.
const DefaultApplyTimeout = time.Second

var errLostLeadership = errors.New("kv: leadership lost before the command committed")

// Proposer is the part of *raft.Node the server needs.
type Proposer interface {
	Propose(cmd []byte) (index, term uint64, isLeader bool, err error)
	Status() (term uint64, state raft.State, leaderID string)
}

type waiter struct {
	term uint64
	done chan Result
	lost chan struct{}
}

// Server applies committed entries to a StateMachine and serves the KV gRPC
// service. Wire it up with raft.Config{Apply: server.Apply}, then
// server.SetNode(node) before serving.
type Server struct {
	kvv1.UnimplementedKVServer

	ApplyTimeout time.Duration

	mu      sync.Mutex
	node    Proposer
	sm      *StateMachine
	waiters map[uint64]*waiter
}

// NewServer returns a server with an empty state machine.
func NewServer() *Server {
	return &Server{
		ApplyTimeout: DefaultApplyTimeout,
		sm:           NewStateMachine(),
		waiters:      map[uint64]*waiter{},
	}
}

// SetNode attaches the Raft node. It exists because the node needs the
// server's Apply in its config, so the server is built first.
func (s *Server) SetNode(n Proposer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.node = n
}

// Register adds the KV service to a gRPC server.
func (s *Server) Register(g *grpc.Server) { kvv1.RegisterKVServer(g, s) }

// Apply is the raft.Config.Apply callback. Raft calls it once per committed
// entry, in order, from one goroutine.
func (s *Server) Apply(e raft.LogEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var r Result
	if len(e.Command) > 0 { // empty = a leader's no-op
		cmd, err := decodeCommand(e.Command)
		if err != nil {
			// Every node decodes the same bytes, so every node skips the
			// same entry and the state machines stay identical.
			cmd = nil
		}
		if cmd != nil {
			r = s.sm.Apply(cmd)
		}
	}

	w, ok := s.waiters[e.Index]
	if !ok {
		return
	}
	delete(s.waiters, e.Index)
	if w.term == e.Term {
		w.done <- r
	} else {
		// A different entry took this index: ours was overwritten.
		close(w.lost)
	}
}

// submit proposes cmd and waits until it is applied.
func (s *Server) submit(ctx context.Context, cmd *kvv1.Command) (Result, *kvv1.ResponseHeader, error) {
	b, err := encodeCommand(cmd)
	if err != nil {
		return Result{}, nil, status.Error(codes.Internal, err.Error())
	}

	s.mu.Lock()
	if s.node == nil {
		s.mu.Unlock()
		return Result{}, nil, status.Error(codes.Unavailable, "kv: node not ready")
	}
	// Propose and register under s.mu. Apply takes s.mu too, so the entry
	// can't be applied before its waiter exists.
	idx, term, isLeader, err := s.node.Propose(b)
	if err != nil {
		s.mu.Unlock()
		return Result{}, nil, status.Error(codes.Unavailable, err.Error())
	}
	if !isLeader {
		_, _, leader := s.node.Status()
		s.mu.Unlock()
		return Result{}, &kvv1.ResponseHeader{NotLeader: true, LeaderId: leader}, nil
	}
	w := &waiter{term: term, done: make(chan Result, 1), lost: make(chan struct{})}
	if old, ok := s.waiters[idx]; ok {
		// An earlier proposal at this index was cut from the log when
		// this node lost and regained leadership.
		close(old.lost)
	}
	s.waiters[idx] = w
	s.mu.Unlock()

	timeout := time.NewTimer(s.ApplyTimeout)
	defer timeout.Stop()
	select {
	case r := <-w.done:
		return r, &kvv1.ResponseHeader{}, nil
	case <-w.lost:
		_, _, leader := s.node.Status()
		return Result{}, &kvv1.ResponseHeader{NotLeader: true, LeaderId: leader}, nil
	case <-timeout.C:
	case <-ctx.Done():
	}
	s.mu.Lock()
	if s.waiters[idx] == w {
		delete(s.waiters, idx)
	}
	s.mu.Unlock()
	// The command may still commit later. That's fine: the client retries
	// with the same sequence number, and dedupe returns the first result.
	return Result{}, nil, status.Error(codes.Unavailable, "kv: timed out waiting for commit")
}

func (s *Server) header(h *kvv1.RequestHeader) (string, uint64, error) {
	if h.GetClientId() == "" || h.GetSeq() == 0 {
		return "", 0, status.Error(codes.InvalidArgument, "kv: client_id and seq are required")
	}
	return h.GetClientId(), h.GetSeq(), nil
}

// Put implements kvv1.KVServer.
func (s *Server) Put(ctx context.Context, req *kvv1.PutRequest) (*kvv1.PutResponse, error) {
	id, seq, err := s.header(req.GetHeader())
	if err != nil {
		return nil, err
	}
	_, h, err := s.submit(ctx, &kvv1.Command{Op: kvv1.Command_OP_PUT, Key: req.GetKey(), Value: req.GetValue(), ClientId: id, Seq: seq})
	if err != nil {
		return nil, err
	}
	return &kvv1.PutResponse{Header: h}, nil
}

// Get implements kvv1.KVServer. Reads go through the log too, so a deposed
// leader can't serve a stale value (DESIGN.md: ReadIndex is phase 2).
func (s *Server) Get(ctx context.Context, req *kvv1.GetRequest) (*kvv1.GetResponse, error) {
	id, seq, err := s.header(req.GetHeader())
	if err != nil {
		return nil, err
	}
	r, h, err := s.submit(ctx, &kvv1.Command{Op: kvv1.Command_OP_GET, Key: req.GetKey(), ClientId: id, Seq: seq})
	if err != nil {
		return nil, err
	}
	return &kvv1.GetResponse{Header: h, Found: r.Found, Value: r.Value}, nil
}

// Delete implements kvv1.KVServer.
func (s *Server) Delete(ctx context.Context, req *kvv1.DeleteRequest) (*kvv1.DeleteResponse, error) {
	id, seq, err := s.header(req.GetHeader())
	if err != nil {
		return nil, err
	}
	_, h, err := s.submit(ctx, &kvv1.Command{Op: kvv1.Command_OP_DELETE, Key: req.GetKey(), ClientId: id, Seq: seq})
	if err != nil {
		return nil, err
	}
	return &kvv1.DeleteResponse{Header: h}, nil
}

// Len reports how many keys this node's state machine holds.
func (s *Server) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sm.Len()
}
