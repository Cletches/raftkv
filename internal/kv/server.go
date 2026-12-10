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

// Proposer is the part of *raft.Node the server needs.
type Proposer interface {
	Propose(cmd []byte) (index, term uint64, isLeader bool, err error)
	ReadIndex(ctx context.Context) (uint64, error)
	Status() (term uint64, state raft.State, leaderID string)
	Membership() raft.Membership
	AddServer(ctx context.Context, id, addr string) error
	RemoveServer(ctx context.Context, id string) error
	TransferLeadership(ctx context.Context, id string) error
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
	// applied is the index of the last entry applied to sm. appliedCh is
	// closed and replaced on every apply, so reads can wait for an index.
	applied   uint64
	appliedCh chan struct{}
}

// NewServer returns a server with an empty state machine.
func NewServer() *Server {
	return &Server{
		ApplyTimeout: DefaultApplyTimeout,
		sm:           NewStateMachine(),
		waiters:      map[uint64]*waiter{},
		appliedCh:    make(chan struct{}),
	}
}

// SetNode attaches the Raft node. It exists because the node needs the
// server's Apply in its config, so the server is built first.
func (s *Server) SetNode(n Proposer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.node = n
}

// Register adds the KV and Cluster services to a gRPC server.
func (s *Server) Register(g *grpc.Server) {
	kvv1.RegisterKVServer(g, s)
	kvv1.RegisterClusterServer(g, &clusterService{s: s})
}

// notLeader is the header for a request this node can't serve because it
// isn't the leader. It names the leader and its address, when known.
func notLeader(n Proposer) *kvv1.ResponseHeader {
	_, _, leader := n.Status()
	h := &kvv1.ResponseHeader{NotLeader: true, LeaderId: leader}
	if m, ok := n.Membership().Get(leader); ok {
		h.LeaderAddress = m.Addr
	}
	return h
}

// Apply is the raft.Config.Apply callback. Raft calls it once per committed
// entry, in order, from one goroutine.
func (s *Server) Apply(e raft.LogEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var r Result
	// Skip a leader's no-op (empty) and configuration entries, which are
	// Raft's own business.
	if e.Type == raft.EntryNormal && len(e.Command) > 0 {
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
	s.applied = e.Index
	close(s.appliedCh)
	s.appliedCh = make(chan struct{})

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
		h := notLeader(s.node)
		s.mu.Unlock()
		return Result{}, h, nil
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
		return Result{}, notLeader(s.node), nil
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

// TakeSnapshot is the raft.Config.TakeSnapshot callback. Raft calls it on
// the apply goroutine, so the state machine is exactly at the last entry
// Apply saw.
func (s *Server) TakeSnapshot() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sm.Snapshot()
}

// RestoreSnapshot is the raft.Config.RestoreSnapshot callback: it replaces
// the state machine with the snapshot's.
func (s *Server) RestoreSnapshot(snap raft.Snapshot) error {
	sm, err := RestoreStateMachine(snap.Data)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sm = sm
	s.applied = snap.Index
	close(s.appliedCh)
	s.appliedCh = make(chan struct{})
	// A write waiting at an index the snapshot covers will never see its
	// own Apply. It may or may not be in the snapshot; we can't tell, so
	// report the leadership change. The client retries with the same
	// sequence number, and the dedupe table (restored above) answers if
	// it did commit.
	for idx, w := range s.waiters {
		if idx <= snap.Index {
			close(w.lost)
			delete(s.waiters, idx)
		}
	}
	return nil
}

// Get implements kvv1.KVServer. It serves the read from this node's state
// machine without writing to the log, using ReadIndex (DESIGN.md, Reads):
// the leader confirms with a majority that it still leads, then answers
// once it has applied through the commit index it recorded. A deposed or
// cut-off leader can't get that confirmation, so it never serves a stale
// value; the client times out there and tries another node.
func (s *Server) Get(ctx context.Context, req *kvv1.GetRequest) (*kvv1.GetResponse, error) {
	if _, _, err := s.header(req.GetHeader()); err != nil {
		return nil, err
	}
	s.mu.Lock()
	node := s.node
	s.mu.Unlock()
	if node == nil {
		return nil, status.Error(codes.Unavailable, "kv: node not ready")
	}

	ctx, cancel := context.WithTimeout(ctx, s.ApplyTimeout)
	defer cancel()
	idx, err := node.ReadIndex(ctx)
	switch {
	case errors.Is(err, raft.ErrNotLeader):
		return &kvv1.GetResponse{Header: notLeader(node)}, nil
	case err != nil:
		return nil, status.Error(codes.Unavailable, "kv: could not confirm leadership for a read: "+err.Error())
	}

	for {
		s.mu.Lock()
		if s.applied >= idx {
			r := s.sm.Get(req.GetKey())
			s.mu.Unlock()
			return &kvv1.GetResponse{Header: &kvv1.ResponseHeader{}, Found: r.Found, Value: r.Value}, nil
		}
		wait := s.appliedCh
		s.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return nil, status.Error(codes.Unavailable, "kv: timed out waiting to apply through the read index")
		}
	}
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
