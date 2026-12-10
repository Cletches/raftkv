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

// DefaultSessionTTL is how long a client session may sit idle before the
// leader expires it (DESIGN.md, Client sessions). It must be far longer
// than any client keeps retrying one operation.
const DefaultSessionTTL = time.Hour

// maxSweepInterval caps how often, in the leader's time, a command carries
// an expiry cutoff. Each one costs the state machine a pass over its
// sessions.
const maxSweepInterval = time.Minute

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
	// SessionTTL is how long a session may sit idle before this node, when
	// it leads, expires it. Zero or less turns expiry off.
	SessionTTL time.Duration
	// Version is the node version this node reports (DESIGN.md, Cluster
	// version). NewServer sets it to NodeVersion; tests lower it to stand
	// in for an older binary.
	Version uint32
	// VersionOf asks the node at an address for its node version.
	// NewServer sets it to a GetVersion call over gRPC.
	VersionOf func(ctx context.Context, addr string) (uint32, error)

	gate versionGate

	mu sync.Mutex
	// lastSweep is when this node last proposed an expiry cutoff.
	lastSweep time.Time
	node      Proposer
	sm        *StateMachine
	waiters   map[uint64]*waiter
	// applied is the index of the last entry applied to sm. appliedCh is
	// closed and replaced on every apply, so reads can wait for an index.
	applied   uint64
	appliedCh chan struct{}
}

// NewServer returns a server with an empty state machine.
func NewServer() *Server {
	return &Server{
		ApplyTimeout: DefaultApplyTimeout,
		SessionTTL:   DefaultSessionTTL,
		Version:      NodeVersion,
		VersionOf:    probeVersion,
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
			r = s.sm.Apply(e.Index, cmd)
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

// submit stamps cmd with this node's clock, proposes it, and waits until
// it is applied. Only the leader's proposals reach the log, so every time
// in the log is a leader's.
func (s *Server) submit(ctx context.Context, cmd *kvv1.Command) (Result, *kvv1.ResponseHeader, error) {
	s.mu.Lock()
	if s.node == nil {
		s.mu.Unlock()
		return Result{}, nil, status.Error(codes.Unavailable, "kv: node not ready")
	}
	now := time.Now()
	cmd.TimeMs = now.UnixMilli()
	sweep := s.SessionTTL > 0 && now.Sub(s.lastSweep) >= min(s.SessionTTL/10, maxSweepInterval)
	if sweep {
		cmd.ExpireBeforeMs = now.Add(-s.SessionTTL).UnixMilli()
	}
	b, err := encodeCommand(cmd)
	if err != nil {
		s.mu.Unlock()
		return Result{}, nil, status.Error(codes.Internal, err.Error())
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
	if sweep {
		s.lastSweep = now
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
		return r, &kvv1.ResponseHeader{SessionExpired: r.SessionExpired}, nil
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

// writeCommand starts the command for a write from its request header:
// a sequence number, and a session (session_id, or client_id from older
// clients).
func writeCommand(h *kvv1.RequestHeader, op kvv1.Command_Op) (*kvv1.Command, error) {
	if (h.GetSessionId() == 0 && h.GetClientId() == "") || h.GetSeq() == 0 {
		return nil, status.Error(codes.InvalidArgument, "kv: a session (session_id or client_id) and seq are required")
	}
	return &kvv1.Command{Op: op, SessionId: h.GetSessionId(), ClientId: h.GetClientId(), Seq: h.GetSeq()}, nil
}

// RegisterClient implements kvv1.KVServer.
//
// Sessions need every member to dedupe session writes, so the cluster
// version must allow them first. If it doesn't, the request fails with
// FailedPrecondition and the client keeps using its client ID.
func (s *Server) RegisterClient(ctx context.Context, _ *kvv1.RegisterClientRequest) (*kvv1.RegisterClientResponse, error) {
	switch err := s.ensureVersion(ctx, versionSessions); {
	case errors.Is(err, raft.ErrNotLeader):
		s.mu.Lock()
		n := s.node
		s.mu.Unlock()
		return &kvv1.RegisterClientResponse{Header: notLeader(n)}, nil
	case errors.Is(err, ErrVersionTooOld), errors.Is(err, ErrVersionUnknown):
		return nil, status.Error(codes.FailedPrecondition, "kv: sessions not enabled yet: "+err.Error())
	case err != nil:
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	r, h, err := s.submit(ctx, &kvv1.Command{Op: kvv1.Command_OP_REGISTER})
	if err != nil {
		return nil, err
	}
	return &kvv1.RegisterClientResponse{Header: h, SessionId: r.SessionID}, nil
}

// Put implements kvv1.KVServer.
func (s *Server) Put(ctx context.Context, req *kvv1.PutRequest) (*kvv1.PutResponse, error) {
	cmd, err := writeCommand(req.GetHeader(), kvv1.Command_OP_PUT)
	if err != nil {
		return nil, err
	}
	cmd.Key, cmd.Value = req.GetKey(), req.GetValue()
	_, h, err := s.submit(ctx, cmd)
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
	// Reads need no session: serving one twice changes nothing.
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
	cmd, err := writeCommand(req.GetHeader(), kvv1.Command_OP_DELETE)
	if err != nil {
		return nil, err
	}
	cmd.Key = req.GetKey()
	_, h, err := s.submit(ctx, cmd)
	if err != nil {
		return nil, err
	}
	return &kvv1.DeleteResponse{Header: h}, nil
}

// Sessions reports how many client sessions this node's state machine
// holds.
func (s *Server) Sessions() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sm.Sessions()
}

// Len reports how many keys this node's state machine holds.
func (s *Server) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sm.Len()
}
