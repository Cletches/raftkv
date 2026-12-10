// Package kv is the key-value layer on top of Raft: the state machine that
// applies committed commands, the gRPC server clients talk to, and a client
// library that finds the leader and retries safely.
package kv

import (
	"fmt"

	"google.golang.org/protobuf/proto"

	kvv1 "github.com/Cletches/raftkv/gen/kv/v1"
)

// Result is what applying one command produced.
type Result struct {
	Found bool   // Get only
	Value []byte // Get only
	// SessionExpired reports that the command named a registered session
	// the state machine doesn't have: it expired, or never existed.
	// Nothing was applied.
	SessionExpired bool
	// SessionID is the new session's ID, for OP_REGISTER.
	SessionID uint64
}

type session struct {
	seq    uint64
	result Result
	// lastUsed is the leader's clock (Unix ms) at the session's latest
	// command, as recorded in the log. Expiry compares it with another
	// time from the log, never with this node's clock.
	lastUsed int64
}

// StateMachine is the in-memory map plus the per-client dedupe table. It is
// not safe for concurrent use: the Raft apply loop is its only caller. A
// restarted node rebuilds it from its latest snapshot (see Snapshot and
// RestoreStateMachine) and then re-applies the log after it.
type StateMachine struct {
	data map[string][]byte
	// sessions are keyed by the client's own random ID: clients from
	// before RegisterClient. A command for an unknown ID starts a session.
	sessions map[string]session
	// registered are keyed by session ID, the index of the OP_REGISTER
	// entry that opened them. A command for an unknown ID is rejected.
	registered map[uint64]session
	// version is the cluster version (DESIGN.md, Cluster version). It only
	// goes up.
	version uint32
}

// NewStateMachine returns an empty state machine.
func NewStateMachine() *StateMachine {
	return &StateMachine{data: map[string][]byte{}, sessions: map[string]session{}, registered: map[uint64]session{}}
}

// Apply runs the command in the log entry at index (DESIGN.md, Client
// sessions):
//
//   - If the command carries expire_before_ms, sessions last used before
//     then are dropped first.
//   - OP_REGISTER opens a session whose ID is index.
//   - OP_SET_VERSION raises the cluster version; it never lowers it.
//   - A write for a registered session the state machine doesn't have is
//     rejected (SessionExpired). It may be a retry of a write that was
//     applied before the session expired, so applying it could apply it
//     twice.
//   - A command whose sequence number its session has already used is not
//     applied again: the first result is returned instead. That is what
//     makes client retries safe.
func (s *StateMachine) Apply(index uint64, cmd *kvv1.Command) Result {
	if before := cmd.GetExpireBeforeMs(); before > 0 {
		s.expire(before)
	}
	now := cmd.GetTimeMs()
	if cmd.GetOp() == kvv1.Command_OP_REGISTER {
		s.registered[index] = session{lastUsed: now}
		return Result{SessionID: index}
	}
	if cmd.GetOp() == kvv1.Command_OP_SET_VERSION {
		s.version = max(s.version, cmd.GetClusterVersion())
		return Result{}
	}

	var last session
	var known bool
	switch id := cmd.GetSessionId(); {
	case id != 0:
		if last, known = s.registered[id]; !known {
			return Result{SessionExpired: true}
		}
	case cmd.GetClientId() != "":
		last, known = s.sessions[cmd.GetClientId()]
	}
	if known && cmd.GetSeq() <= last.seq {
		// A duplicate. Clients wait for each operation before sending the
		// next, so only the latest one can still be waiting.
		last.lastUsed = max(last.lastUsed, now)
		s.saveSession(cmd, last)
		return last.result
	}

	var r Result
	switch cmd.GetOp() {
	case kvv1.Command_OP_PUT:
		s.data[cmd.GetKey()] = cmd.GetValue()
	case kvv1.Command_OP_DELETE:
		delete(s.data, cmd.GetKey())
	case kvv1.Command_OP_GET:
		// The server no longer logs reads (it uses ReadIndex), but logs
		// written by v1.0.0 contain them, and replaying a log must give
		// the same result on every node.
		v, ok := s.data[cmd.GetKey()]
		r = Result{Found: ok, Value: v}
	}
	s.saveSession(cmd, session{seq: cmd.GetSeq(), result: r, lastUsed: max(last.lastUsed, now)})
	return r
}

// saveSession records sess as the command's session, if it has one.
func (s *StateMachine) saveSession(cmd *kvv1.Command, sess session) {
	switch {
	case cmd.GetSessionId() != 0:
		s.registered[cmd.GetSessionId()] = sess
	case cmd.GetClientId() != "":
		s.sessions[cmd.GetClientId()] = sess
	}
}

// expire drops every session last used before the given time.
func (s *StateMachine) expire(before int64) {
	for id, sess := range s.sessions {
		if sess.lastUsed < before {
			delete(s.sessions, id)
		}
	}
	for id, sess := range s.registered {
		if sess.lastUsed < before {
			delete(s.registered, id)
		}
	}
}

// Version reports the cluster version.
func (s *StateMachine) Version() uint32 { return s.version }

// Sessions reports how many sessions the dedupe table holds.
func (s *StateMachine) Sessions() int { return len(s.sessions) + len(s.registered) }

// Get reads key without changing anything, including the dedupe table.
// Reads don't need dedupe: serving one twice returns current data both
// times, and neither changes state.
func (s *StateMachine) Get(key string) Result {
	v, ok := s.data[key]
	return Result{Found: ok, Value: v}
}

// Snapshot encodes the whole state machine, dedupe table included.
func (s *StateMachine) Snapshot() ([]byte, error) {
	snap := &kvv1.StateSnapshot{
		Data:           s.data,
		Sessions:       make(map[string]*kvv1.Session, len(s.sessions)),
		Registered:     make(map[uint64]*kvv1.Session, len(s.registered)),
		ClusterVersion: s.version,
	}
	for id, sess := range s.sessions {
		snap.Sessions[id] = sess.toProto()
	}
	for id, sess := range s.registered {
		snap.Registered[id] = sess.toProto()
	}
	// Deterministic, so equal states give equal bytes.
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(snap)
	if err != nil {
		return nil, fmt.Errorf("kv: encode snapshot: %w", err)
	}
	return b, nil
}

// RestoreStateMachine decodes a state machine from Snapshot's output.
func RestoreStateMachine(b []byte) (*StateMachine, error) {
	snap := &kvv1.StateSnapshot{}
	if err := proto.Unmarshal(b, snap); err != nil {
		return nil, fmt.Errorf("kv: decode snapshot: %w", err)
	}
	s := NewStateMachine()
	for k, v := range snap.GetData() {
		s.data[k] = v
	}
	for id, sess := range snap.GetSessions() {
		s.sessions[id] = sessionFromProto(sess)
	}
	for id, sess := range snap.GetRegistered() {
		s.registered[id] = sessionFromProto(sess)
	}
	s.version = snap.GetClusterVersion()
	return s, nil
}

func (sess session) toProto() *kvv1.Session {
	return &kvv1.Session{Seq: sess.seq, Found: sess.result.Found, Value: sess.result.Value, LastUsedMs: sess.lastUsed}
}

func sessionFromProto(p *kvv1.Session) session {
	return session{seq: p.GetSeq(), result: Result{Found: p.GetFound(), Value: p.GetValue()}, lastUsed: p.GetLastUsedMs()}
}

// Len reports how many keys are stored.
func (s *StateMachine) Len() int { return len(s.data) }

func encodeCommand(cmd *kvv1.Command) ([]byte, error) {
	return proto.Marshal(cmd)
}

func decodeCommand(b []byte) (*kvv1.Command, error) {
	cmd := &kvv1.Command{}
	if err := proto.Unmarshal(b, cmd); err != nil {
		return nil, fmt.Errorf("kv: decode command: %w", err)
	}
	return cmd, nil
}
