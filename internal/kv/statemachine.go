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
}

type session struct {
	seq    uint64
	result Result
}

// StateMachine is the in-memory map plus the per-client dedupe table. It is
// not safe for concurrent use: the Raft apply loop is its only caller. A
// restarted node rebuilds it from its latest snapshot (see Snapshot and
// RestoreStateMachine) and then re-applies the log after it.
type StateMachine struct {
	data     map[string][]byte
	sessions map[string]session
}

// NewStateMachine returns an empty state machine.
func NewStateMachine() *StateMachine {
	return &StateMachine{data: map[string][]byte{}, sessions: map[string]session{}}
}

// Apply runs one command. A command whose sequence number this client has
// already used is not applied again: the first result is returned instead.
// That is what makes client retries safe.
func (s *StateMachine) Apply(cmd *kvv1.Command) Result {
	if cmd.GetClientId() != "" {
		if last, ok := s.sessions[cmd.GetClientId()]; ok && cmd.GetSeq() <= last.seq {
			// A duplicate. Clients wait for each operation before sending
			// the next, so only the latest one can still be waiting.
			return last.result
		}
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

	if cmd.GetClientId() != "" {
		s.sessions[cmd.GetClientId()] = session{seq: cmd.GetSeq(), result: r}
	}
	return r
}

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
		Data:     s.data,
		Sessions: make(map[string]*kvv1.Session, len(s.sessions)),
	}
	for id, sess := range s.sessions {
		snap.Sessions[id] = &kvv1.Session{Seq: sess.seq, Found: sess.result.Found, Value: sess.result.Value}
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
		s.sessions[id] = session{seq: sess.GetSeq(), result: Result{Found: sess.GetFound(), Value: sess.GetValue()}}
	}
	return s, nil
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
