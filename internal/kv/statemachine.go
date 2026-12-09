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
// not safe for concurrent use: the Raft apply loop is its only caller. It
// is never persisted; a restarted node rebuilds it by re-applying the log.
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
