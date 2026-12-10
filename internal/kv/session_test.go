package kv

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	kvv1 "github.com/Cletches/raftkv/gen/kv/v1"
)

// --- state machine ----------------------------------------------------------

func register(at int64) *kvv1.Command {
	return &kvv1.Command{Op: kvv1.Command_OP_REGISTER, TimeMs: at}
}

// sput is a put in a registered session, stamped with the leader's time.
func sput(session, seq uint64, at int64, k, v string) *kvv1.Command {
	return &kvv1.Command{Op: kvv1.Command_OP_PUT, SessionId: session, Seq: seq, TimeMs: at, Key: k, Value: []byte(v)}
}

func TestRegisteredSessionDedupes(t *testing.T) {
	sm := NewStateMachine()
	if r := sm.Apply(5, register(1000)); r.SessionID != 5 {
		t.Fatalf("register at index 5 gave session %d, want 5", r.SessionID)
	}
	sm.Apply(6, sput(5, 1, 1001, "a", "1"))
	sm.Apply(7, del("other", 1, "a"))
	sm.Apply(8, sput(5, 1, 1002, "a", "1")) // late retry of session 5's first write
	if r := sm.Get("a"); r.Found {
		t.Fatal("a retried write in a registered session was applied twice")
	}
}

// A write for a session the state machine doesn't know is rejected, not
// applied: it may be the retry of a write that was applied before the
// session expired.
func TestUnknownSessionRejected(t *testing.T) {
	sm := NewStateMachine()
	if r := sm.Apply(1, sput(99, 1, 1000, "a", "1")); !r.SessionExpired {
		t.Fatalf("write in unknown session 99 = %+v, want SessionExpired", r)
	}
	if r := sm.Get("a"); r.Found {
		t.Fatal("a write in an unknown session was applied")
	}
	if n := sm.Sessions(); n != 0 {
		t.Fatalf("rejected write left %d sessions", n)
	}
}

// Sessions idle since before a command's cutoff are dropped, both kinds;
// one used since then survives.
func TestSessionsExpire(t *testing.T) {
	sm := NewStateMachine()
	sm.Apply(1, register(1000))
	sm.Apply(2, sput(1, 1, 1000, "a", "1"))
	sm.Apply(3, &kvv1.Command{Op: kvv1.Command_OP_PUT, ClientId: "legacy", Seq: 1, TimeMs: 1000, Key: "b"})
	sm.Apply(4, register(1000))
	sm.Apply(5, sput(4, 1, 5000, "c", "1")) // session 4 used again later
	if n := sm.Sessions(); n != 3 {
		t.Fatalf("%d sessions before expiry, want 3", n)
	}

	// The cutoff rides on any command; this one is session 4's.
	sm.Apply(6, &kvv1.Command{Op: kvv1.Command_OP_PUT, SessionId: 4, Seq: 2, TimeMs: 6000, ExpireBeforeMs: 3000, Key: "d"})
	if n := sm.Sessions(); n != 1 {
		t.Fatalf("%d sessions after expiry, want 1 (session 4)", n)
	}
	if r := sm.Apply(7, sput(1, 2, 6001, "e", "1")); !r.SessionExpired {
		t.Fatalf("write in expired session 1 = %+v, want SessionExpired", r)
	}
	if r := sm.Apply(8, sput(4, 3, 6002, "f", "1")); r.SessionExpired {
		t.Fatal("session 4, used since the cutoff, was expired")
	}
}

// A duplicate counts as use: a client stuck retrying one write keeps its
// session alive.
func TestDuplicateRefreshesSession(t *testing.T) {
	sm := NewStateMachine()
	sm.Apply(1, register(1000))
	sm.Apply(2, sput(1, 1, 1000, "a", "1"))
	sm.Apply(3, sput(1, 1, 5000, "a", "1")) // retry
	sm.Apply(4, &kvv1.Command{Op: kvv1.Command_OP_REGISTER, TimeMs: 6000, ExpireBeforeMs: 3000})
	if r := sm.Apply(5, sput(1, 2, 6001, "b", "1")); r.SessionExpired {
		t.Fatal("a session whose latest command was a retry at 5000 expired at cutoff 3000")
	}
}

// Snapshots keep registered sessions and last-use times, so a restored
// node expires exactly what the others do.
func TestSessionSnapshotRoundTrip(t *testing.T) {
	sm := NewStateMachine()
	sm.Apply(1, register(1000))
	sm.Apply(2, sput(1, 1, 1000, "a", "1"))
	sm.Apply(3, register(4000))
	sm.Apply(4, &kvv1.Command{Op: kvv1.Command_OP_PUT, ClientId: "legacy", Seq: 1, TimeMs: 2000, Key: "b"})
	b, err := sm.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	got, err := RestoreStateMachine(b)
	if err != nil {
		t.Fatal(err)
	}
	if r := got.Apply(5, sput(1, 1, 4500, "a", "2")); r.SessionExpired || got.Get("a").Value[0] != '1' {
		t.Fatal("after restore, session 1's retry was not recognised as a duplicate")
	}
	cut := &kvv1.Command{Op: kvv1.Command_OP_REGISTER, TimeMs: 6000, ExpireBeforeMs: 3000}
	sm.Apply(5, sput(1, 1, 4500, "a", "2"))
	sm.Apply(6, cut)
	got.Apply(6, cut)
	if sm.Sessions() != got.Sessions() {
		t.Fatalf("after the same cutoff: original has %d sessions, restored has %d", sm.Sessions(), got.Sessions())
	}
	if n := got.Sessions(); n != 3 { // 1 (used at 4500), 3 (4000), 6 (just opened); legacy (2000) gone
		t.Fatalf("restored node has %d sessions after the cutoff, want 3", n)
	}
}

// --- client -----------------------------------------------------------------

// scriptedKV is a KV server whose Put answers follow a script, to drive
// the client through session expiry.
type scriptedKV struct {
	kvv1.UnimplementedKVServer
	noRegister bool
	refuse     int // refuse this many RegisterClient calls (cluster version too low)

	mu        sync.Mutex
	registers int
	puts      []*kvv1.RequestHeader
	script    []string // per Put: "ok", "expired", or "unavailable"; then "ok"
}

func (s *scriptedKV) RegisterClient(context.Context, *kvv1.RegisterClientRequest) (*kvv1.RegisterClientResponse, error) {
	if s.noRegister {
		return nil, status.Error(codes.Unimplemented, "unknown method")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.refuse > 0 {
		s.refuse--
		return nil, status.Error(codes.FailedPrecondition, "sessions not enabled yet")
	}
	s.registers++
	return &kvv1.RegisterClientResponse{Header: &kvv1.ResponseHeader{}, SessionId: uint64(100 * s.registers)}, nil
}

func (s *scriptedKV) Put(_ context.Context, req *kvv1.PutRequest) (*kvv1.PutResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.puts = append(s.puts, req.GetHeader())
	step := "ok"
	if len(s.script) > 0 {
		step, s.script = s.script[0], s.script[1:]
	}
	switch step {
	case "expired":
		return &kvv1.PutResponse{Header: &kvv1.ResponseHeader{SessionExpired: true}}, nil
	case "unavailable":
		return nil, status.Error(codes.Unavailable, "timed out waiting for commit")
	}
	return &kvv1.PutResponse{Header: &kvv1.ResponseHeader{}}, nil
}

func scriptedClient(t *testing.T, s *scriptedKV) *Client {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer()
	kvv1.RegisterKVServer(g, s)
	go g.Serve(lis)
	t.Cleanup(g.Stop)
	c := NewClient(map[string]string{"n1": lis.Addr().String()})
	t.Cleanup(func() { c.Close() })
	return c
}

func testCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// The first try was answered "session expired", so it wasn't applied and
// no earlier try exists: the client opens a new session and sends again.
func TestClientRenewsExpiredSession(t *testing.T) {
	s := &scriptedKV{script: []string{"ok", "expired"}}
	c := scriptedClient(t, s)
	if err := c.Put(testCtx(t), "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := c.Put(testCtx(t), "b", []byte("2")); err != nil {
		t.Fatalf("Put after the session expired: %v", err)
	}
	if s.registers != 2 {
		t.Fatalf("client registered %d times, want 2", s.registers)
	}
	last := s.puts[len(s.puts)-1]
	if last.GetSessionId() != 200 || last.GetClientId() != "" {
		t.Fatalf("resent write had header %+v, want session 200", last)
	}
	if s.puts[1].GetSeq() != last.GetSeq() {
		t.Fatalf("resent write used seq %d, the expired try %d; the write should keep its number", last.GetSeq(), s.puts[1].GetSeq())
	}
}

// An earlier try timed out, so it may have been applied before the session
// expired. Sending the write again could apply it twice; the client
// reports that the outcome is unknown instead.
func TestClientReportsUnknownOutcome(t *testing.T) {
	s := &scriptedKV{script: []string{"unavailable", "expired"}}
	c := scriptedClient(t, s)
	if err := c.Put(testCtx(t), "a", []byte("1")); !errors.Is(err, ErrSessionExpired) {
		t.Fatalf("Put = %v, want ErrSessionExpired", err)
	}
	if len(s.puts) != 2 {
		t.Fatalf("client sent the write %d times, want 2 (no resend after expiry)", len(s.puts))
	}
	// The next write opens a new session.
	if err := c.Put(testCtx(t), "b", []byte("2")); err != nil {
		t.Fatal(err)
	}
	if s.registers != 2 {
		t.Fatalf("client registered %d times, want 2", s.registers)
	}
}

// Against a server from before sessions, the client falls back to its own
// random ID.
func TestClientFallsBackToClientID(t *testing.T) {
	s := &scriptedKV{noRegister: true}
	c := scriptedClient(t, s)
	if err := c.Put(testCtx(t), "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if h := s.puts[0]; h.GetClientId() == "" || h.GetSessionId() != 0 {
		t.Fatalf("header %+v, want a client ID and no session", h)
	}
}
