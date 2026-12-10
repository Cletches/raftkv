package transport

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	raftv1 "github.com/Cletches/raftkv/gen/raft/v1"
	"github.com/Cletches/raftkv/internal/raft"
	"github.com/Cletches/raftkv/internal/storage"
)

func TestAppendArgsRoundTrip(t *testing.T) {
	in := &raft.AppendEntriesArgs{
		Term: 7, LeaderID: "c", PrevLogIndex: 3, PrevLogTerm: 6, LeaderCommit: 2,
		Entries: []raft.LogEntry{
			{Index: 4, Term: 7, Command: []byte("put x 1")},
			{Index: 5, Term: 7},
			{Index: 6, Term: 7, Type: raft.EntryConfig, Command: raft.EncodeMembership(raft.Membership{{ID: "a", Voter: true}})},
		},
	}
	out := appendArgsFromProto(appendArgsToProto(in))
	// proto3 turns an empty byte slice into nil; normalise before comparing.
	in.Entries[1].Command = nil
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("round trip changed the args:\n in: %+v\nout: %+v", in, out)
	}
}

// snapshotCatcher records the InstallSnapshot it is sent.
type snapshotCatcher struct {
	got chan *raft.InstallSnapshotArgs
}

func (h *snapshotCatcher) HandleRequestVote(*raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	return nil, nil
}
func (h *snapshotCatcher) HandleAppendEntries(*raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	return nil, nil
}
func (h *snapshotCatcher) HandleTimeoutNow(*raft.TimeoutNowArgs) (*raft.TimeoutNowReply, error) {
	return nil, nil
}
func (h *snapshotCatcher) HandleInstallSnapshot(a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	h.got <- a
	return &raft.InstallSnapshotReply{Term: a.Term}, nil
}

// A snapshot's membership crosses the wire with it, and a client learns a
// peer's address from SetMembers.
func TestInstallSnapshotCarriesMembership(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	h := &snapshotCatcher{got: make(chan *raft.InstallSnapshotArgs, 1)}
	g := grpc.NewServer(ServerOptions()...)
	NewServer(h).Register(g)
	go g.Serve(lis)
	defer g.Stop()

	c := NewClient(nil) // knows no one yet
	defer c.Close()
	members := raft.Membership{{ID: "a", Addr: "10.0.0.1:1", Voter: true}, {ID: "b", Addr: lis.Addr().String()}}
	c.SetMembers(members)
	in := &raft.InstallSnapshotArgs{Term: 3, LeaderID: "a", Snapshot: raft.Snapshot{Index: 9, Term: 2, Membership: members, Data: []byte("state")}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.InstallSnapshot(ctx, "b", in); err != nil {
		t.Fatal(err)
	}
	if got := <-h.got; !reflect.DeepEqual(got, in) {
		t.Fatalf("server got %+v, want %+v", got, in)
	}
}

// Five real nodes on loopback gRPC, with on-disk state and logs, elect
// exactly one leader and replicate a command to all of them.
func TestFiveNodesElectLeaderOverGRPC(t *testing.T) {
	ids := []string{"a", "b", "c", "d", "e"}
	addrs := map[string]string{}
	listeners := map[string]net.Listener{}
	for _, id := range ids {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[id] = lis
		addrs[id] = lis.Addr().String()
	}

	nodes := map[string]*raft.Node{}
	var mu sync.Mutex
	applied := map[string][]string{}
	for i, id := range ids {
		client := NewClient(addrs)
		dir := t.TempDir()
		logStore, err := storage.OpenFileLogStore(filepath.Join(dir, "log"))
		if err != nil {
			t.Fatal(err)
		}
		node, err := raft.NewNode(raft.Config{
			ID:        id,
			Peers:     ids,
			Transport: client,
			Stable:    storage.NewFileStateStore(filepath.Join(dir, "state")),
			Log:       logStore,
			Seed:      int64(i + 1),
			Apply: func(e raft.LogEntry) {
				if len(e.Command) > 0 {
					mu.Lock()
					applied[id] = append(applied[id], string(e.Command))
					mu.Unlock()
				}
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		srv := grpc.NewServer()
		NewServer(node).Register(srv)
		go srv.Serve(listeners[id])

		nodes[id] = node
		t.Cleanup(func() {
			node.Stop()
			srv.Stop()
			client.Close()
			logStore.Close()
		})
	}
	for _, n := range nodes {
		n.Start()
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var leaders []string
		var leaderTerm uint64
		agree := true
		for _, id := range ids {
			term, state, _ := nodes[id].Status()
			if state == raft.Leader {
				leaders = append(leaders, id)
				leaderTerm = term
			}
		}
		if len(leaders) == 1 {
			for _, id := range ids {
				if _, _, known := nodes[id].Status(); known != leaders[0] {
					agree = false
				}
			}
			if agree {
				t.Logf("leader %s elected in term %d", leaders[0], leaderTerm)
				checkReplicates(t, nodes[leaders[0]], ids, &mu, applied)
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no single leader that every node agrees on within 5s")
}

func checkReplicates(t *testing.T, leader *raft.Node, ids []string, mu *sync.Mutex, applied map[string][]string) {
	t.Helper()
	if _, _, ok, err := leader.Propose([]byte("hello")); err != nil || !ok {
		t.Fatalf("Propose on leader: ok=%v err=%v", ok, err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		done := 0
		for _, id := range ids {
			if len(applied[id]) == 1 && applied[id][0] == "hello" {
				done++
			}
		}
		mu.Unlock()
		if done == len(ids) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("command was not applied on all five nodes within 3s")
}

// A piece of a larger snapshot crosses the wire with its offset, the
// whole size, and whether more follow.
func TestSnapshotPieceRoundTrip(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	h := &snapshotCatcher{got: make(chan *raft.InstallSnapshotArgs, 1)}
	g := grpc.NewServer(ServerOptions()...)
	NewServer(h).Register(g)
	go g.Serve(lis)
	defer g.Stop()

	c := NewClient(map[string]string{"b": lis.Addr().String()})
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, in := range []*raft.InstallSnapshotArgs{
		{Term: 3, LeaderID: "a", Snapshot: raft.Snapshot{Index: 9, Term: 2, Data: []byte("first")}, Size: 10, More: true},
		{Term: 3, LeaderID: "a", Snapshot: raft.Snapshot{Index: 9, Term: 2, Data: []byte("piece")}, Offset: 5, Size: 10},
	} {
		if _, err := c.InstallSnapshot(ctx, "b", in); err != nil {
			t.Fatal(err)
		}
		if got := <-h.got; !reflect.DeepEqual(got, in) {
			t.Fatalf("server got %+v, want %+v", got, in)
		}
	}
}

// oldRaftServer stands in for a node older than v1.8: it has no
// InstallSnapshotChunk.
type oldRaftServer struct {
	raftv1.UnimplementedRaftServer
	whole int
}

func (s *oldRaftServer) InstallSnapshot(_ context.Context, req *raftv1.InstallSnapshotRequest) (*raftv1.InstallSnapshotResponse, error) {
	s.whole++
	return &raftv1.InstallSnapshotResponse{Term: req.GetTerm()}, nil
}

// To a node that takes snapshots only whole, a piece fails with
// ErrSnapshotChunksUnsupported, and a whole snapshot still goes through.
func TestSnapshotPieceToOldNode(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	old := &oldRaftServer{}
	g := grpc.NewServer(ServerOptions()...)
	raftv1.RegisterRaftServer(g, old)
	go g.Serve(lis)
	defer g.Stop()

	c := NewClient(map[string]string{"b": lis.Addr().String()})
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	piece := &raft.InstallSnapshotArgs{Term: 3, LeaderID: "a", Snapshot: raft.Snapshot{Index: 9, Term: 2, Data: []byte("first")}, Size: 10, More: true}
	if _, err := c.InstallSnapshot(ctx, "b", piece); !errors.Is(err, raft.ErrSnapshotChunksUnsupported) {
		t.Fatalf("piece to an old node = %v, want ErrSnapshotChunksUnsupported", err)
	}
	whole := &raft.InstallSnapshotArgs{Term: 3, LeaderID: "a", Snapshot: raft.Snapshot{Index: 9, Term: 2, Data: []byte("everything")}}
	if _, err := c.InstallSnapshot(ctx, "b", whole); err != nil || old.whole != 1 {
		t.Fatalf("whole snapshot to an old node: err %v, received %d", err, old.whole)
	}
}
