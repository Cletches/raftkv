package transport

import (
	"net"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/Cletches/raftkv/internal/raft"
	"github.com/Cletches/raftkv/internal/storage"
)

func TestAppendArgsRoundTrip(t *testing.T) {
	in := &raft.AppendEntriesArgs{
		Term: 7, LeaderID: "c", PrevLogIndex: 3, PrevLogTerm: 6, LeaderCommit: 2,
		Entries: []raft.LogEntry{{Index: 4, Term: 7, Command: []byte("put x 1")}, {Index: 5, Term: 7}},
	}
	out := appendArgsFromProto(appendArgsToProto(in))
	// proto3 turns an empty byte slice into nil; normalise before comparing.
	in.Entries[1].Command = nil
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("round trip changed the args:\n in: %+v\nout: %+v", in, out)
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
