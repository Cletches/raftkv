package transport

import (
	"net"
	"reflect"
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

// Five real nodes on loopback gRPC elect exactly one leader.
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
	for i, id := range ids {
		client := NewClient(addrs)
		node, err := raft.NewNode(raft.Config{
			ID:        id,
			Peers:     ids,
			Transport: client,
			Stable:    &storage.MemStateStore{},
			Seed:      int64(i + 1),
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
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no single leader that every node agrees on within 5s")
}
