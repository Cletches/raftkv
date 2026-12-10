// Package server assembles one raftkv node: on-disk state and log, the
// Raft node, the KV state machine, and a gRPC server that carries both the
// peer RPCs and the client API on one port.
package server

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"

	"google.golang.org/grpc"

	"github.com/Cletches/raftkv/internal/kv"
	"github.com/Cletches/raftkv/internal/raft"
	"github.com/Cletches/raftkv/internal/storage"
	"github.com/Cletches/raftkv/internal/transport"
)

// Config describes one node.
type Config struct {
	ID      string
	Addrs   map[string]string // every node's ID -> host:port, including this one
	DataDir string
	// Listener, if set, is used instead of listening on Addrs[ID]. Tests use
	// it to grab a free port first.
	Listener net.Listener
	Logf     func(format string, args ...any)
	// WrapTransport, if set, wraps the peer transport. Tests use it to
	// inject network partitions.
	WrapTransport func(id string, t raft.Transport) raft.Transport
	// SnapshotThreshold is how many entries are applied between snapshots.
	// Zero means raft.DefaultSnapshotThreshold.
	SnapshotThreshold uint64
	// TuneRaft, if set, adjusts the Raft config before the node is built.
	// Tests use it to turn off check-quorum.
	TuneRaft func(*raft.Config)
}

// Node is a running raftkv node.
type Node struct {
	Raft *raft.Node
	KV   *kv.Server

	grpc   *grpc.Server
	client *transport.Client
	log    *storage.FileLogStore
	done   chan error
}

// Start opens the data directory, recovers state, and starts serving.
func Start(cfg Config) (*Node, error) {
	if _, ok := cfg.Addrs[cfg.ID]; !ok {
		return nil, fmt.Errorf("server: no address for this node %q", cfg.ID)
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("server: data dir: %w", err)
	}
	logStore, err := storage.OpenFileLogStore(filepath.Join(cfg.DataDir, "raft.log"))
	if err != nil {
		return nil, err
	}

	peers := make([]string, 0, len(cfg.Addrs))
	for id := range cfg.Addrs {
		peers = append(peers, id)
	}
	kvs := kv.NewServer()
	client := transport.NewClient(cfg.Addrs)
	var peerTransport raft.Transport = client
	if cfg.WrapTransport != nil {
		peerTransport = cfg.WrapTransport(cfg.ID, client)
	}
	rcfg := raft.Config{
		ID:        cfg.ID,
		Peers:     peers,
		Transport: peerTransport,
		Stable:    storage.NewFileStateStore(filepath.Join(cfg.DataDir, "raft.state")),
		Log:       logStore,
		Apply:     kvs.Apply,
		Logf:      cfg.Logf,

		Snapshots:         storage.NewFileSnapshotStore(filepath.Join(cfg.DataDir, "raft.snapshot")),
		TakeSnapshot:      kvs.TakeSnapshot,
		RestoreSnapshot:   kvs.RestoreSnapshot,
		SnapshotThreshold: cfg.SnapshotThreshold,
	}
	if cfg.TuneRaft != nil {
		cfg.TuneRaft(&rcfg)
	}
	rn, err := raft.NewNode(rcfg)
	if err != nil {
		logStore.Close()
		return nil, err
	}
	kvs.SetNode(rn)

	lis := cfg.Listener
	if lis == nil {
		lis, err = net.Listen("tcp", cfg.Addrs[cfg.ID])
		if err != nil {
			logStore.Close()
			return nil, fmt.Errorf("server: listen: %w", err)
		}
	}
	g := grpc.NewServer(transport.ServerOptions()...)
	transport.NewServer(rn).Register(g)
	kvs.Register(g)

	n := &Node{Raft: rn, KV: kvs, grpc: g, client: client, log: logStore, done: make(chan error, 1)}
	go func() { n.done <- g.Serve(lis) }()
	rn.Start()
	return n, nil
}

// Stop shuts the node down: Raft first, so nothing new commits, then the
// gRPC server, then the files.
func (n *Node) Stop() error {
	n.Raft.Stop()
	n.grpc.Stop()
	err := <-n.done
	if errors.Is(err, grpc.ErrServerStopped) {
		err = nil
	}
	return errors.Join(err, n.client.Close(), n.log.Close())
}
