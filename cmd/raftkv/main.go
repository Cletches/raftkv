// Command raftkv runs one node of a raftkv cluster.
//
//	raftkv -id n1 -config cluster.json -data ./data/n1
//
// The config file lists the founding members. To grow the cluster later,
// start the new node with -join and add it from kvctl:
//
//	raftkv -id n4 -join -addr 127.0.0.1:7004 -data ./data/n4
//	kvctl add-server n4 127.0.0.1:7004
package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Cletches/raftkv/internal/config"
	"github.com/Cletches/raftkv/internal/server"
)

func main() {
	id := flag.String("id", "", "this node's ID, as listed in the config file")
	cfgPath := flag.String("config", "cluster.json", "cluster config file")
	dataDir := flag.String("data", "", "directory for this node's state and log (default ./data/<id>)")
	verbose := flag.Bool("v", false, "log elections, leadership changes and snapshots")
	snapEvery := flag.Uint64("snapshot-threshold", 0, "entries to apply between snapshots (0 = 8192)")
	sessionTTL := flag.Duration("session-ttl", time.Hour, "expire client sessions idle this long, when this node leads (0 = never)")
	join := flag.Bool("join", false, "join an existing cluster instead of founding one: ignore -config and wait to be added with kvctl add-server")
	addr := flag.String("addr", "", "host:port to listen on (required with -join)")
	flag.Parse()

	if *id == "" {
		log.Fatal("raftkv: -id is required")
	}
	if *dataDir == "" {
		*dataDir = "data/" + *id
	}
	cfg := server.Config{ID: *id, DataDir: *dataDir, SnapshotThreshold: *snapEvery, SessionTTL: *sessionTTL}
	if *sessionTTL == 0 {
		cfg.SessionTTL = -1 // never expire
	}
	if *join {
		if *addr == "" {
			log.Fatal("raftkv: -join needs -addr")
		}
		cfg.Join, cfg.Addr = true, *addr
	} else {
		cluster, err := config.Load(*cfgPath)
		if err != nil {
			log.Fatal(err)
		}
		cfg.Addrs = cluster.Nodes
		*addr = cluster.Nodes[*id]
	}
	if *verbose {
		cfg.Logf = log.Printf
	}

	node, err := server.Start(cfg)
	if err != nil {
		log.Fatal(err)
	}
	members := node.Raft.Membership()
	log.Printf("raftkv: node %s serving on %s (%d members, data in %s)", *id, *addr, len(members), *dataDir)
	if len(members) == 0 {
		log.Printf("raftkv: waiting to be added: kvctl add-server %s %s", *id, *addr)
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	log.Printf("raftkv: shutting down")
	if err := node.Stop(); err != nil {
		log.Fatal(err)
	}
}
