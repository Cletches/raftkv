// Command raftkv runs one node of a raftkv cluster.
//
//	raftkv -id n1 -config cluster.json -data ./data/n1
package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/Cletches/raftkv/internal/config"
	"github.com/Cletches/raftkv/internal/server"
)

func main() {
	id := flag.String("id", "", "this node's ID, as listed in the config file")
	cfgPath := flag.String("config", "cluster.json", "cluster config file")
	dataDir := flag.String("data", "", "directory for this node's state and log (default ./data/<id>)")
	verbose := flag.Bool("v", false, "log elections, leadership changes and snapshots")
	snapEvery := flag.Uint64("snapshot-threshold", 0, "entries to apply between snapshots (0 = 8192)")
	flag.Parse()

	if *id == "" {
		log.Fatal("raftkv: -id is required")
	}
	cluster, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatal(err)
	}
	if *dataDir == "" {
		*dataDir = "data/" + *id
	}
	cfg := server.Config{ID: *id, Addrs: cluster.Nodes, DataDir: *dataDir, SnapshotThreshold: *snapEvery}
	if *verbose {
		cfg.Logf = log.Printf
	}

	node, err := server.Start(cfg)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("raftkv: node %s serving on %s (%d-node cluster, data in %s)", *id, cluster.Nodes[*id], len(cluster.Nodes), *dataDir)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	log.Printf("raftkv: shutting down")
	if err := node.Stop(); err != nil {
		log.Fatal(err)
	}
}
