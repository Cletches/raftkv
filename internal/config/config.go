// Package config reads the cluster file both binaries share.
package config

import (
	"encoding/json"
	"fmt"
	"os"
)

// Cluster maps each founding member's ID to the host:port it serves on.
// raftkv uses it only for a node's first start; after that the node's
// membership comes from its log (DESIGN.md, Membership changes). kvctl
// needs just one reachable node from it.
//
//	{"nodes": {"n1": "127.0.0.1:7001", "n2": "127.0.0.1:7002"}}
type Cluster struct {
	Nodes map[string]string `json:"nodes"`
}

// Load reads and checks a cluster file.
func Load(path string) (*Cluster, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	var c Cluster
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, fmt.Errorf("config: %s: %w", path, err)
	}
	if len(c.Nodes) == 0 {
		return nil, fmt.Errorf("config: %s lists no nodes", path)
	}
	for id, addr := range c.Nodes {
		if id == "" || addr == "" {
			return nil, fmt.Errorf("config: %s has an empty node ID or address", path)
		}
	}
	return &c, nil
}
