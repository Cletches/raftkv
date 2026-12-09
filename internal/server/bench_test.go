package server

import (
	"context"
	"testing"
	"time"
)

// Get and Put latency through the real client against 5 nodes on loopback
// gRPC, with each node's state and log fsynced to its own data directory.
//
//	go test -run '^$' -bench . -benchtime 2000x ./internal/server/

func BenchmarkGet(b *testing.B) {
	c := startCluster(b, 5)
	c.leader()
	cl := c.client()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := cl.Put(ctx, "k", []byte("v")); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for b.Loop() {
		if _, _, err := cl.Get(ctx, "k"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPut(b *testing.B) {
	c := startCluster(b, 5)
	c.leader()
	cl := c.client()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	b.ResetTimer()
	for b.Loop() {
		if err := cl.Put(ctx, "k", []byte("v")); err != nil {
			b.Fatal(err)
		}
	}
}
