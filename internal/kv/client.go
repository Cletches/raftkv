package kv

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	kvv1 "github.com/Cletches/raftkv/gen/kv/v1"
	"github.com/Cletches/raftkv/internal/transport"
)

// DefaultAttemptTimeout bounds one try against one node.
const DefaultAttemptTimeout = 1500 * time.Millisecond

// Client talks to a raftkv cluster. It finds the leader on its own and
// retries until the caller's context ends. Every operation gets a fresh
// sequence number that is reused on retry, so a write that times out and
// is sent again still happens once.
//
// A Client runs one operation at a time; concurrent calls are serialized.
type Client struct {
	AttemptTimeout time.Duration

	addrs map[string]string // node ID -> host:port
	ids   []string
	id    string

	mu     sync.Mutex // one operation at a time
	seq    uint64
	leader string
	conns  map[string]*grpc.ClientConn
}

// NewClient returns a client for the cluster whose nodes are at addrs.
func NewClient(addrs map[string]string) *Client {
	ids := make([]string, 0, len(addrs))
	for id := range addrs {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	var b [8]byte
	_, _ = rand.Read(b[:])
	return &Client{
		AttemptTimeout: DefaultAttemptTimeout,
		addrs:          addrs,
		ids:            ids,
		id:             hex.EncodeToString(b[:]),
		conns:          map[string]*grpc.ClientConn{},
	}
}

// Put sets key to value.
func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	return c.do(ctx, func(ctx context.Context, stub kvv1.KVClient, h *kvv1.RequestHeader) (*kvv1.ResponseHeader, error) {
		resp, err := stub.Put(ctx, &kvv1.PutRequest{Header: h, Key: key, Value: value})
		return resp.GetHeader(), err
	})
}

// Get returns the value for key and whether it exists.
func (c *Client) Get(ctx context.Context, key string) ([]byte, bool, error) {
	var value []byte
	var found bool
	err := c.do(ctx, func(ctx context.Context, stub kvv1.KVClient, h *kvv1.RequestHeader) (*kvv1.ResponseHeader, error) {
		resp, err := stub.Get(ctx, &kvv1.GetRequest{Header: h, Key: key})
		value, found = resp.GetValue(), resp.GetFound()
		return resp.GetHeader(), err
	})
	return value, found, err
}

// Delete removes key. Deleting a missing key is not an error.
func (c *Client) Delete(ctx context.Context, key string) error {
	return c.do(ctx, func(ctx context.Context, stub kvv1.KVClient, h *kvv1.RequestHeader) (*kvv1.ResponseHeader, error) {
		resp, err := stub.Delete(ctx, &kvv1.DeleteRequest{Header: h, Key: key})
		return resp.GetHeader(), err
	})
}

type call func(ctx context.Context, stub kvv1.KVClient, h *kvv1.RequestHeader) (*kvv1.ResponseHeader, error)

func (c *Client) do(ctx context.Context, fn call) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	h := &kvv1.RequestHeader{ClientId: c.id, Seq: c.seq}

	next := 0 // round-robin position when there's no leader hint
	var lastErr error
	for {
		if err := ctx.Err(); err != nil {
			if lastErr != nil {
				return fmt.Errorf("kv: %w (last error: %v)", err, lastErr)
			}
			return err
		}
		target := c.leader
		if target == "" {
			target = c.ids[next%len(c.ids)]
			next++
		}
		stub, err := c.stub(target)
		if err != nil {
			return err
		}
		attempt, cancel := context.WithTimeout(ctx, c.AttemptTimeout)
		resp, err := fn(attempt, stub, h)
		cancel()
		switch {
		case err != nil:
			lastErr = err
			c.leader = "" // node down or slow; try another
			time.Sleep(20 * time.Millisecond)
		case resp.GetNotLeader():
			lastErr = fmt.Errorf("node %s is not the leader", target)
			hint := resp.GetLeaderId()
			if hint == target || c.addrs[hint] == "" {
				hint = ""
			}
			c.leader = hint
			if hint == "" {
				time.Sleep(50 * time.Millisecond) // election likely in progress
			}
		default:
			c.leader = target
			return nil
		}
	}
}

func (c *Client) stub(id string) (kvv1.KVClient, error) {
	if conn, ok := c.conns[id]; ok {
		return kvv1.NewKVClient(conn), nil
	}
	addr, ok := c.addrs[id]
	if !ok {
		return nil, fmt.Errorf("kv: unknown node %q", id)
	}
	// Raise the receive limit to match the servers', so a Get can return
	// a value larger than gRPC's default 4 MiB.
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(transport.MaxMessageSize)))
	if err != nil {
		return nil, fmt.Errorf("kv: dial %s: %w", id, err)
	}
	c.conns[id] = conn
	return kvv1.NewKVClient(conn), nil
}

// Close closes the client's connections.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var errs []error
	for id, conn := range c.conns {
		errs = append(errs, conn.Close())
		delete(c.conns, id)
	}
	return errors.Join(errs...)
}
