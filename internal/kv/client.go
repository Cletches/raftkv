package kv

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	kvv1 "github.com/Cletches/raftkv/gen/kv/v1"
	"github.com/Cletches/raftkv/internal/raft"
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

	id string

	mu     sync.Mutex        // one operation at a time
	addrs  map[string]string // node ID -> host:port; grows as leaders are learned
	ids    []string          // the nodes the client was given, tried in turn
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
		addrs:          maps.Clone(addrs),
		ids:            ids,
		id:             hex.EncodeToString(b[:]),
		conns:          map[string]*grpc.ClientConn{},
	}
}

// Put sets key to value.
func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	return c.do(ctx, func(ctx context.Context, conn *grpc.ClientConn, h *kvv1.RequestHeader) (*kvv1.ResponseHeader, error) {
		resp, err := kvv1.NewKVClient(conn).Put(ctx, &kvv1.PutRequest{Header: h, Key: key, Value: value})
		return resp.GetHeader(), err
	})
}

// Get returns the value for key and whether it exists.
func (c *Client) Get(ctx context.Context, key string) ([]byte, bool, error) {
	var value []byte
	var found bool
	err := c.do(ctx, func(ctx context.Context, conn *grpc.ClientConn, h *kvv1.RequestHeader) (*kvv1.ResponseHeader, error) {
		resp, err := kvv1.NewKVClient(conn).Get(ctx, &kvv1.GetRequest{Header: h, Key: key})
		value, found = resp.GetValue(), resp.GetFound()
		return resp.GetHeader(), err
	})
	return value, found, err
}

// Delete removes key. Deleting a missing key is not an error.
func (c *Client) Delete(ctx context.Context, key string) error {
	return c.do(ctx, func(ctx context.Context, conn *grpc.ClientConn, h *kvv1.RequestHeader) (*kvv1.ResponseHeader, error) {
		resp, err := kvv1.NewKVClient(conn).Delete(ctx, &kvv1.DeleteRequest{Header: h, Key: key})
		return resp.GetHeader(), err
	})
}

// AddServer adds a server to the cluster as a voting member. Start it with
// -join first. It returns once the server has caught up and become a
// voter. Retrying is safe.
func (c *Client) AddServer(ctx context.Context, id, addr string) error {
	return c.do(ctx, func(ctx context.Context, conn *grpc.ClientConn, _ *kvv1.RequestHeader) (*kvv1.ResponseHeader, error) {
		resp, err := kvv1.NewClusterClient(conn).AddServer(ctx, &kvv1.AddServerRequest{Id: id, Address: addr})
		return resp.GetHeader(), err
	})
}

// RemoveServer takes a server out of the cluster. Retrying is safe.
func (c *Client) RemoveServer(ctx context.Context, id string) error {
	return c.do(ctx, func(ctx context.Context, conn *grpc.ClientConn, _ *kvv1.RequestHeader) (*kvv1.ResponseHeader, error) {
		resp, err := kvv1.NewClusterClient(conn).RemoveServer(ctx, &kvv1.RemoveServerRequest{Id: id})
		return resp.GetHeader(), err
	})
}

// TransferLeadership hands leadership to the voting member id, or, if id
// is empty, to the follower whose log is furthest along. It returns once
// the new leader has taken over. Naming the target makes it safe to retry.
func (c *Client) TransferLeadership(ctx context.Context, id string) error {
	return c.do(ctx, func(ctx context.Context, conn *grpc.ClientConn, _ *kvv1.RequestHeader) (*kvv1.ResponseHeader, error) {
		resp, err := kvv1.NewClusterClient(conn).TransferLeadership(ctx, &kvv1.TransferLeadershipRequest{Id: id})
		return resp.GetHeader(), err
	})
}

// Members returns the cluster's members, as the leader sees them.
func (c *Client) Members(ctx context.Context) (raft.Membership, error) {
	var m raft.Membership
	err := c.do(ctx, func(ctx context.Context, conn *grpc.ClientConn, _ *kvv1.RequestHeader) (*kvv1.ResponseHeader, error) {
		resp, err := kvv1.NewClusterClient(conn).ListMembers(ctx, &kvv1.ListMembersRequest{})
		m = nil
		for _, x := range resp.GetMembers() {
			m = append(m, raft.Member{ID: x.GetId(), Addr: x.GetAddress(), Voter: x.GetVoter()})
		}
		return resp.GetHeader(), err
	})
	return m, err
}

type call func(ctx context.Context, conn *grpc.ClientConn, h *kvv1.RequestHeader) (*kvv1.ResponseHeader, error)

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
		conn, err := c.conn(target)
		if err != nil {
			return err
		}
		attempt, cancel := context.WithTimeout(ctx, c.AttemptTimeout)
		resp, err := fn(attempt, conn, h)
		cancel()
		switch code := status.Code(err); {
		case code == codes.InvalidArgument || code == codes.FailedPrecondition:
			return fmt.Errorf("kv: %s", status.Convert(err).Message()) // retrying won't help
		case err != nil:
			lastErr = err
			c.leader = "" // node down or slow; try another
			time.Sleep(20 * time.Millisecond)
		case resp.GetNotLeader():
			lastErr = fmt.Errorf("node %s is not the leader", target)
			hint := resp.GetLeaderId()
			if addr := resp.GetLeaderAddress(); hint != "" && addr != "" && c.addrs[hint] != addr {
				// A leader the client wasn't told about, such as a node
				// added since it started, or one that moved.
				c.addrs[hint] = addr
				c.dropConn(hint)
			}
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

func (c *Client) conn(id string) (*grpc.ClientConn, error) {
	if conn, ok := c.conns[id]; ok {
		return conn, nil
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
	return conn, nil
}

func (c *Client) dropConn(id string) {
	if conn, ok := c.conns[id]; ok {
		conn.Close()
		delete(c.conns, id)
	}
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
