package kv

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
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

// ErrSessionExpired means the client's session expired while a write was
// being retried, so the cluster can no longer tell whether an earlier try
// was applied. The write may or may not have happened. The client opens a
// new session for its next write.
var ErrSessionExpired = errors.New("kv: session expired while retrying; the write may or may not have been applied")

// refusedError is a request the server refused, and would refuse again:
// InvalidArgument or FailedPrecondition.
type refusedError struct{ msg string }

func (e *refusedError) Error() string {
	if strings.HasPrefix(e.msg, "kv: ") { // the server's own errors say so already
		return e.msg
	}
	return "kv: " + e.msg
}

// errUnimplemented marks a call the server doesn't support.
var errUnimplemented = errors.New("kv: not supported by the server")

// Client talks to a raftkv cluster. It finds the leader on its own and
// retries until the caller's context ends. Before its first write it opens
// a session (RegisterClient). Every write gets a fresh sequence number in
// that session that is reused on retry, so a write that times out and is
// sent again still happens once.
//
// A Client runs one operation at a time; concurrent calls are serialized.
type Client struct {
	AttemptTimeout time.Duration

	// id is a random client ID. Servers older than v1.6, which can't open
	// sessions, use it as the session instead.
	id string

	mu      sync.Mutex        // one operation at a time
	addrs   map[string]string // node ID -> host:port; grows as leaders are learned
	ids     []string          // the nodes the client was given, tried in turn
	seq     uint64
	session uint64 // 0 until registered
	legacy  bool   // the server has no RegisterClient: use id
	// retrySession is when to try RegisterClient again after the cluster
	// refused sessions (its version is too low); until then, use id.
	retrySession time.Time
	leader       string
	conns        map[string]*grpc.ClientConn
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
	return c.write(ctx, func(ctx context.Context, conn *grpc.ClientConn, h *kvv1.RequestHeader) (*kvv1.ResponseHeader, error) {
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
	return c.write(ctx, func(ctx context.Context, conn *grpc.ClientConn, h *kvv1.RequestHeader) (*kvv1.ResponseHeader, error) {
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
	info, err := c.ClusterInfo(ctx)
	var m raft.Membership
	for _, x := range info.Members {
		m = append(m, x.Member)
	}
	return m, err
}

// ClusterInfo is the leader's view of the cluster.
type ClusterInfo struct {
	Members []MemberInfo
	// Version is the cluster version (DESIGN.md, Cluster version).
	Version uint32
}

// MemberInfo is one member and its node version.
type MemberInfo struct {
	raft.Member
	Version uint32
	// VersionKnown is false if the member didn't answer the leader.
	VersionKnown bool
}

// ClusterInfo returns the members, their versions, and the cluster
// version, as the leader sees them.
func (c *Client) ClusterInfo(ctx context.Context) (ClusterInfo, error) {
	var info ClusterInfo
	err := c.do(ctx, func(ctx context.Context, conn *grpc.ClientConn, _ *kvv1.RequestHeader) (*kvv1.ResponseHeader, error) {
		resp, err := kvv1.NewClusterClient(conn).ListMembers(ctx, &kvv1.ListMembersRequest{})
		info = ClusterInfo{Version: resp.GetClusterVersion()}
		for _, x := range resp.GetMembers() {
			info.Members = append(info.Members, MemberInfo{
				Member:       raft.Member{ID: x.GetId(), Addr: x.GetAddress(), Voter: x.GetVoter()},
				Version:      x.GetVersion(),
				VersionKnown: x.GetVersionKnown(),
			})
		}
		return resp.GetHeader(), err
	})
	return info, err
}

type call func(ctx context.Context, conn *grpc.ClientConn, h *kvv1.RequestHeader) (*kvv1.ResponseHeader, error)

// do runs fn, which needs no session (a read or a cluster change), at the
// leader.
func (c *Client) do(ctx context.Context, fn call) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++ // servers older than v1.6 want one on reads too
	_, _, err := c.send(ctx, c.header(), fn)
	return err
}

// write runs a write in the client's session (DESIGN.md, Client sessions).
// If the session has expired, the write was not applied this time. If no
// earlier try could have been applied either, the write goes again in a
// new session. Otherwise the outcome is unknown: ErrSessionExpired.
func (c *Client) write(ctx context.Context, fn call) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.registerLocked(ctx); err != nil {
		return err
	}
	c.seq++
	resp, uncertain, err := c.send(ctx, c.header(), fn)
	if err != nil || !resp.GetSessionExpired() {
		return err
	}
	c.session = 0
	if uncertain {
		return ErrSessionExpired
	}
	if err := c.registerLocked(ctx); err != nil {
		return err
	}
	resp, _, err = c.send(ctx, c.header(), fn)
	if err == nil && resp.GetSessionExpired() {
		c.session = 0
		return ErrSessionExpired // a brand-new session expired: the TTL is far too short
	}
	return err
}

// sessionRetryInterval is how long a client uses its client ID after the
// cluster refused to open a session.
const sessionRetryInterval = 30 * time.Second

// registerLocked opens a session if the client has none. If the cluster
// can't open sessions yet, the client goes on without one, using its
// client ID, and tries again later.
func (c *Client) registerLocked(ctx context.Context) error {
	if c.session != 0 || c.legacy || time.Now().Before(c.retrySession) {
		return nil
	}
	var id uint64
	_, _, err := c.send(ctx, &kvv1.RequestHeader{}, func(ctx context.Context, conn *grpc.ClientConn, _ *kvv1.RequestHeader) (*kvv1.ResponseHeader, error) {
		resp, err := kvv1.NewKVClient(conn).RegisterClient(ctx, &kvv1.RegisterClientRequest{})
		id = resp.GetSessionId()
		return resp.GetHeader(), err
	})
	switch {
	case errors.Is(err, errUnimplemented):
		c.legacy = true // a server older than v1.6: dedupe by client ID
		return nil
	case errors.As(err, new(*refusedError)):
		c.retrySession = time.Now().Add(sessionRetryInterval)
		return nil
	case err != nil:
		return fmt.Errorf("kv: open session: %w", err)
	}
	c.session = id
	return nil
}

// header is the request header for the current operation.
func (c *Client) header() *kvv1.RequestHeader {
	if c.session != 0 {
		return &kvv1.RequestHeader{SessionId: c.session, Seq: c.seq}
	}
	return &kvv1.RequestHeader{ClientId: c.id, Seq: c.seq}
}

// send tries fn until the leader answers it, following redirects and
// retrying failed attempts until ctx ends. uncertain reports that some
// attempt failed in a way that may have reached the leader: a timeout or
// a dropped connection, as opposed to a clean "not leader".
func (c *Client) send(ctx context.Context, h *kvv1.RequestHeader, fn call) (resp *kvv1.ResponseHeader, uncertain bool, err error) {
	next := 0 // round-robin position when there's no leader hint
	var lastErr error
	for {
		if err := ctx.Err(); err != nil {
			if lastErr != nil {
				return nil, uncertain, fmt.Errorf("kv: %w (last error: %v)", err, lastErr)
			}
			return nil, uncertain, err
		}
		target := c.leader
		if target == "" {
			target = c.ids[next%len(c.ids)]
			next++
		}
		conn, err := c.conn(target)
		if err != nil {
			return nil, uncertain, err
		}
		attempt, cancel := context.WithTimeout(ctx, c.AttemptTimeout)
		resp, err := fn(attempt, conn, h)
		cancel()
		switch code := status.Code(err); {
		case code == codes.Unimplemented:
			return nil, uncertain, fmt.Errorf("%w: %s", errUnimplemented, status.Convert(err).Message())
		case code == codes.InvalidArgument || code == codes.FailedPrecondition:
			return nil, uncertain, &refusedError{status.Convert(err).Message()} // retrying won't help
		case err != nil:
			lastErr = err
			uncertain = true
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
			return resp, uncertain, nil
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
