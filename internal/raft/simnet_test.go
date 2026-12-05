package raft

import (
	"context"
	"errors"
	"math/rand"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/Cletches/raftkv/internal/storage"
)

var errUnreachable = errors.New("simnet: peer unreachable")

// simNet is an in-process network that tests control. It can disconnect
// nodes, drop messages, and delay them by a random amount.
type simNet struct {
	mu        sync.Mutex
	nodes     map[string]*Node
	connected map[string]bool
	rng       *rand.Rand
	dropRate  float64       // chance a request or reply is lost
	maxDelay  time.Duration // each request waits up to this long
}

func newSimNet(seed int64) *simNet {
	return &simNet{
		nodes:     map[string]*Node{},
		connected: map[string]bool{},
		rng:       rand.New(rand.NewSource(seed)),
	}
}

func (s *simNet) setUnreliable(dropRate float64, maxDelay time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropRate, s.maxDelay = dropRate, maxDelay
}

func (s *simNet) setConnected(id string, up bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.connected[id] = up
}

// route decides the fate of one message. It returns the target node, or
// nil if the message is lost.
func (s *simNet) route(from, to string) (*Node, time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.connected[from] || !s.connected[to] {
		return nil, 0
	}
	if s.dropRate > 0 && s.rng.Float64() < s.dropRate {
		return nil, 0
	}
	var delay time.Duration
	if s.maxDelay > 0 {
		delay = time.Duration(s.rng.Int63n(int64(s.maxDelay)))
	}
	return s.nodes[to], delay
}

// deliver sends one request and returns its reply, honouring partitions,
// drops, delays, and the caller's deadline.
func deliver[R any](ctx context.Context, s *simNet, from, to string, call func(*Node) (R, error)) (R, error) {
	var zero R
	node, delay := s.route(from, to)
	if node == nil {
		// A lost message looks like a timeout to the sender.
		<-ctx.Done()
		return zero, errUnreachable
	}
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return zero, ctx.Err()
		}
	}
	reply, err := call(node)
	if err != nil {
		return zero, err
	}
	// The reply can be lost too.
	if back, _ := s.route(to, from); back == nil {
		<-ctx.Done()
		return zero, errUnreachable
	}
	return reply, nil
}

type simTransport struct {
	net  *simNet
	from string
}

func (t *simTransport) RequestVote(ctx context.Context, peer string, args *RequestVoteArgs) (*RequestVoteReply, error) {
	return deliver(ctx, t.net, t.from, peer, func(n *Node) (*RequestVoteReply, error) {
		return n.HandleRequestVote(args)
	})
}

func (t *simTransport) AppendEntries(ctx context.Context, peer string, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	return deliver(ctx, t.net, t.from, peer, func(n *Node) (*AppendEntriesReply, error) {
		return n.HandleAppendEntries(args)
	})
}

// --- cluster harness ------------------------------------------------------

type cluster struct {
	t      *testing.T
	net    *simNet
	ids    []string
	stores map[string]*storage.MemStateStore
	seed   int64

	mu    sync.Mutex
	nodes map[string]*Node

	// Election Safety monitor: the leader seen for each term.
	leaderOf  map[uint64]string
	violation string
	stopWatch chan struct{}
	watchDone chan struct{}
}

func newCluster(t *testing.T, size int, seed int64) *cluster {
	t.Helper()
	c := &cluster{
		t:         t,
		net:       newSimNet(seed),
		stores:    map[string]*storage.MemStateStore{},
		seed:      seed,
		nodes:     map[string]*Node{},
		leaderOf:  map[uint64]string{},
		stopWatch: make(chan struct{}),
		watchDone: make(chan struct{}),
	}
	for i := range size {
		c.ids = append(c.ids, string(rune('a'+i)))
	}
	for _, id := range c.ids {
		c.stores[id] = &storage.MemStateStore{}
		c.startNode(id)
	}
	go c.watch()
	t.Cleanup(c.shutdown)
	return c
}

func (c *cluster) startNode(id string) {
	c.t.Helper()
	c.seed++
	n, err := NewNode(Config{
		ID:        id,
		Peers:     c.ids,
		Transport: &simTransport{net: c.net, from: id},
		Stable:    c.stores[id],
		Seed:      c.seed,
	})
	if err != nil {
		c.t.Fatalf("NewNode(%s): %v", id, err)
	}
	c.mu.Lock()
	c.nodes[id] = n
	c.mu.Unlock()
	c.net.mu.Lock()
	c.net.nodes[id] = n
	c.net.connected[id] = true
	c.net.mu.Unlock()
	n.Start()
}

// restart stops a node and starts a fresh one on the same stable store,
// like a process crash followed by a restart.
func (c *cluster) restart(id string) {
	c.t.Helper()
	c.node(id).Stop()
	c.startNode(id)
}

func (c *cluster) node(id string) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func (c *cluster) disconnect(id string) { c.net.setConnected(id, false) }
func (c *cluster) connect(id string)    { c.net.setConnected(id, true) }

func (c *cluster) isConnected(id string) bool {
	c.net.mu.Lock()
	defer c.net.mu.Unlock()
	return c.net.connected[id]
}

// watch samples every node's status and records a violation if two nodes
// ever claim leadership of the same term.
func (c *cluster) watch() {
	defer close(c.watchDone)
	tick := time.NewTicker(2 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-c.stopWatch:
			return
		case <-tick.C:
		}
		for _, id := range c.ids {
			term, state, _ := c.node(id).Status()
			if state != Leader {
				continue
			}
			c.mu.Lock()
			if prev, ok := c.leaderOf[term]; ok && prev != id && c.violation == "" {
				c.violation = "two leaders in term " + strconv.FormatUint(term, 10) + ": " + prev + " and " + id
			}
			c.leaderOf[term] = id
			c.mu.Unlock()
		}
	}
}

func (c *cluster) shutdown() {
	close(c.stopWatch)
	<-c.watchDone
	for _, id := range c.ids {
		c.node(id).Stop()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.violation != "" {
		c.t.Errorf("Election Safety violated: %s", c.violation)
	}
}

// checkOneLeader waits until the connected nodes agree on exactly one leader
// in the newest term any of them has reached, and returns its ID.
func (c *cluster) checkOneLeader() string {
	c.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var maxTerm uint64
		leaders := map[uint64][]string{}
		for _, id := range c.ids {
			if !c.isConnected(id) {
				continue
			}
			term, state, _ := c.node(id).Status()
			maxTerm = max(maxTerm, term)
			if state == Leader {
				leaders[term] = append(leaders[term], id)
			}
		}
		for term, ls := range leaders {
			if len(ls) > 1 {
				c.t.Fatalf("term %d has %d leaders: %v", term, len(ls), ls)
			}
		}
		if ls := leaders[maxTerm]; len(ls) == 1 {
			return ls[0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("no single leader elected within 3s")
	return ""
}

// checkNoLeader fails if any connected node thinks it is leader.
func (c *cluster) checkNoLeader() {
	c.t.Helper()
	for _, id := range c.ids {
		if !c.isConnected(id) {
			continue
		}
		if term, state, _ := c.node(id).Status(); state == Leader {
			c.t.Fatalf("connected node %s is leader of term %d, expected none", id, term)
		}
	}
}

func (c *cluster) term(id string) uint64 {
	term, _, _ := c.node(id).Status()
	return term
}
