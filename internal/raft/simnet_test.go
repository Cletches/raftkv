package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
)

var errUnreachable = errors.New("simnet: peer unreachable")

// simNet is an in-process network that tests control. It can disconnect
// nodes, drop messages, and delay them by a random amount.
type simNet struct {
	mu        sync.Mutex
	nodes     map[string]*Node
	connected map[string]bool
	group     map[string]int     // nodes talk only within the same group
	cut       map[[2]string]bool // single links cut in both directions
	rng       *rand.Rand
	dropRate  float64       // chance a request or reply is lost
	maxDelay  time.Duration // each request waits up to this long

	// bandwidth, if set, holds every AppendEntries that carries entries
	// for as long as its commands take to send at this many bytes per
	// second, like a slow link. inflight and maxInflight count such calls
	// per link, to check flow control.
	bandwidth   int
	inflight    map[[2]string]int
	maxInflight int
	transfers   map[[2]string]int // AppendEntries with entries sent, per link
}

func newSimNet(seed int64) *simNet {
	return &simNet{
		nodes:     map[string]*Node{},
		connected: map[string]bool{},
		group:     map[string]int{},
		cut:       map[[2]string]bool{},
		inflight:  map[[2]string]int{},
		transfers: map[[2]string]int{},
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
	if !s.connected[from] || !s.connected[to] || s.group[from] != s.group[to] || s.cut[link(from, to)] {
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

// link names the connection between two nodes, whichever way round.
func link(a, b string) [2]string {
	if a > b {
		a, b = b, a
	}
	return [2]string{a, b}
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

func (t *simTransport) InstallSnapshot(ctx context.Context, peer string, args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	return deliver(ctx, t.net, t.from, peer, func(n *Node) (*InstallSnapshotReply, error) {
		return n.HandleInstallSnapshot(args)
	})
}

func (t *simTransport) TimeoutNow(ctx context.Context, peer string, args *TimeoutNowArgs) (*TimeoutNowReply, error) {
	return deliver(ctx, t.net, t.from, peer, func(n *Node) (*TimeoutNowReply, error) {
		return n.HandleTimeoutNow(args)
	})
}

func (t *simTransport) AppendEntries(ctx context.Context, peer string, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	if len(args.Entries) > 0 {
		key := [2]string{t.from, peer}
		t.net.mu.Lock()
		t.net.inflight[key]++
		t.net.transfers[key]++
		t.net.maxInflight = max(t.net.maxInflight, t.net.inflight[key])
		var delay time.Duration
		if t.net.bandwidth > 0 {
			size := 0
			for _, e := range args.Entries {
				size += len(e.Command)
			}
			delay = time.Duration(size) * time.Second / time.Duration(t.net.bandwidth)
		}
		t.net.mu.Unlock()
		defer func() {
			t.net.mu.Lock()
			t.net.inflight[key]--
			t.net.mu.Unlock()
		}()
		if delay > 0 {
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	return deliver(ctx, t.net, t.from, peer, func(n *Node) (*AppendEntriesReply, error) {
		return n.HandleAppendEntries(args)
	})
}

// --- cluster harness ------------------------------------------------------

type cluster struct {
	t   *testing.T
	net *simNet
	// ids is the nodes the helpers wait on and check: the founders plus
	// nodes added with addNode, minus those retired. Only the test
	// goroutine changes it, under mu; watch reads nodes instead.
	ids []string
	// founders is the starting configuration every founding node gets as
	// Config.Peers. Nodes added with addNode get none: they join.
	founders []string
	joiners  map[string]bool
	stores   map[string]*memStable
	logs     map[string]*memLog
	snaps    map[string]*memSnap
	seed     int64
	tune     func(*Config) // adjusts every node's config; may be nil

	mu    sync.Mutex
	nodes map[string]*Node

	// What each node has applied, and the entry applied at each index by
	// anyone. Two different entries at one index break State Machine Safety.
	applied   map[string][]LogEntry
	committed map[uint64]LogEntry
	restores  map[string]int // snapshots each node has restored

	// Election Safety monitor: the leader seen for each term.
	leaderOf  map[uint64]string
	violation string
	stopWatch chan struct{}
	watchDone chan struct{}
}

func newCluster(t *testing.T, size int, seed int64) *cluster {
	t.Helper()
	return newClusterWith(t, size, seed, nil)
}

// newClusterWith is newCluster with tune applied to every node's config,
// for tests that need a feature off or a timing changed.
func newClusterWith(t *testing.T, size int, seed int64, tune func(*Config)) *cluster {
	t.Helper()
	c := &cluster{
		tune:      tune,
		t:         t,
		net:       newSimNet(seed),
		stores:    map[string]*memStable{},
		logs:      map[string]*memLog{},
		snaps:     map[string]*memSnap{},
		applied:   map[string][]LogEntry{},
		committed: map[uint64]LogEntry{},
		restores:  map[string]int{},
		// Node seeds count up from here. Spacing clusters 1000 apart keeps
		// seed s and seed s+1 from sharing node timeouts.
		seed:      seed * 1000,
		nodes:     map[string]*Node{},
		joiners:   map[string]bool{},
		leaderOf:  map[uint64]string{},
		stopWatch: make(chan struct{}),
		watchDone: make(chan struct{}),
	}
	for i := range size {
		c.ids = append(c.ids, string(rune('a'+i)))
	}
	c.founders = slices.Clone(c.ids)
	for _, id := range c.ids {
		c.stores[id] = &memStable{}
		c.logs[id] = &memLog{}
		c.snaps[id] = &memSnap{}
		c.startNode(id)
	}
	go c.watch()
	t.Cleanup(c.shutdown)
	return c
}

func (c *cluster) startNode(id string) {
	c.t.Helper()
	c.seed++
	peers := c.founders
	if c.joiners[id] {
		peers = nil
	}
	cfg := Config{
		ID:              id,
		Peers:           peers,
		Transport:       &simTransport{net: c.net, from: id},
		Stable:          c.stores[id],
		Log:             c.logs[id],
		Snapshots:       c.snaps[id],
		Apply:           func(e LogEntry) { c.onApply(id, e) },
		TakeSnapshot:    func() ([]byte, error) { return c.takeSnapshot(id) },
		RestoreSnapshot: func(s Snapshot) error { return c.restoreSnapshot(id, s) },
		Seed:            c.seed,
	}
	if c.tune != nil {
		c.tune(&cfg)
	}
	// The state machine is rebuilt from the snapshot (inside NewNode) and
	// the log, so clear it first.
	c.mu.Lock()
	c.applied[id] = nil
	c.mu.Unlock()
	n, err := NewNode(cfg)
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

// addNode starts a new node that is in no configuration: it waits for the
// leader to add it. From here on the helpers count it like any other node.
func (c *cluster) addNode(id string) {
	c.t.Helper()
	c.stores[id] = &memStable{}
	c.logs[id] = &memLog{}
	c.snaps[id] = &memSnap{}
	c.joiners[id] = true
	c.mu.Lock()
	c.ids = append(c.ids, id)
	c.mu.Unlock()
	c.startNode(id)
}

// retire stops the helpers from waiting on or checking a node, after it
// has been removed from the configuration. It keeps running (and stays
// connected) until the cluster shuts down, so tests can see what a removed
// node does.
func (c *cluster) retire(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ids = slices.DeleteFunc(slices.Clone(c.ids), func(x string) bool { return x == id })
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

// partition splits the cluster in two: nodes in side can talk to each other
// but not to anyone else. heal puts everyone back in one group.
func (c *cluster) partition(side ...string) {
	c.t.Helper()
	c.split(side, c.without(side...))
}

// split divides the cluster into any number of groups; nodes reach each
// other only within their own group. Every node must be in exactly one
// group, so a typo can't silently leave a node on a side of its own.
func (c *cluster) split(groups ...[]string) {
	c.t.Helper()
	seen := map[string]bool{}
	for _, g := range groups {
		for _, id := range g {
			if !slices.Contains(c.ids, id) {
				c.t.Fatalf("split: unknown node %q", id)
			}
			if seen[id] {
				c.t.Fatalf("split: node %s is in more than one group", id)
			}
			seen[id] = true
		}
	}
	if len(seen) != len(c.ids) {
		c.t.Fatalf("split: groups %v cover %d of %d nodes", groups, len(seen), len(c.ids))
	}
	c.net.mu.Lock()
	defer c.net.mu.Unlock()
	for i, g := range groups {
		for _, id := range g {
			c.net.group[id] = i + 1
		}
	}
}

// cutLink breaks the connection between a and b only. Each can still
// reach everyone else.
func (c *cluster) cutLink(a, b string) {
	c.net.mu.Lock()
	defer c.net.mu.Unlock()
	c.net.cut[link(a, b)] = true
}

// heal removes every partition and cut link. Disconnected nodes stay
// disconnected.
func (c *cluster) heal() {
	c.net.mu.Lock()
	defer c.net.mu.Unlock()
	clear(c.net.group)
	clear(c.net.cut)
}

// without returns the cluster's IDs minus the given ones, in order.
func (c *cluster) without(drop ...string) []string {
	var out []string
	for _, id := range c.ids {
		if !slices.Contains(drop, id) {
			out = append(out, id)
		}
	}
	return out
}

// currentLeader returns the node that leads the highest term right now, or
// "" if no node is leader. It does not wait.
func (c *cluster) currentLeader() string {
	var leader string
	var best uint64
	for _, id := range c.ids {
		if term, state, _ := c.node(id).Status(); state == Leader && term >= best {
			leader, best = id, term
		}
	}
	return leader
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
		c.mu.Lock()
		nodes := maps.Clone(c.nodes)
		c.mu.Unlock()
		for id, n := range nodes {
			term, state, _ := n.Status()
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
	c.mu.Lock()
	nodes := maps.Clone(c.nodes)
	c.mu.Unlock()
	for _, n := range nodes {
		n.Stop()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.violation != "" {
		c.t.Errorf("safety violated: %s", c.violation)
	}
}

// checkOneLeader waits until the connected nodes agree on exactly one leader
// in the newest term any of them has reached, and returns its ID.
func (c *cluster) checkOneLeader() string {
	c.t.Helper()
	return c.checkOneLeaderIn(c.ids)
}

// checkOneLeaderIn is checkOneLeader limited to one group, such as the
// majority side of a partition. Nodes outside the group are ignored, which
// matters because a cut-off minority keeps raising its term and would
// otherwise hold the newest term with no leader in it.
func (c *cluster) checkOneLeaderIn(group []string) string {
	c.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var maxTerm uint64
		leaders := map[uint64][]string{}
		for _, id := range group {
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
	c.t.Fatalf("no single leader elected among %v within 3s", group)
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

func (c *cluster) onApply(id string, e LogEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if want := uint64(len(c.applied[id]) + 1); e.Index != want && c.violation == "" {
		c.violation = fmt.Sprintf("%s applied index %d, expected %d (out of order or skipped)", id, e.Index, want)
	}
	if prev, ok := c.committed[e.Index]; ok && (prev.Term != e.Term || string(prev.Command) != string(e.Command)) && c.violation == "" {
		c.violation = fmt.Sprintf("State Machine Safety: index %d applied as term %d %q by one node and term %d %q by %s",
			e.Index, prev.Term, prev.Command, e.Term, e.Command, id)
	}
	c.committed[e.Index] = e
	c.applied[id] = append(c.applied[id], e)
}

// The test state machine is the list of entries a node has applied, so a
// snapshot is that whole list. Restoring one checks every entry in it
// against what other nodes applied, so a snapshot that disagrees with the
// committed log breaks State Machine Safety just as a wrong Apply would.
func (c *cluster) takeSnapshot(id string) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return json.Marshal(c.applied[id])
}

func (c *cluster) restoreSnapshot(id string, s Snapshot) error {
	var entries []LogEntry
	if err := json.Unmarshal(s.Data, &entries); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if uint64(len(entries)) != s.Index && c.violation == "" {
		c.violation = fmt.Sprintf("%s restored a snapshot at index %d holding %d entries", id, s.Index, len(entries))
	}
	for i, e := range entries {
		if e.Index != uint64(i+1) && c.violation == "" {
			c.violation = fmt.Sprintf("%s restored a snapshot with entry %d at position %d", id, e.Index, i+1)
		}
		if prev, ok := c.committed[e.Index]; ok && (prev.Term != e.Term || string(prev.Command) != string(e.Command)) && c.violation == "" {
			c.violation = fmt.Sprintf("State Machine Safety: %s restored index %d as term %d %q, applied elsewhere as term %d %q",
				id, e.Index, e.Term, e.Command, prev.Term, prev.Command)
		}
		c.committed[e.Index] = e
	}
	c.applied[id] = entries
	c.restores[id]++
	return nil
}

func (c *cluster) restoreCount(id string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.restores[id]
}

// appliedCmds returns the non-empty commands a node has applied, in order.
func (c *cluster) appliedCmds(id string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, e := range c.applied[id] {
		if e.Type == EntryNormal && len(e.Command) > 0 {
			out = append(out, string(e.Command))
		}
	}
	return out
}

// propose submits cmd through whichever node is leader, retrying for up to
// timeout until the command is applied on every connected node. It returns
// the index it committed at.
func (c *cluster) propose(cmd string, timeout time.Duration) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, id := range c.ids {
			if !c.isConnected(id) {
				continue
			}
			idx, term, ok, err := c.node(id).Propose([]byte(cmd))
			if err != nil || !ok {
				continue
			}
			// Wait up to 1s for this attempt to commit everywhere.
			wait := time.Now().Add(time.Second)
			for time.Now().Before(wait) {
				if c.appliedEverywhere(idx, term, cmd) {
					return idx
				}
				time.Sleep(10 * time.Millisecond)
			}
			break // leadership may have changed; look again
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("command %q was not applied on every connected node within %v", cmd, timeout)
	return 0
}

func (c *cluster) appliedEverywhere(idx, term uint64, cmd string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range c.ids {
		if !c.isConnectedLocked(id) {
			continue
		}
		a := c.applied[id]
		if uint64(len(a)) < idx || a[idx-1].Term != term || string(a[idx-1].Command) != cmd {
			return false
		}
	}
	return true
}

func (c *cluster) isConnectedLocked(id string) bool {
	c.net.mu.Lock()
	defer c.net.mu.Unlock()
	return c.net.connected[id]
}
