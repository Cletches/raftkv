package server

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/Cletches/raftkv/internal/raft"
)

// --- fault injection ------------------------------------------------------

// netFault cuts peer traffic to and from isolated nodes. Client traffic is
// untouched, so clients can still reach an isolated node. That is the case
// where a deposed leader could serve a stale read.
type netFault struct {
	mu       sync.Mutex
	isolated map[string]bool
}

func (f *netFault) blocked(from, to string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.isolated[from] || f.isolated[to]
}

func (f *netFault) isolate(id string, on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.isolated[id] = on
}

type faultTransport struct {
	from  string
	inner raft.Transport
	f     *netFault
}

func (t *faultTransport) RequestVote(ctx context.Context, peer string, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	if t.f.blocked(t.from, peer) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return t.inner.RequestVote(ctx, peer, args)
}

func (t *faultTransport) AppendEntries(ctx context.Context, peer string, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	if t.f.blocked(t.from, peer) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return t.inner.AppendEntries(ctx, peer, args)
}

func (t *faultTransport) InstallSnapshot(ctx context.Context, peer string, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	if t.f.blocked(t.from, peer) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return t.inner.InstallSnapshot(ctx, peer, args)
}

func (t *faultTransport) TimeoutNow(ctx context.Context, peer string, args *raft.TimeoutNowArgs) (*raft.TimeoutNowReply, error) {
	if t.f.blocked(t.from, peer) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return t.inner.TimeoutNow(ctx, peer, args)
}

// --- the model ------------------------------------------------------------

type opKind int

const (
	opGet opKind = iota
	opPut
	opDelete
)

type kvInput struct {
	op    opKind
	key   string
	value string
}

type kvOutput struct {
	value   string
	found   bool
	unknown bool // the call failed; it may or may not have taken effect
}

type kvState struct {
	value string
	found bool
}

// kvModel is a single register per key. Porcupine checks each key on its own.
var kvModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, op := range history {
			k := op.Input.(kvInput).key
			byKey[k] = append(byKey[k], op)
		}
		var out [][]porcupine.Operation
		for _, ops := range byKey {
			out = append(out, ops)
		}
		return out
	},
	Init: func() any { return kvState{} },
	Step: func(state, input, output any) (bool, any) {
		st, in, out := state.(kvState), input.(kvInput), output.(kvOutput)
		switch in.op {
		case opGet:
			return out.found == st.found && (!st.found || out.value == st.value), st
		case opPut:
			return true, kvState{value: in.value, found: true}
		default:
			return true, kvState{}
		}
	},
	DescribeOperation: func(input, output any) string {
		in, out := input.(kvInput), output.(kvOutput)
		switch in.op {
		case opGet:
			if !out.found {
				return fmt.Sprintf("get(%s) -> missing", in.key)
			}
			return fmt.Sprintf("get(%s) -> %s", in.key, out.value)
		case opPut:
			return fmt.Sprintf("put(%s, %s)", in.key, in.value)
		default:
			return fmt.Sprintf("delete(%s)", in.key)
		}
	},
}

// --- the test ---------------------------------------------------------------

// Concurrent clients read and write a few keys while the leader is
// repeatedly cut off from its peers (but not from clients) or killed and
// restarted. Every call is recorded with its start and end time, and
// Porcupine checks that the whole history is linearizable: in particular,
// no read ever returns a value older than a write that finished before
// the read started.
func TestLinearizableUnderFaults(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	t.Run("full log", func(t *testing.T) {
		t.Parallel()
		runLinearizable(t, nil)
	})
	// Snapshots every 25 entries, so cut-off and killed nodes come back
	// through InstallSnapshot and restarts load from a snapshot.
	t.Run("snapshots", func(t *testing.T) {
		t.Parallel()
		c := runLinearizable(t, func(cfg *raft.Config) { cfg.SnapshotThreshold = 25; cfg.SnapshotChunkSize = 1024 })
		for _, id := range c.ids() {
			if snap := c.storedSnapshot(id); snap.Index == 0 {
				t.Errorf("node %s never took or installed a snapshot; this variant tested nothing", id)
			}
		}
	})
}

func runLinearizable(t *testing.T, tune func(*raft.Config)) *testCluster {
	fault := &netFault{isolated: map[string]bool{}}
	c := startClusterTuned(t, 5, func(id string, inner raft.Transport) raft.Transport {
		return &faultTransport{from: id, inner: inner, f: fault}
	}, tune)
	c.leader()

	const (
		workers  = 5
		duration = 10 * time.Second
		// Workers 3 and 4 only read. A client that also writes leaves an
		// isolated leader as soon as one of its writes times out, so
		// without pure readers nobody would still be reading from the old
		// leader once writes start committing on the new one.
		readers = 3
	)
	keys := []string{"a", "b", "c"}
	start := time.Now()
	var mu sync.Mutex
	var history []porcupine.Operation

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cl := c.client()
			rng := rand.New(rand.NewSource(int64(w)))
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				in := kvInput{key: keys[rng.Intn(len(keys))]}
				r := rng.Intn(10)
				if w >= readers {
					r = 0 // read-only clients: see below
				}
				switch {
				case r < 5:
					in.op = opGet
				case r < 9:
					in.op, in.value = opPut, fmt.Sprintf("w%d-%d", w, i)
				default:
					in.op = opDelete
				}

				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				call := time.Since(start).Nanoseconds()
				var out kvOutput
				var err error
				switch in.op {
				case opGet:
					var v []byte
					v, out.found, err = cl.Get(ctx, in.key)
					out.value = string(v)
				case opPut:
					err = cl.Put(ctx, in.key, []byte(in.value))
				default:
					err = cl.Delete(ctx, in.key)
				}
				ret := time.Since(start).Nanoseconds()
				cancel()

				if err != nil {
					if in.op == opGet {
						continue // a failed read has no effect; leave it out
					}
					// A failed write may still commit later, so it can
					// take effect at any point after it was called.
					out.unknown = true
					ret = math.MaxInt64
				}
				mu.Lock()
				history = append(history, porcupine.Operation{ClientId: w, Input: in, Call: call, Output: out, Return: ret})
				mu.Unlock()
			}
		}()
	}

	// Faults: alternate between cutting the leader off from its peers and
	// killing it outright, each time letting the rest of the cluster
	// elect a new leader before healing.
	rng := rand.New(rand.NewSource(99))
	for round := 0; time.Since(start) < duration; round++ {
		leader := c.leader()
		if round%2 == 0 {
			// Long enough for the others to elect a new leader and for
			// clients stuck on the old one to time out and move, so the
			// old leader is still taking reads while writes commit
			// elsewhere. A leader that answered reads from its own map
			// would serve stale values here.
			fault.isolate(leader, true)
			time.Sleep(time.Duration(1500+rng.Intn(1000)) * time.Millisecond)
			fault.isolate(leader, false)
		} else {
			c.stop(leader)
			time.Sleep(time.Duration(300+rng.Intn(300)) * time.Millisecond)
			c.restart(leader)
		}
		time.Sleep(300 * time.Millisecond)
	}
	close(stop)
	wg.Wait()

	reads, unknown := 0, 0
	for _, op := range history {
		if op.Input.(kvInput).op == opGet {
			reads++
		}
		if op.Output.(kvOutput).unknown {
			unknown++
		}
	}
	t.Logf("%d operations (%d reads, %d writes with unknown outcome)", len(history), reads, unknown)
	if reads < 50 {
		t.Fatalf("only %d reads completed; the check needs more history to mean anything", reads)
	}

	res, info := porcupine.CheckOperationsVerbose(kvModel, history, 30*time.Second)
	switch res {
	case porcupine.Ok:
	case porcupine.Unknown:
		t.Fatal("linearizability check timed out")
	default:
		// Kept after the test so the failing history can be inspected.
		path := "(not written)"
		if f, err := os.CreateTemp("", "raftkv-history-*.html"); err == nil {
			_ = porcupine.Visualize(kvModel, info, f)
			f.Close()
			path = f.Name()
		}
		t.Fatalf("history is not linearizable (visualization: %s)", path)
	}
	return c
}
