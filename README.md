# raftkv

[![ci](https://github.com/Cletches/raftkv/actions/workflows/ci.yml/badge.svg)](https://github.com/Cletches/raftkv/actions/workflows/ci.yml)

A replicated key-value store built on the [Raft](https://raft.github.io/raft.pdf) consensus algorithm, written in Go from scratch.

A 5-node cluster keeps serving `Put`, `Get` and `Delete` while up to 2 nodes are down or cut off. Every operation is linearizable: once a write is acknowledged, every later read sees it, whichever node it goes to and whatever failed in between.

**Status:** complete. Everything planned has shipped, and the remaining limits are deliberate (see [Limitations](#limitations)). [CHANGELOG.md](CHANGELOG.md) lists every release with its upgrade notes, and [DESIGN.md](DESIGN.md) explains the design and its trade-offs.

## What it guarantees

- **No lost writes.** A write is acknowledged only after a majority of nodes have it on disk (fsynced), so it survives any 2 nodes crashing.
- **No stale reads, without logging them.** Before answering a read, the leader confirms with a majority that it still leads (ReadIndex). A deposed or cut-off leader can't, so it never answers from old data. Reads write nothing to disk.
- **Exactly-once retries.** The client opens a session through the log and tags each write with a sequence number. A request retried after a timeout is applied once, not twice.
- **Bounded session table.** Sessions idle for an hour (`-session-ttl`) expire, on every node at the same log position, so the dedupe table doesn't grow with every client that ever connected. A client whose session expired opens a new one on its own; if a timed-out attempt may already have been applied, it reports `ErrSessionExpired` instead of guessing.
- **Crash recovery.** Term, vote and log are written to disk before a node answers any RPC that depends on them. A restarted node rebuilds its state from its latest snapshot plus the log after it. Log and snapshot files carry a CRC32, and a torn write at the end of the log is detected and dropped.
- **Bounded log.** Every 8192 applied entries, each node snapshots its state and deletes the log entries the snapshot covers. A node that falls too far behind is sent the leader's snapshot instead of the entries, in 4 MiB pieces streamed from and to disk, so the store's size isn't limited by message size.
- **Automatic failover.** When the leader dies, the others elect a new one, usually within a few hundred milliseconds. The client finds the new leader on its own.
- **Online membership changes.** Servers can be added and removed one at a time while the cluster keeps serving. A new server joins as a non-voter and becomes a voter only once it has caught up, so it never weakens the majority.
- **Planned leader changes.** Leadership can be handed to a chosen node in about one round trip, instead of waiting out an election timeout. A leader that removes itself hands over the same way.
- **Mixed versions are checked.** During a rolling upgrade, features that every node must understand (sessions, membership changes) stay off until every member runs a version that supports them. The leader checks, and records the result in the log. Writes keep working throughout.
- **No needless elections.** A node that was cut off can't force an election when it rejoins, and a follower that loses its link to the leader can't depose it (PreVote). A leader cut off with a minority steps down within about 300 ms, so clients are redirected instead of waiting (check-quorum).

## Demo

With Docker running:

```sh
./scripts/demo.sh
```

The script starts 5 nodes, writes a key, kills the leader, and keeps reading and writing with the 4 that are left. It then writes 25 more keys, so the others snapshot past where the old leader stopped, and brings it back: it catches up by installing the new leader's snapshot, without forcing an election. (The demo cluster snapshots every 10 entries instead of the default 8192.) A run of the script:

![Output of scripts/demo.sh: n5 is elected leader and city=Accra is written. n5 is killed and n4 becomes leader in term 2. Reads and writes keep working with 4 nodes, and 25 more keys are written while n5 is down. n5 comes back, installs a snapshot at index 20 from n4, and rejoins without forcing an election; reads return Kumasi and value25.](docs/images/demo-docker.png)

The cluster keeps running afterwards, so you can try it yourself:

```sh
docker compose run --rm kvctl get city    # Kumasi
docker compose kill n1 n2                 # 3 of 5 left: still a majority
docker compose run --rm kvctl put food jollof
docker compose kill n3                    # 2 of 5: no majority, writes time out
docker compose start n1 n2 n3

docker compose --profile join up -d n6    # a sixth node, waiting to be added
docker compose run --rm kvctl add-server n6 n6:7000
docker compose run --rm kvctl members     # n1-n6, all voters

docker compose --profile join down -v     # stop and delete the data
```

## Run it without Docker

Inside the repo, the `go` command builds with Go 1.27.5, the toolchain `go.mod` names, and downloads it if yours is older. That works with Go 1.21 or later, or with Go 1.26.12 or later if `GOTOOLCHAIN=local` is set. From a clone of this repo:

```sh
go build -o bin/ ./cmd/...
cp cluster.example.json cluster.json     # 5 nodes on 127.0.0.1:7001-7005

mkdir -p logs
for i in 1 2 3 4 5; do ./bin/raftkv -id n$i -config cluster.json -v > logs/n$i.log 2>&1 & done

./bin/kvctl put city Accra               # OK
./bin/kvctl get city                     # Accra

grep -h 'became leader' logs/*.log | sort | tail -1    # e.g. [n2] became leader for term 1
pkill -f 'raftkv -id n2 '                # kill the leader
./bin/kvctl put city Kumasi              # still works with 4 of 5 nodes

pkill -f bin/raftkv                      # stop everything
```

Each node keeps its data in `data/<id>/`, so a restarted node picks up where it left off.

Or install the binaries without cloning:

```sh
go install github.com/Cletches/raftkv/cmd/...@latest
```

`go install` ignores the toolchain line in `go.mod` and builds with your own Go, whose standard library goes into the binaries. Since v1.9.1, `go.mod` requires Go 1.26.12 or later, which has the standard library's security fixes, so an older `go` downloads Go 1.26.12 and builds with that. Prefix the command with `GOTOOLCHAIN=go1.27.5` to build with Go 1.27.5 instead.

## Usage

**`raftkv`** runs one node:

```sh
raftkv -id n1 -config cluster.json [-data ./data/n1] [-snapshot-threshold 8192] [-session-ttl 1h] [-v]
raftkv -id n6 -join -addr HOST:PORT [-data ./data/n6] ...    # a node added later
```

| Flag | Meaning |
| --- | --- |
| `-id` | This node's ID, as listed in the cluster file. Required. |
| `-config` | Cluster file. Default `cluster.json`. |
| `-join` | Join an existing cluster instead of founding one: ignore `-config`, start with no members, and wait to be added with `kvctl add-server`. Keep it when restarting a node that joined this way. |
| `-addr` | Address to listen on. Required with `-join`. |
| `-data` | Directory for this node's state, log and snapshot. Default `data/<id>`. |
| `-snapshot-threshold` | Entries to apply between snapshots. Default 8192. |
| `-session-ttl` | Expire client sessions idle this long. Only the leader's setting counts. Default 1h; 0 means never. |
| `-v` | Log elections, leadership changes and snapshots. |

**`kvctl`** is the command-line client. It finds the leader and retries on its own:

```sh
kvctl [-config cluster.json] [-timeout 10s] put KEY VALUE
kvctl [-config cluster.json] [-timeout 10s] get KEY       # exits 1 if the key doesn't exist
kvctl [-config cluster.json] [-timeout 10s] delete KEY
kvctl [-config cluster.json] [-timeout 10s] members                       # ID, address, role, version; cluster version
kvctl [-config cluster.json] [-timeout 10s] add-server ID HOST:PORT
kvctl [-config cluster.json] [-timeout 10s] remove-server ID
kvctl [-config cluster.json] [-timeout 10s] transfer-leader [ID]          # no ID: the most up-to-date follower
```

**The cluster file** lists the founding members' IDs and addresses. Both binaries read the same file:

```json
{
  "nodes": {
    "n1": "127.0.0.1:7001",
    "n2": "127.0.0.1:7002",
    "n3": "127.0.0.1:7003",
    "n4": "127.0.0.1:7004",
    "n5": "127.0.0.1:7005"
  }
}
```

Each node serves both the Raft peer RPCs and the client API over gRPC on its one address.

Once a node has started, its membership lives in its log and snapshot; the cluster file only matters the first time. Leave the file as it is after adding or removing servers: `kvctl` needs only one reachable node in it, and follows redirects to the leader from there, even to a node added later.

**Adding and removing servers.** One at a time, while the cluster runs. With the 5 local nodes from above:

```sh
./bin/raftkv -id n6 -join -addr 127.0.0.1:7006 -v > logs/n6.log 2>&1 &
./bin/kvctl add-server n6 127.0.0.1:7006   # OK once n6 has caught up and votes
./bin/kvctl remove-server n1               # then stop n1
./bin/kvctl members
```

`add-server` adds the new node as a non-voter, waits until it has copied the log (or the leader's snapshot), then makes it a voter. Both commands are safe to repeat.

To move leadership off a node before stopping it, run `kvctl transfer-leader` first. Writes pause for the handover, at most 300 ms; if the target doesn't take over in that time, the old leader carries on. See [DESIGN.md](DESIGN.md#membership-changes) for the rules that keep this safe.

**Upgrading.** Restart nodes on the new binary one at a time. Until every member runs v1.7 or later, a v1.7 leader refuses to add servers and doesn't open sessions; clients keep writing with their client IDs. `kvctl members` shows where things stand:

```
n1	127.0.0.1:7001	voter	version 1
n2	127.0.0.1:7002	voter	version 1
n3	127.0.0.1:7003	voter	version 0     # still on v1.6
cluster version 0
```

Once every member reports version 1, the next session or membership change raises the cluster version to 1, and it stays there. See [DESIGN.md](DESIGN.md#cluster-version).

## How it works

```
 kvctl ──Put/Get/Delete──▶ any node ──not leader? hint──▶ leader
                                                            │
                     KV state machine ◀──apply── Raft core ─┼──AppendEntries──▶ 4 followers
                     (map + client dedupe)          │       │
                                                    ▼       │
                                       disk: state file + CRC-checked log
```

1. The client sends the operation to a node. A follower answers "not leader" with a hint, and the client retries at the leader.
2. For a `Put` or `Delete`, the leader appends the operation to its log on disk and replicates it to the followers.
3. Once a majority has the entry on disk, and it is from the leader's current term (the Figure 8 rule in the Raft paper), it is committed.
4. Every node applies committed entries in order to its in-memory map. The leader answers the client once the entry is applied.

A `Get` skips the log. The leader records its commit index, confirms with one round of heartbeats that a majority still accepts it as leader, waits until it has applied through that index, then reads its map. That takes about 0.2 ms on loopback, against about 10 ms for a write, which waits for two fsyncs.

[DESIGN.md](DESIGN.md) has the full rules, the timing choices (150–300 ms election timeout, 50 ms heartbeats, 100 ms RPC timeout), and the invariants the tests check.

## How it's tested

Most Raft bugs only appear under crashes and partitions, so the tests create plenty of both:

- **Simulated network.** `internal/raft` runs whole clusters in one process over a fake network that drops, delays and partitions messages. A watcher fails the test the moment two nodes lead the same term (Election Safety), or two nodes apply different entries at the same index (State Machine Safety).
- **Scenarios:** a leader crash during writes, followers catching up after a disconnect, minority and majority partitions, a three-way split with no majority, a follower that loses only its link to the leader, a rejoining node that must not raise its term, a cut-off leader stepping down on its own, a cut-off old leader whose uncommitted entries must be discarded, single-node and whole-cluster restarts from disk, no acknowledgement without a majority, entries on a link too slow to deliver them within the RPC timeout, and the Figure 8 commit case.
- **Membership changes.** Adding a server that catches up from the log or from a snapshot; a waiting server that never campaigns; removing followers, and the leader itself, with PreVote off so nothing else keeps it quiet; a non-voter that doesn't count toward the majority, and a new voter that does; a second change refused while one is pending; a new leader that must commit in its own term before changing anything; a follower that rolls back an overwritten configuration; and configurations that survive restarts, from the log and then from a snapshot. Breaking each of these rules on purpose fails a test. Over gRPC, a joined node is added, the leader is removed, and a client that knows only one follower follows redirects to the new leader.
- **Leadership transfer.** With a 1–2 s election timeout, a handover must finish in under 500 ms, which only an election that skips PreVote can do; the same holds when a leader removes itself. Also: a lagging target caught up first; the most up-to-date follower chosen when none is named; writes and membership changes refused during a transfer, and the transfer abandoned if the target never answers; non-voters and non-members refused. Breaking each rule on purpose fails a test.
- **Client sessions.** Duplicates within a session apply once, and refresh the session's last-used time; a write naming an unknown session is refused, not applied; sessions expire only by the cutoff in the log, and survive a snapshot with their last-used times. Against a scripted server, the client renews an expired session and resends, reports `ErrSessionExpired` when an earlier attempt timed out, and falls back to a client ID when the server predates sessions. Over gRPC, an idle client's session disappears from every node after the TTL and its next write succeeds in a new one; expiry turned off keeps sessions; a raw client-ID write still dedupes. Breaking each rule on purpose fails a test.
- **Cluster version.**
  - The first session raises the version on every node.
  - An old member keeps sessions off, and writes still succeed with client IDs; upgrading it turns sessions on.
  - An old member blocks adding servers but can itself be removed.
  - A server older than the cluster version can't join.
  - A member that is down blocks the first raise, but not later requests.

  Breaking each rule on purpose fails a test. Checked by hand against a real v1.6.0 node: it blocks `add-server`, and removing it lets the cluster reach version 1.
- **Snapshots.** Restarts from a snapshot plus the log after it; loading after a crash between the steps of taking or installing one; a follower brought back by InstallSnapshot; and a cut-off leader and follower whose uncommitted entries must give way to the majority's snapshot. In the simulated cluster a snapshot carries every entry a node applied, so a snapshot that disagrees with the committed log trips the State Machine Safety check. Snapshots in those tests, and in the chaos and linearizability runs, go in small pieces, so partitions and leader changes cut transfers off midway.
- **Snapshots in pieces.**
  - A follower stores nothing until the last piece, and refuses pieces out of order or of another snapshot.
  - A short snapshot is refused, and so is one already passed by the log mid-transfer.
  - A lost piece restarts the send after a second.
  - A reply from a later term stops the send at once.
  - Stopping a node discards a half-received snapshot.
  - A node that takes only whole snapshots gets one whole.
  - Follower catch-up batches are capped by bytes.
  - On disk: a snapshot written in pieces stays invisible until it is committed, survives an abort or a crash, and fails if its size is wrong; reading in pieces checks the checksum first.
  - Over gRPC: a 6 MiB snapshot reaches a follower in pieces, and a node older than v1.8 gets whole snapshots.

  Breaking each rule on purpose fails a test. Checked by hand: a follower caught up from a 286 MB snapshot, beyond the old 256 MiB limit, within 2 seconds on loopback.
- **Randomized chaos, many seeds.** `TestElectionSafetyUnderChaos` combines message loss, unplugged nodes and random partitions. It runs 8 seeds by default; run more with `RAFT_CHAOS_SEEDS=200 go test -race -run TestElectionSafetyUnderChaos ./internal/raft/`. Even seeds snapshot every 3 entries. `TestReplicationUnderChaos` does the same while writes are in flight and nodes restart, once with the full log and once with snapshots every 20 entries; it runs one seed by default and takes `RAFT_CHAOS_SEEDS` too. The hardening pass ran them over 300 and 100 seeds.
- **Linearizability.** `internal/server` runs 5 real nodes over gRPC with concurrent clients while the leader is repeatedly cut off or killed. The recorded history is checked with [Porcupine](https://github.com/anishathalye/porcupine): every result must fit some single order of all the operations. Read-only clients keep querying a cut-off leader, so answering reads without confirming leadership fails the check (verified by breaking it on purpose). It runs twice: with the full log, and with snapshots every 25 entries.
- **Storage.** Round trips and corruption detection for the state, log and snapshot files; compacting the log, and reopening it afterwards; recovery from a torn write at the end of the log.
- **Fuzzing.** The state, snapshot, log and membership decoders, reading a snapshot file in pieces (which must accept exactly what reading it whole accepts), the KV snapshot decoder, and the apply path get arbitrary bytes. They must reject bad input cleanly or accept it exactly: what decodes must re-encode to something that decodes the same, and a log must scan the same way after its torn tail is cut.

CI runs `gofmt`, `go vet`, `staticcheck`, `go test -race -count=3 ./...` and 10 seconds of fuzzing per target on every push and pull request. A full run takes 5 to 7 minutes; see the [latest runs](https://github.com/Cletches/raftkv/actions/workflows/ci.yml).

```sh
make test    # go vet + go test -race
make lint    # staticcheck (pinned version)
make fuzz    # each fuzz target for 30s; FUZZTIME=2m to change
```

## Limitations

These are deliberate (see [DESIGN.md](DESIGN.md)):

- **The state lives in memory.** The whole store, and a snapshot of it while one is taken or restored, must fit in each node's memory. One value must stay under 256 MiB, the gRPC message limit. A node older than v1.8 can only take snapshots under that limit too.
- **Membership changes go one server at a time.**
- **Upgrades are checked only by a v1.7 leader.** While an older node leads, nothing stops a membership change or a session with older members present, as before v1.7. Downgrading a node below the cluster version is not supported.
- **Only the leader serves reads.** Followers redirect. Each read costs the leader one heartbeat round; there are no lease-based reads, which would trade that round for clock assumptions.
- **No TLS or authentication**, and no sharding.

## Layout

| Path | What it is |
| --- | --- |
| `internal/raft` | Election, replication, commit rule, apply loop |
| `internal/storage` | On-disk term/vote file, CRC-checked log, and snapshot file |
| `internal/transport` | Raft RPCs over gRPC |
| `internal/kv` | State machine with session dedupe and expiry, KV gRPC server, client |
| `internal/server` | Wires one node together |
| `internal/config` | Cluster file shared by both binaries |
| `cmd/raftkv`, `cmd/kvctl` | Node binary and command-line client |
| `proto/` | gRPC definitions; generated code is in `gen/` (`make proto`) |

## License

MIT, see [LICENSE](LICENSE).
