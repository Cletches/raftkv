# Changelog

Every release of raftkv, newest first. The [release notes](https://github.com/Cletches/raftkv/releases) for each version have more detail and describe its tests. [DESIGN.md](DESIGN.md) explains how each feature works.

To upgrade, restart nodes on the new binary one at a time. Data directories from every earlier version load unchanged. The **Upgrading** notes say when the order matters or a downgrade stops working.

## v1.9.1: require a patched Go (2026-12-11)

### Changed

- **`go.mod` requires Go 1.26.12 or later** (`go 1.26.12`; it was `go 1.26.0`). `go install …@v1.9.0` with an older Go built the binaries with that Go's standard library: with Go 1.26.5, `govulncheck -mode=binary` found 17 known vulnerabilities in them, all fixed by Go 1.26.12. Now an older `go` command downloads Go 1.26.12 and builds with it, and the binaries have no vulnerabilities that raftkv's code reaches. One `encoding/json` vulnerability, GO-2026-7038, is fixed only in Go 1.27.5; raftkv doesn't call the affected code. Building inside the repo still uses Go 1.27.5.

No code changes. If you installed v1.9.0 with `go install` using Go older than 1.26.12, reinstall.

## v1.9.0: hardening (2026-12-11)

No new features, and nothing changes for clients or data directories.

### Changed

- **Go 1.26 or later** (`go 1.26.0`; it was 1.24). In a clone, any `go` command from Go 1.21 on builds with Go 1.27.5 (`toolchain go1.27.5`), downloading it if needed. `go install …@version` ignores the toolchain line and uses your own Go, and the binaries carry that Go's standard library: built with Go 1.26.5 they have 17 known vulnerabilities, all fixed by Go 1.26.12. Install with `GOTOOLCHAIN=go1.27.5`, or with Go 1.26.12 or later.
- Dependencies updated: gRPC v1.85.1, protobuf v1.36.12, and `golang.org/x/net`, `x/sys` and `x/text`. Before the update, `govulncheck` reported 15 vulnerabilities reachable from raftkv's code, in gRPC, `x/net` and the Go 1.26.5 standard library. It reports none now.
- The Docker image builds on `golang:1.27-alpine` and runs on `alpine:3.23`.
- `staticcheck` is pinned to v0.8.2, which reads Go 1.27 code.

### Fixed

- When an AppendEntries or snapshot send finished, it could clear the in-flight record of a newer send to the same peer, if that peer had been removed and added back in the meantime. A second copy of the transfer could then start. Each send now clears only its own record.
- Removing a server didn't clear the leader's snapshot settings for it. A server removed, upgraded and added back kept getting whole snapshots for the rest of that leader's term.
- If log compaction renamed the new log file into place but then failed to sync the directory, later appends went to the old file, which had already been deleted.
- Two PreVote tests could fail at random: they sometimes cut off a follower before it had heard from the new leader.

### Tests

- `TestReplicationUnderChaos` takes `RAFT_CHAOS_SEEDS`, like `TestElectionSafetyUnderChaos`.
- Soaked under `-race`: election chaos over 300 seeds, replication chaos over 100, `internal/raft` 10 times, `internal/server` 20 times, and `kv`, `storage` and `transport` 50 times each.

## v1.8.0: snapshots in pieces (2026-12-10)

### Added

- Snapshots over 4 MiB go in 4 MiB pieces through a new `InstallSnapshotChunk` RPC. They are streamed from the leader's snapshot file and to a temporary file on the follower, so the store's size is no longer capped by the 256 MiB gRPC message limit. The follower installs a snapshot only once every piece has arrived. A crash or shutdown midway leaves the old snapshot in place.
- After a failed snapshot send, the leader waits a second before trying again.
- AppendEntries batches are capped at 4 MiB of commands (`Config.MaxAppendBytes`) as well as 256 entries. One entry always goes, however large.

### Fixed

- `TestSessionsExpireClusterWide` assumed two writes would land within 300 ms, which a slow CI machine could miss (#18).

### Upgrading

- Mixed versions keep working. A node on v1.7 or earlier answers "unimplemented" to pieces, and the leader sends it whole snapshots as before. Those are still limited to 256 MiB.
- Library users:
  - `raft.Config` gains `SnapshotChunkSize` and `MaxAppendBytes`.
  - `InstallSnapshotArgs` gains `Offset`, `Size` and `More`.
  - New: the optional `raft.SnapshotStreamer` interface, with `SnapshotReader` and `SnapshotWriter`; `ErrSnapshotChunksUnsupported`; `ErrSnapshotOutOfOrder`.

## v1.7.0: cluster version check (2026-12-10)

### Added

- Each binary reports a node version through a new `Cluster.GetVersion` RPC: 1 for v1.7, and 0 for older binaries, which lack the RPC. The cluster version is kept in the log and in snapshots, and it never goes down. The first time a feature needs it, the leader asks every member for its version, and raises the cluster version only if all of them support the feature.
- Opening a session and `add-server` need cluster version 1, and a joining server must run at least the cluster version. `remove-server` checks only the members that stay. If a session is refused, the client writes with its client ID and asks again after 30 s.
- `kvctl members` shows each member's version and the cluster version.

### Fixed

- Client errors no longer start with "kv: kv:".

### Upgrading

- Until every member runs v1.7, a v1.7 leader won't add servers or open sessions. Reads and writes keep working.
- Only a v1.7 leader checks versions. While an older node leads, nothing is checked.
- Don't downgrade a node below the cluster version once it has been raised.
- Library users: new `kv.NodeVersion`, `Server.Version`, `Server.VersionOf`, `Server.ClusterVersion`, `ErrVersionTooOld`, `ErrVersionUnknown` and `Client.ClusterInfo`; `server.Config` gains `TuneKV`.

## v1.6.0: client session expiry (2026-12-10)

### Added

- Clients open a session through the log (`RegisterClient`) before their first write. The session ID is the index of the register entry.
- Sessions idle for longer than `-session-ttl` (default 1h; 0 = never) expire. The leader stamps commands with its own clock, so every node drops the same sessions at the same point in the log.
- A write to an expired session is refused. If no earlier try of that write could have been applied, the client opens a new session and resends. Otherwise it returns `ErrSessionExpired` rather than risk applying the write twice.

### Changed

- Writes that carry only a client ID, from older clients, now expire after the same TTL. Before this, every client ID stayed in the dedupe table forever, and `kvctl` used a new ID for each command.

### Upgrading

- Upgrade every node before any client: an older node applies session writes without dedupe. Since v1.7, a v1.7 leader enforces this.
- Older clients keep working. A v1.6 client talking to an older server falls back to a client ID.
- Library users: `StateMachine.Apply` takes the entry's index; new `ErrSessionExpired`, `Server.SessionTTL`, `DefaultSessionTTL` and `Server.Sessions`; `server.Config` gains `SessionTTL`.

## v1.5.0: leadership transfer (2026-12-10)

### Added

- `kvctl transfer-leader [id]` hands leadership to a named voter, or to the one furthest along, in about one round trip (thesis §3.10). Writes and membership changes pause during the transfer, which gives up after `ElectionTimeoutMax`. Reads keep working.
- A leader that removes itself hands over the same way. Before, the cluster went without a leader for an election timeout.

### Upgrading

- A v1.4 node doesn't understand `TimeoutNow`, so a transfer to one fails and changes nothing.
- Library users: `Transport` gains `TimeoutNow`; `Node` gains `TransferLeadership` and `HandleTimeoutNow`; new `ErrTransferInProgress`, `ErrTransferFailed` and `ErrNotVoter`.

## v1.4.0: membership changes (2026-12-09)

### Added

- `kvctl add-server` and `kvctl remove-server` change membership one server at a time (thesis chapter 4). A new server joins as a non-voter and becomes a voter once it has caught up. Start it with `raftkv -join -addr host:port`.
- `kvctl members` lists the members.
- "Not leader" replies carry the leader's address, so clients find a leader that isn't in their cluster file.
- The Docker setup can start a sixth node: `docker compose --profile join up -d n6`.
- CI runs `staticcheck` and 10 seconds of fuzzing per target. `make lint` and `make fuzz` run them locally.

### Fixed

- A log whose last record's length field runs past the end of the file is now treated as a torn write and cut off.

### Upgrading

- Upgrade every node before the first membership change.
- No downgrade: once a node writes a configuration entry, or a snapshot in the new version 2 format, v1.3 refuses its data directory.
- Library users: `LogEntry` gains `Type`; `Snapshot` gains `Membership`; `Config` gains `PeerAddrs` and `MembershipChanged`; `Node` gains `AddServer`, `RemoveServer` and `Membership`.

## v1.3.0: snapshots and log compaction (2026-12-09)

### Added

- Every 8192 applied entries (`-snapshot-threshold`), each node snapshots its state, including the dedupe table, and compacts its log. A restarted node loads the snapshot and replays only the log after it.
- An `InstallSnapshot` RPC brings a follower up to date when it needs entries the leader has compacted.

### Changed

- The gRPC message limit is raised from 4 MiB to 256 MiB. Before, a value over 4 MiB could be written but never replicated.
- An AppendEntries that carries entries gets a timeout scaled to its size: 100 ms plus the payload at 1 MiB/s. At most one transfer is in flight per follower, and only to followers that are answering.

### Upgrading

- Upgrade every node before the logs reach the snapshot threshold: a v1.2 follower can't install a snapshot.
- Library users: `Transport` gains `InstallSnapshot`; `LogStore` gains `Compact`; `Config` gains `Snapshots`, `TakeSnapshot`, `RestoreSnapshot`, `SnapshotThreshold` and `MinTransferRate`.

## v1.2.0: PreVote and check-quorum (2026-12-09)

### Added

- PreVote (thesis §9.6): a node checks that it could win before it raises its term. A node that was cut off rejoins without forcing an election, and a follower that loses only its link to the leader can't depose it.
- Check-quorum (thesis §6.2): a leader that hasn't heard from a majority within 300 ms steps down, so clients are redirected instead of timing out.
- Both are on by default. `Config.DisablePreVote` and `DisableCheckQuorum` turn them off.

### Upgrading

- Nodes on v1.1 and earlier treat a pre-vote as a real vote. That is safe, but needless elections can happen until every node is upgraded.

## v1.1.0: ReadIndex reads (2026-12-09)

### Changed

- `Get` uses ReadIndex (thesis §6.4) instead of writing to the log. The leader confirms with one round of heartbeats that it still leads, then reads its own map. Reads are still linearizable, and about 50× faster on loopback (around 0.19 ms instead of 10 ms).

### Upgrading

- No client or wire changes. v1.0 logs contain `Get` entries, which nodes still replay.

## v1.0.0 (2026-12-09)

First release.

- Leader election, log replication with the Figure 8 commit rule, and durable term, vote and log: an append-only file of CRC32-checked records, fsynced.
- A KV state machine with `Put`, `Get` and `Delete`. Every operation goes through the log, and retries are deduplicated by client ID and sequence number.
- The `raftkv` node and the `kvctl` client, sharing one gRPC port per node.
- A Docker demo (`./scripts/demo.sh`) that kills the leader and keeps going.
- Tested over a simulated network with Election Safety and State Machine Safety checks, with randomized chaos over many seeds, and with a Porcupine linearizability check over real gRPC nodes.
