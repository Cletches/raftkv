# raftkv design

Status: complete. The v1 design was approved on 2026-12-03 and shipped as v1.0.0 on 2026-12-09. Everything added since has its own section below: ReadIndex reads, PreVote, check-quorum, snapshots sent in pieces, membership changes, leadership transfer, client sessions, and the cluster version. History lists the releases, and [CHANGELOG.md](CHANGELOG.md) has the details and upgrade notes of each.

## Goals and non-goals

raftkv is a Raft cluster in Go that elects a leader, replicates a log to every follower, and applies committed entries to an in-memory key-value store. A write succeeds only after a majority has stored it on disk.

**In scope for v1**

- Leader election with randomized timeouts
- Log replication to all followers, with the commit rule from the Raft paper
- Durable state (term, vote, log) that survives a crash and restart
- A KV state machine with `Put`, `Get`, `Delete`
- Linearizable writes and reads, with retries that don't apply twice
- Tests that partition, delay, and crash nodes, plus a linearizability check
- A `docker compose` demo that starts 5 nodes, plus a script that kills the leader

v1 started with a fixed set of 5 nodes and wrote every read to the log. Membership changes (v1.4) and ReadIndex reads (v1.1) came later.

**Out of scope**

- Lease-based reads: they save the read's heartbeat round but depend on bounded clock drift. ReadIndex reads don't (see Reads).
- Multi-Raft and sharding: one Raft group holds the whole store.
- Authentication and TLS: run the cluster on a trusted network.
- A store larger than memory (see Snapshots and log compaction, Costs and limits).

## Architecture

Each node is one Go binary with five parts. Only `internal/raft` knows the protocol, so the KV layer and the transport can be tested on their own.

```
            kvctl client  (Put / Get / Delete)
                 |
                 v  requests
 +-------------- raftkv node (cmd/raftkv) ------------------+
 |  API server              --->  KV state machine          |
 |  leader redirect,               internal/kv, in-memory   |
 |  sessions, ReadIndex,           map and session table;   |
 |  waits until applied            applies what commits     |
 |        | propose                    ^ apply              |
 |        v                            |                    |
 |  Raft core (internal/raft) ---------+---> Storage        |
 |  election, replication,                  state file:     |
 |  commit rule, apply loop,                term, vote;     |
 |  snapshots, membership                   log file and    |
 |        ^                                 snapshot file,  |
 |        v                                 CRC, fsync      |
 |  Transport (gRPC)                                        |
 |  RequestVote, AppendEntries, InstallSnapshot(Chunk),     |
 |  TimeoutNow; timeouts scaled to message size             |
 +--------|-------------------------------------------------+
          v
     the other members (5 to start, over gRPC)
```

A client request enters the API server, which proposes it to the Raft core. The core persists to storage, replicates through the transport to the peers, and applies committed entries to the KV map. Nodes talk over gRPC, with the RPCs defined in one proto file. The cluster starts as the 5 nodes in a config file; servers can be added and removed later (see Membership changes).

## Leader election

Every node is a follower, a candidate, or a leader. Within one term at most one leader can win, because each node casts at most one vote per term and stores that vote on disk before it replies.

**Timing** (from section 9.3 of the Raft paper: broadcast time ≪ election timeout ≪ mean time between failures)

| Setting | Value | Why |
| --- | --- | --- |
| Election timeout | random in 150–300 ms, re-drawn on every reset | The paper's recommended range; randomness keeps split votes rare |
| Heartbeat interval | 50 ms | Well under the 150 ms minimum timeout, so a healthy leader is never mistaken for a dead one (our choice; the paper gives no exact number) |
| RPC timeout | 100 ms | Shorter than the minimum election timeout, so one hung peer can't block a round (our choice) |
| Transfer timeout | 100 ms + payload at 1 MiB/s | For AppendEntries with entries and InstallSnapshot, which can be large (see Flow control) |

**Rules**

1. A follower resets its election timer only when it gets a valid AppendEntries from the current leader or grants a vote. A rejected RPC does not reset it, and neither does granting a pre-vote.
2. When the timer fires, the node first runs a pre-vote (see PreVote). Only if a majority would vote for it does it increment `currentTerm`, vote for itself, persist both, and send RequestVote to every peer in parallel.
3. A node grants a vote only if the candidate's term ≥ its own, it hasn't voted for someone else this term, and the candidate's log is at least as up to date. Up to date means a higher last-entry term, or the same last-entry term and a last index ≥ its own.
4. A candidate becomes leader when it holds votes from a majority, counting itself. It immediately sends heartbeats.
5. Any RPC, request or reply, that carries a higher term makes the node adopt that term, clear `votedFor`, and step down to follower.
6. A candidate that sees an AppendEntries from a leader with term ≥ its own steps down to follower.
7. A leader that has not heard from a majority, counting itself, within the maximum election timeout steps down (see Check-quorum).

### PreVote

Rule 5 lets any node with a higher term unseat a working leader. Without a guard, that happens for nothing whenever one node loses touch: a node cut off on its own keeps timing out and raising its term, and when it rejoins, its high term forces an election. The same happens to a follower that loses only its link to the leader while it can still reach everyone else. PreVote (Raft thesis, section 9.6) stops both:

1. When its timer fires, the node sends RequestVote with `pre_vote` set and the term it *would* stand in (`currentTerm + 1`). It changes nothing locally: no new term, no vote, no role change.
2. A receiver says yes only if that term is above its own, it is not the leader, it has not heard from a leader within the minimum election timeout (150 ms), and the candidate's log is at least as up to date as its own. It changes nothing either: a pre-vote promises nothing, so nothing is persisted and its timer keeps running.
3. With yeses from a majority, counting itself, the node starts a real election (rule 2). Otherwise it waits for its next timeout and asks again.
4. A refusal that carries a higher term means the node was behind. It adopts that term as a follower, with no vote cast, so it can take part in the next election.

A cut-off node never gets a majority, so its term stays put and it rejoins quietly. A node that can still reach the others hears no from all of them while they hear from the leader.

**Upgrading.** Nodes from v1.1 and earlier ignore the `pre_vote` field and treat the request as a real vote: they raise their term and vote. That is still safe, since each node still votes at most once per term, but it brings back the disruption PreVote prevents until every node is upgraded. A grant that comes back with the candidate's next term is counted as a yes, so the election that follows uses that term rather than one beyond it. `Config.DisablePreVote` turns the feature off.

### Check-quorum

Without it, a leader cut off with a minority believes it leads until it hears a higher term, which may not happen until the partition heals. Its writes never commit and ReadIndex never confirms its reads, so this is safe. But clients that reach it wait for their timeouts instead of being redirected. With check-quorum (thesis, section 6.2):

- The leader records when each peer last answered an AppendEntries in its term. Any answer counts, including a log mismatch, because it shows the peer still accepts this leader. On winning, every peer starts with a fresh window.
- On each tick, if fewer than a majority, counting itself, have answered within the maximum election timeout (300 ms), it steps down to follower. It keeps its term (it has seen no newer one) and clears its leader hint.
- Once it steps down, waiting reads fail with "not leader" and new requests are redirected at once, so clients move on within about 300 ms rather than after the 1 s apply timeout. A write already waiting still waits out its timeout: its entry may yet be committed by a later leader, and the client's retry is deduplicated either way.

Check-quorum makes the minority side give up; PreVote stops it from coming back with a higher term. Together they keep a cut-off leader from disturbing the majority on either side of a partition. Neither is needed for safety. ReadIndex does not rely on check-quorum's timing; its tests turn check-quorum off to show that it stands on its own. `Config.DisableCheckQuorum` turns it off.

## Log replication and commit

The leader is the only node that accepts writes. An entry is committed once a majority has it on disk and it is from the leader's current term. Only then is it applied, and only then does the client get a success.

**AppendEntries** carries `term`, `leaderId`, `prevLogIndex`, `prevLogTerm`, `entries[]`, `leaderCommit`. An empty `entries[]` is a heartbeat.

**Follower rules**

1. Reject if `term` < `currentTerm`.
2. Reject if the log has no entry at `prevLogIndex` with term `prevLogTerm`. This is the consistency check, and skipping it breaks Log Matching.
3. If an existing entry conflicts with a new one (same index, different term), delete it and everything after it. Never truncate entries that match, because a delayed, stale RPC would erase committed data.
4. Append any new entries, fsync, then reply success.
5. Set `commitIndex = min(leaderCommit, index of last new entry)`.

**Leader rules**

1. Keep `nextIndex` and `matchIndex` per follower. After election, `nextIndex` = last log index + 1 and `matchIndex` = 0.
2. On rejection, decrement `nextIndex` and retry at once. The paper's faster backup (the follower returns its conflicting term and the first index of that term) is not implemented. A follower with a long conflicting tail, such as a deposed leader holding many uncommitted entries, backs up one entry per round trip; the tests haven't shown that to matter. A server that joins empty starts at the leader's oldest entry instead, so it gets the snapshot or the whole log after one failed check.
3. On success, set `matchIndex` to `prevLogIndex + len(entries)` and `nextIndex` to `matchIndex + 1`.
4. Advance `commitIndex` to the highest N where a majority has `matchIndex ≥ N` **and** `log[N].term == currentTerm`. The term check is the Figure 8 rule: without it, a new leader can "commit" an old entry that a later leader overwrites.
5. Right after election, append one no-op entry in the new term, so earlier entries can commit without waiting for a client write.

### Flow control

Entries can be large: a single value may be megabytes, and a batch carries up to 256 entries. A fixed 100 ms timeout can't cover that on a slow link or a busy machine. Every attempt would time out, and the entry would never commit. Resending the batch on every 50 ms heartbeat makes it worse, because the copies compete for the same link. So the leader treats an AppendEntries that carries entries, a *transfer*, differently from a heartbeat:

1. **Timeout scaled to size.** A transfer may take the RPC timeout plus the time to send its payload at 1 MiB/s (`Config.MinTransferRate`). A small batch keeps a timeout close to 100 ms, so a lost one is retried quickly. A 6 MiB entry gets about 6 s.
2. **One in flight per follower.** While a transfer to a follower is in flight, heartbeats to it carry no entries. They still keep it from starting an election and still confirm leadership. When the transfer returns, the next one goes out at once if more entries are waiting.
3. **Only to followers that answer.** Transfers go only to a follower that answered something within the last 300 ms (the maximum election timeout). A follower that is down or cut off gets heartbeats only, so large payloads aren't sent into a partition again and again.
4. **Cancelled when a follower goes quiet.** If a follower stops answering for 300 ms while a transfer to it is in flight, the transfer is cancelled. Without this, a transfer sent just before a partition would hang for its whole size-scaled timeout and delay the follower's catch-up by that long after it returns.

Snapshots (see Snapshots) follow the same four rules.

**Apply loop.** One goroutine applies entries from `lastApplied + 1` up to `commitIndex` in order, then wakes the client request waiting on that index. If a different entry lands at that index (leadership changed), the waiting request fails with "not leader" and the client retries.

## Persistence and crash safety

`currentTerm`, `votedFor`, and the log hit disk with fsync before the node answers any RPC that depends on them. Without the fsync, a crash after replying loses a vote or an acknowledged entry, and two leaders or a lost commit become possible.

- **State file:** `currentTerm` and `votedFor`, written to a temp file, fsynced, renamed over the old file, then the directory is fsynced.
- **Log:** an append-only file of length-prefixed records, each with a CRC32. Truncation after a conflict rewrites the tail and fsyncs. The top bit of a record's term field marks a configuration entry (see Membership changes); logs from before that existed never set it.
- **Snapshot file:** the latest snapshot (see Snapshots), with the cluster configuration as of its index, replaced the same way as the state file and checked with a CRC32.
- **Restart:** load the state file and the snapshot, then the log, stopping at the first record with a bad CRC (a torn write). Restore the KV store from the snapshot and start as a follower with `commitIndex` at the snapshot's index (0 with none). The entries after it are re-applied as the leader re-commits them.
- **Configuration:** never stored on its own. It is the latest configuration entry in the log, else the snapshot's, else the founding members from the config file.
- **Not persisted:** `commitIndex`, `lastApplied`, `nextIndex`, and `matchIndex`. The KV map is persisted only inside snapshots; everything after the latest snapshot is rebuilt from the log.

## Snapshots and log compaction

Without compaction the log grows forever, a restart replays all of it, and a follower that was away catches up one AppendEntries batch at a time. Each node therefore takes snapshots on its own, and the leader sends one to a follower that needs entries it no longer has (Raft paper, section 7).

**Taking a snapshot.** After applying a batch, a node checks how many entries it has applied since its last snapshot. At 8192 (`-snapshot-threshold`; `Config.SnapshotThreshold`), it asks the state machine for an image. That happens on the apply goroutine between `Apply` calls, so the image is exactly the state after the last applied entry, with no locking in the state machine. The image holds the whole map and the session (dedupe) table: without the table, a client's retry that arrives after a snapshot would apply twice. The node then:

1. Saves the snapshot (index, term, image) to its file, atomically and fsynced. Until this is durable, the log is the only record of those entries.
2. Compacts the log: deletes every entry through the snapshot's index. If entries remain, they are copied to a new file that is fsynced and renamed over the old one.

The in-memory log keeps a sentinel at position 0 holding the snapshot's index and term, so the AppendEntries consistency check still works for an entry just after the snapshot, and the election check still sees the right last term when the log is empty.

**Crash at any point.** On restart the node loads the snapshot, then the log, and reconciles them:

- Entries at or below the snapshot's index are still there (the crash came between steps 1 and 2): they are dropped.
- The log holds the snapshot's last entry with a different term (a crash while installing a leader's snapshot, below): every entry goes, because the later ones came from a log the leader overruled.
- The log starts after the snapshot's index + 1, or after entry 1 with no snapshot: something was lost, and the node refuses to start.

**Sending a snapshot.** When a follower's `nextIndex` falls at or below the leader's snapshot index, the leader sends InstallSnapshot instead of AppendEntries. Since v1.8 a snapshot goes in pieces of 4 MiB (`Config.SnapshotChunkSize`), one RPC each, in order (thesis, section 5.1, Figure 5.3). Every piece carries the term, the leader's ID, the snapshot's index, term and membership, the piece's offset in the data, the data's total size, and whether more pieces follow. A snapshot that fits in one piece goes in the plain `InstallSnapshot` RPC; larger ones use `InstallSnapshotChunk`.

The leader reads each piece from its snapshot file as it goes, after checking the file's checksum, so it never holds a whole snapshot in memory to send it. It waits for each piece's reply before sending the next. A reply in its term counts as contact from the follower; a reply from a later term, or losing leadership, stops the send. If a piece fails, the send stops, and the next one starts over from the beginning, no sooner than a second later. Each try reads the whole snapshot from disk, so a follower that keeps failing doesn't cost one every heartbeat.

The follower:

1. Applies the usual term rules to every piece: refuse a stale term; step down for a newer one; treat it as contact from the leader. A long transfer is a stream of leader contact, so it never sets off an election.
2. Ignores a snapshot at or below its own `commitIndex`: it already has that state, and installing it would move the state machine backwards. This is checked on every piece, so a follower that the log brings that far mid-transfer drops the snapshot it was receiving.
3. Writes the pieces to a temporary file (`raft.snapshot.incoming`) as they arrive. A piece at offset 0 starts a new snapshot and discards any partial one. Any other piece must continue the snapshot being received exactly (same index and term, the next offset), or it is refused and the leader starts over. Nothing replaces the stored snapshot until the last piece arrives and the size matches. Then the file gets its checksum, is fsynced, and is renamed over the snapshot. A crash before then leaves the old snapshot in place.
4. Compacts its log. If it holds the snapshot's last entry with the same term, the entries after it match the leader's and are kept. Otherwise its whole log is discarded.
5. Sets `commitIndex` and `lastApplied` to the snapshot's index and hands the image to its apply goroutine, which restores the state machine before applying anything later.

A reply in the leader's term counts like an AppendEntries reply: it confirms reads, satisfies check-quorum, and moves `matchIndex` and `nextIndex` past the snapshot. A delayed AppendEntries that starts inside what a follower has already compacted is accepted: those entries are committed, so they match by definition and are skipped.

**Unreachable followers.** Sending a snapshot follows the flow-control rules for transfers (see Flow control): a timeout scaled to its size, at most one in flight per follower, sent only to a follower that answered within the last 300 ms, and cancelled if the follower goes quiet. Alongside it, and instead of it for a follower that isn't answering, the leader sends heartbeats from just after the snapshot. If the follower already holds the snapshot's last entry, the heartbeat succeeds and no snapshot is needed.

**Older followers.** Nodes from v1.7 and earlier take snapshots only whole, in one message. To them `InstallSnapshotChunk` is "unimplemented". The leader then sends that follower whole snapshots, read into memory, as before v1.8. Those are still limited to one gRPC message (256 MiB), so an older follower behind a larger snapshot can't catch up until it is upgraded. Sending pieces needs only the receiver to be new, so no cluster version is involved.

**AppendEntries batches** are capped at 4 MiB of commands (`Config.MaxAppendBytes`) as well as 256 entries, so a follower catching up through a run of large entries never gets a message near the transport's limit. One entry always goes, however large.

**Costs and limits.**

- The state machine lives in memory, and its image does too while it is taken (`TakeSnapshot` returns bytes) or restored (the follower reads the received file back to hand it over). Sending and receiving don't add another whole copy.
- One value, and so one log entry, must still fit in a gRPC message: under 256 MiB.
- Pieces go one at a time, each waiting for its reply, so a transfer over a slow, long link is bound by round trips. 4 MiB pieces keep that to one round trip per 4 MiB.
- Saving a snapshot and compacting happen while holding the node's lock, so a large snapshot briefly delays heartbeats and RPC handling. Doing it outside the lock would let an older local snapshot overwrite a newer one installed from the leader.
- **Upgrading.** Nodes from v1.2 and earlier don't implement InstallSnapshot. Logs from earlier versions load unchanged, but a v1.2 follower that falls behind a v1.3 leader's snapshot can't catch up until it is upgraded. Upgrade every node before the logs reach the snapshot threshold.

## Membership changes

Servers are added and removed one at a time while the cluster keeps serving (Raft thesis, chapter 4). With a single server added or removed, any majority of the old configuration and any majority of the new one share at least one server, so two leaders can't be elected in one term by different majorities. The cluster can therefore switch straight from one configuration to the next, without the joint-consensus phase that changing several servers at once would need.

**Configurations.** A configuration lists every member's ID, address, and whether it votes. A new cluster starts from the founding members in the cluster file (`Config.Peers`); that starting configuration is never written anywhere, because every founding node derives the same one from the same file. Every later configuration is a log entry of its own type, holding the whole member list, and a snapshot records the configuration as of its index.

**Rules.**

1. A node uses the latest configuration in its log, committed or not, from the moment the entry is appended. If the entry is overwritten by a new leader, the node goes back to the configuration before it.
2. Majorities count only the voting members of that configuration. That covers votes, commits, read confirmation, and check-quorum. A node that is not a voter in its own configuration never starts an election.
3. The leader replicates to every member, voter or not.
4. The leader starts a change only after the previous one has committed. A second change while one is pending fails with `ErrChangeInProgress`.
5. The leader starts a change only after an entry from its own term has committed. This fixes a bug in the single-server algorithm as first published (Ongaro, raft-dev mailing list, 2015). A new leader can hold an uncommitted configuration from an earlier term. If it built a change on top of that one, and a later leader overwrote the earlier entry, two configurations could exist that differ by two servers, with majorities that don't overlap. Once an entry of the leader's term has committed, every entry before it has committed too, so no earlier configuration can still be overwritten. The no-op every new leader appends makes this wait one round trip.

**Adding a server.**

1. Start it with `-join`. It has no configuration, so it never campaigns; it waits for a leader to contact it.
2. `AddServer` on the leader appends a configuration with the new server as a non-voter. The leader starts replicating to it from the oldest entry it still has, so an empty server is sent the snapshot after one failed consistency check, instead of the leader backing up one entry at a time from the end.
3. The leader waits for it to catch up, in rounds (thesis, section 4.2.1). Each round waits until the server holds every entry the leader had when the round began. A round that takes less than the minimum election timeout (150 ms) shows the server is close behind. After 10 slower rounds `AddServer` gives up with `ErrNotCaughtUp`, and the server stays a non-voter. Calling `AddServer` again resumes; `RemoveServer` takes it out.
4. A second configuration makes it a voter.

The non-voter step matters for availability. Adding an empty server straight away as a voter to a 3-node cluster makes 4 voters with a majority of 3. Until the new one catches up it can't help commit, so one more failure would stop all writes.

**Removing a server.** `RemoveServer` appends a configuration without it. The leader stops replicating to it at once, so it is never told. When its election timer fires, PreVote keeps it from disrupting anyone: the remaining members have heard from the leader within the election timeout and refuse to vote. With PreVote off it could force elections, so stop a removed server once `RemoveServer` returns.

A leader may remove itself. Until the change commits it keeps leading but doesn't count itself toward majorities (thesis, section 4.2.2). Once the change commits, it steps down and hands over to the voter whose log is furthest along, if that voter has the whole log (see Leadership transfer), so the cluster has a new leader in about one round trip. Otherwise the others elect one after an election timeout.

**Addresses.** A configuration carries each member's address, so a server added later learns where everyone is from the configuration that added it. The node passes each new configuration to its transport (`Config.MembershipChanged`). Clients learn too: a "not leader" answer carries the leader's address as well as its ID, so a client can follow a redirect to a node that isn't in its own list.

**Operating it.** The `Cluster` gRPC service (`AddServer`, `RemoveServer`, `ListMembers`) is served by the leader, with the same "not leader" redirects as the KV service. `kvctl add-server`, `remove-server` and `members` call it. Both changes are safe to retry: adding a server that is already a voter at that address, or removing one that is not a member, succeeds without changing anything.

**Upgrading.** Nodes from v1.3 and earlier don't know configuration entries. Upgrade every node before the first change; since v1.7 a v1.7 leader enforces this (see Cluster version). Once a node has written a configuration entry or a snapshot in the new format, it can't be downgraded: older versions refuse the log (the marked term looks like a term from the future) and the snapshot file (an unknown version).

## Leadership transfer

An operator may want to move leadership before taking a node down for maintenance, or onto a better-placed node. Waiting for the leader to fail costs an election timeout with no leader; a handover costs about one round trip (thesis, section 3.10).

`TransferLeadership(id)` on the leader:

1. **Pauses writes.** While the transfer runs, `Propose` and membership changes fail with `ErrTransferInProgress`, so the leader's log stops growing and the target can catch up with it. Reads still work. Clients retry writes and land on the new leader.
2. **Catches the target up.** The leader keeps replicating to it as usual. With no target named, it picks the voter whose log is furthest along.
3. **Sends TimeoutNow** once the target's `matchIndex` reaches the leader's last entry.
4. **The target starts an election at once**, skipping PreVote. A pre-vote would fail: the other followers have just heard from the leader, and PreVote refuses while a leader is in contact. The real vote has no such check, and the target wins it, because its log is as up to date as anyone's. The old leader steps down when it sees the higher term, in the vote request or in the reply to TimeoutNow.
5. **Gives up after `ElectionTimeoutMax`** (300 ms) if the target hasn't taken over: the leader accepts writes again and the call returns `ErrTransferFailed`. If the target was elected anyway, after the leader gave up, that is an ordinary leader change.

Only a voter takes over: a non-voter that receives TimeoutNow ignores it. A stale TimeoutNow from an earlier term is ignored too.

The same handover runs, without the pause, when a leader removes itself: once its removal commits, it sends TimeoutNow to the furthest-along voter, if that voter has the whole log.

`kvctl transfer-leader [ID]` calls it through the `Cluster` gRPC service. Naming a target makes it safe to retry: transferring to the current leader succeeds without doing anything.

Nodes from v1.4 and earlier don't implement TimeoutNow. A transfer to one fails with `ErrTransferFailed` and changes nothing.

## KV store and client API

Writes go through the Raft log. Reads use ReadIndex (see Reads below), which keeps them linearizable without writing to the log. In v1.0.0 reads went through the log too, at the cost of one log round trip, and two fsyncs, per read.

| Operation | Arguments | Returns |
| --- | --- | --- |
| `RegisterClient` | none | a session ID, or not-leader |
| `Put` | key, value, sessionId, seq | ok, not-leader with a leader hint, or session-expired |
| `Get` | key | value or not-found, or not-leader |
| `Delete` | key, sessionId, seq | ok, not-leader, or session-expired |

Clients older than v1.6 send a `clientId` instead of a `sessionId`; the server still accepts that (see Client sessions).

- **Leader discovery:** a client tries any node. A follower answers "not leader" with the leader's id and address when it knows them. The client retries there, or another node after a timeout.
- **Exactly-once writes:** the state machine keeps the last `seq` and result per session. A retried request with a `seq` it has already applied returns the stored result instead of applying twice. Reads don't need this: answering one twice changes nothing.
- **Waiting:** the leader appends the command, then waits for that index to be applied. If leadership is lost first, it returns "not leader" rather than a guess.
- **Never:** return success for a write that isn't committed, or serve a `Get` from a node's local map before ReadIndex has confirmed it.

### Reads

A leader's local map can be stale: a leader cut off from the others can still believe it leads, at least until check-quorum makes it step down, while the majority elects a new leader and commits newer writes. Serving reads straight from the map would return old data. ReadIndex (Raft thesis, section 6.4) rules that out without logging the read:

1. **Only the leader answers.** A follower returns "not leader" with a hint.
2. **Wait for a commit in the current term.** A new leader's `commitIndex` may not cover everything earlier leaders committed until an entry of its own term commits. The no-op it appends on election does that within one round trip.
3. **Record the read index:** the leader's `commitIndex` now.
4. **Confirm leadership.** Every AppendEntries carries a read sequence number; a read registered at number `s` is confirmed once a majority, counting the leader, has answered an AppendEntries numbered `s` or later in the current term. Any answer in the term counts, even a log mismatch, because the peer has accepted this leader. A new read sends a round right away, and reads that arrive together share it.
5. **Wait until applied** through the read index, then read the local map.

If the leader steps down first, waiting reads fail with "not leader". A leader cut off from a majority never confirms. Check-quorum steps it down within about 300 ms, and the read fails with "not leader". Even with check-quorum off, the read never succeeds: it times out (after 1 s, the apply timeout) and the client tries another node. ReadIndex's safety does not depend on any clock, only on the majority's answers.

Cost: one round of heartbeats and no disk writes. On loopback with 5 nodes a `Get` dropped from about 10 ms (two fsyncs, as for a `Put`) to about 0.2 ms.

Lease-based reads would skip even the heartbeat round by trusting clock bounds. They are out of scope: ReadIndex is safe with no assumptions about clocks.

### Client sessions

Until v1.6 the dedupe table was keyed by a random client ID and never shrank. `kvctl` makes a new client per command, so every command left an entry behind, in memory and in every snapshot, forever. v1.6 follows the Raft thesis, section 6.3: sessions are opened through the log and expire through the log.

- **Opening.** A client's first write is preceded by `RegisterClient`, which commits a register entry. The session ID is that entry's log index, so it is unique for the cluster's lifetime and an ID is never reused.
- **Time comes from the log.** The leader stamps each command it proposes with its clock (`time_ms`). Every replica applies the same stamps, so every replica agrees on when each session was last used. A session's last-used time only moves forward, even if a new leader's clock is behind the old one's.
- **Expiry comes from the log too.** At most every `min(TTL/10, 1 min)`, the leader attaches a cutoff (`expire_before_ms` = now − TTL) to the command it is proposing. Applying that command first drops every session last used before the cutoff. Replicas never consult their own clocks, so they expire exactly the same sessions at exactly the same log position. Expiry rides on writes: an idle cluster keeps its sessions until the next write, which is harmless.
- **An expired session is refused, not guessed at.** A write naming a session the state machine doesn't hold is not applied; the reply says `session_expired`. Since IDs are never reused, this can't be confused with a live session.
- **What the client does.** If no earlier attempt of this write could have reached the leader (every failure was a clean "not leader" or a refusal), it was certainly not applied: the client opens a new session and sends it again, and the caller never notices. If an attempt timed out or lost its connection, that attempt may have been applied before the session expired, so the client can't know. It returns `ErrSessionExpired` and lets the caller decide, rather than risk applying the write twice.

**Safety.** Expiry can never cause a write in a registered session to be applied twice. Applying it needs a live session holding the write's `seq`, and once a session is gone it never comes back. (Client-ID entries, below, have no such guard: a retry that arrives after its entry expired is applied again. The TTL is far longer than any retry loop, so in practice this means a client that was cut off for an hour.) The cost of a wrong clock is availability, not correctness. A leader whose clock runs far ahead may expire sessions early, so some clients get `ErrSessionExpired` for writes they were retrying. The TTL (default 1 hour, `-session-ttl`) is far longer than any client keeps retrying one operation, so this takes a clock that is wrong by most of an hour.

**Compatibility.** Commands with only a `clientId`, from old clients or replayed from old logs, still dedupe by client ID. Those entries carry a last-used time and expire like sessions (entries from before v1.6 have none, so the first cutoff drops them). A v1.6 client talking to an older server gets "unimplemented" from `RegisterClient` and falls back to its client ID. Every node must run v1.6 before any client uses sessions: an older follower would ignore the register entry's meaning and apply a session's writes without dedupe. Since v1.7 a v1.7 leader enforces this (see Cluster version); until then the client keeps using its client ID.

## Cluster version

Three releases in a row added something every node must understand before anyone uses it: configuration entries (v1.4), TimeoutNow (v1.5), and sessions (v1.6). Until v1.7 the only protection was a line in the docs saying to upgrade every node first. For two of these, ignoring that line breaks things: an old follower misreads configuration entries, or applies session writes without dedupe, and duplicates writes. Since v1.7 the cluster checks the versions itself.

- **Node version.** Each binary has one: the newest cluster version it supports (`kv.NodeVersion`). It goes up only when a release adds something every node must understand. v1.7 is 1. Binaries older than v1.7 have no `GetVersion` RPC and count as 0, so v1.4, v1.5 and v1.6 look alike, and every gated feature needs version 1.
- **Cluster version.** It is the version every member is known to support, and it is kept in the log: an `OP_SET_VERSION` command, applied by the state machine, stored in snapshots. It starts at 0 and never goes down, so every node agrees on it and a leader change doesn't lose it.
- **Raised when first needed.** When a feature needs a higher version than the cluster has, the leader asks every member for its node version (`Cluster.GetVersion`, 500 ms each, all at once). If every member answers with enough, it commits the lowest answer as the cluster version and goes on. If a member is too old or doesn't answer, the request is refused with that member named. The leader then keeps refusing without asking again for 2 s, unless the membership changes. That way a dead member doesn't cost every request a round of probes.
- **What is gated:**
  - **`RegisterClient`** needs version 1. If refused (FailedPrecondition), the client writes with its client ID, which every version dedupes, and asks for a session again after 30 s. Writes keep working throughout an upgrade.
  - **`AddServer`** needs version 1, and the new server must run at least the cluster version. A server older than that would apply entries it doesn't understand, so it is refused before anything is written to the log.
  - **`RemoveServer`** needs version 1 among the members that stay. The leaving member stops getting entries once its removal is appended, so its version doesn't matter: a dead or old member can always be removed. It doesn't raise the cluster version.
  - **Leadership transfer** is not gated. A transfer to a v1.4 node fails cleanly ("unimplemented"), and the other nodes vote as they always have.
- **Once raised, members being down doesn't matter.** A member that is down when the version is first needed holds the raise back, since its version can't be confirmed. After the raise, only joining servers are checked.

**Limits.** The checks run on a v1.7 leader. While an older node leads during a rolling upgrade, nothing is checked, just as before v1.7. Downgrading a node below the cluster version is not supported: nothing stops a v1.6 binary from restarting on a v1.7 node's data directory. `kvctl members` shows each member's version and the cluster version, so an operator can check before downgrading.

## Safety invariants and bugs to avoid

The code must keep the five properties from Figure 3 of the Raft paper. The tests check them directly, not just the KV results.

| Invariant | Meaning | What breaks it |
| --- | --- | --- |
| Election Safety | At most one leader per term | Vote not persisted before replying; voting twice in a term |
| Leader Append-Only | A leader never overwrites or deletes its own entries | Leader applying follower truncation logic to itself |
| Log Matching | Same index and term means identical logs up to that point | Skipping the `prevLogIndex`/`prevLogTerm` check |
| Leader Completeness | A committed entry is in every later leader's log | Granting votes without the up-to-date log check |
| State Machine Safety | No two nodes apply different commands at one index | Committing old-term entries by counting replicas (Figure 8) |

An earlier attempt at this project had these bugs. Each has a test:

- [x] Unacknowledged writes returned as success
- [x] Votes granted with no log check
- [x] No `prevLog` consistency check
- [x] No heartbeats
- [x] No fsync
- [x] Stale reads served from a follower or deposed leader
- [x] RPCs with no timeout

## Testing plan

Most Raft bugs only show up under partitions and crashes, so the core runs against a simulated network that tests control. Happy-path tests alone prove nothing.

1. **Unit tests** for each RPC handler: vote rules, the consistency check, truncation, the commit rule including Figure 8.
2. **In-process cluster** with a fake transport that can drop, delay, reorder, and partition messages. It runs 3 and 5 nodes in one test binary.
3. **Scenarios:** leader crash, follower crash, minority and majority partitions, a partitioned old leader rejoining, and restart from disk at random points.
4. **Invariant checks** after every step: at most one leader per term, and identical committed prefixes on all nodes.
5. **Linearizability:** record every client call with start and end times, then check the history with [Porcupine](https://github.com/anishathalye/porcupine).
6. **Always** run `go test -race`, and run the random scenarios many times with different seeds.

## History

The v1 plan gave each stage about a week: the design by Dec 7, then election, replication, the KV store and the demo, with the repo public on Dec 31. All of it was merged by Dec 9, and v1.0.0 was tagged that day. The releases since added what v1 left out:

| Release | Date (2026) | Added |
| --- | --- | --- |
| v1.0.0 | Dec 9 | Election, replication, durable state, the KV store with client-ID dedupe, the Docker demo |
| v1.1.0 | Dec 9 | ReadIndex reads, about 50× faster than reads through the log |
| v1.2.0 | Dec 9 | PreVote and check-quorum |
| v1.3.0 | Dec 9 | Snapshots, log compaction and InstallSnapshot; transfer timeouts scaled to size |
| v1.4.0 | Dec 9 | Membership changes, one server at a time; staticcheck and fuzzing in CI |
| v1.5.0 | Dec 10 | Leadership transfer |
| v1.6.0 | Dec 10 | Client sessions that expire through the log |
| v1.7.0 | Dec 10 | The cluster version check |
| v1.8.0 | Dec 10 | Snapshots sent in pieces; AppendEntries batches capped by size |
| v1.9.0 | Dec 11 | Hardening: dependency updates, review fixes, chaos tests over hundreds of seeds |
| v1.9.1 | Dec 11 | Requires Go 1.26.12, so `go install` never builds with an unpatched standard library |

Each release ended with its tests green under `-race` and its rules checked by breaking them on purpose. [CHANGELOG.md](CHANGELOG.md) has the details.

## Decisions

Decided 2026-12-03:

| Question | Decision |
| --- | --- |
| Transport | gRPC, with the RPCs in one proto file |
| Log storage | Hand-written append-only file with CRC32 records |
| Cluster size | Starts at 5 nodes, which tolerates 2 failures; changeable since membership changes |
| Reads | Through the log in v1.0.0; ReadIndex since (see Reads) |
| Disruptive elections | PreVote and check-quorum, both on by default (added after v1.1.0) |
| Log growth | Snapshots every 8192 applied entries (added after v1.2.0), sent in 4 MiB pieces (since v1.8; whole in one RPC before) |
| Membership | One server at a time; new servers join as non-voters and become voters once caught up (added after v1.3.0) |
| Leadership transfer | TimeoutNow to a caught-up voter, which skips PreVote; writes pause for at most an election timeout (added after v1.4.0) |
| Client sessions | Registered through the log and expired by a leader-stamped cutoff after 1 hour idle, so every replica expires the same sessions (added after v1.5.0) |
| Cluster version | Kept in the log; the leader raises it when a feature first needs it and every member reports support; never lowered (added after v1.6.0) |
| Demo | `docker compose` with 5 nodes and a kill-the-leader script |
| Old code | Start fully clean, reuse nothing |
| Module path | `github.com/Cletches/raftkv` |
| License | MIT |
