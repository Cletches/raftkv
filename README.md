# raftkv

A replicated key-value store built on the Raft consensus algorithm, written in Go.

**Status:** in development. The design is in [DESIGN.md](DESIGN.md).

v1 runs a fixed 5-node cluster with leader election, log replication, durable state, and linearizable `Put` / `Get` / `Delete`. A write is acknowledged only after a majority has it on disk.

## Demo with Docker

```sh
./scripts/demo.sh        # 5 nodes, write, kill the leader, keep going
docker compose run --rm kvctl get city
docker compose down -v   # stop and delete the data volumes
```

The script prints the leader, kills it, shows the new leader the cluster elects, and keeps reading and writing with 4 of 5 nodes. Then it brings the old leader back as a follower.

## Try it without Docker

```sh
go build -o bin/ ./cmd/...
cp cluster.example.json cluster.json

# five nodes, one terminal each (or append & to background them)
for i in 1 2 3 4 5; do ./bin/raftkv -id n$i -config cluster.json -v & done

./bin/kvctl put city Accra
./bin/kvctl get city          # Accra
# kill the leader (its log says "became leader"); the cluster elects a new one
./bin/kvctl put city Kumasi   # still works with 4 of 5 nodes
./bin/kvctl get city          # Kumasi
```

Data lives in `data/<id>/`. Stop and restart a node and it rebuilds its state from its log.

## Layout

| Path | What it is |
| --- | --- |
| `internal/raft` | Election, replication, commit rule, apply loop |
| `internal/storage` | On-disk term/vote file and CRC-checked log |
| `internal/transport` | Raft RPCs over gRPC |
| `internal/kv` | State machine with per-client dedupe, KV gRPC server, client |
| `internal/server` | Wires one node together |
| `cmd/raftkv`, `cmd/kvctl` | Node binary and command-line client |

## Tests

```sh
go test -race ./...
```

The Raft tests run whole clusters over a simulated network that drops, delays, and partitions messages, and fail on any Election Safety or State Machine Safety violation.

`internal/server` runs 5 real nodes over gRPC while concurrent clients read and write, and the leader is repeatedly cut off from its peers or killed. The recorded history is checked with [Porcupine](https://github.com/anishathalye/porcupine): every read must return a value consistent with some single order of all the operations.

## License

MIT, see [LICENSE](LICENSE).
