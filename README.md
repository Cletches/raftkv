# raftkv

A replicated key-value store built on the Raft consensus algorithm, written in Go.

**Status:** in development. The design is in [DESIGN.md](DESIGN.md).

v1 runs a fixed 5-node cluster with leader election, log replication, durable state, and linearizable `Put` / `Get` / `Delete`. A write is acknowledged only after a majority has it on disk.

## Try it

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

## License

MIT, see [LICENSE](LICENSE).
