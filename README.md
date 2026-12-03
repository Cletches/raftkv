# raftkv

A replicated key-value store built on the Raft consensus algorithm, written in Go.

**Status:** in development. The design is in [DESIGN.md](DESIGN.md).

v1 targets a fixed 5-node cluster with leader election, log replication, durable state, and linearizable `Put` / `Get` / `Delete`.

## License

MIT, see [LICENSE](LICENSE).
