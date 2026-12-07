#!/usr/bin/env bash
# Starts a 5-node raftkv cluster in Docker, writes a key, kills the leader,
# shows the cluster electing a new one and still serving reads and writes,
# then brings the old leader back.
set -euo pipefail
cd "$(dirname "$0")/.."

kv() { docker compose run --rm --no-deps kvctl "$@"; }

leader() {
  # Each node logs "[nX] became leader for term N"; the newest line wins.
  docker compose logs --no-log-prefix n1 n2 n3 n4 n5 2>/dev/null \
    | grep 'became leader' | sort | tail -1 \
    | sed -E 's/.*\[(n[0-9])\] became leader for term ([0-9]+).*/\1 \2/'
}

step() { printf '\n==> %s\n' "$*"; }

step "Building and starting 5 nodes"
docker compose up -d --build n1 n2 n3 n4 n5
sleep 2
read -r L TERM < <(leader)
echo "Leader is $L (term $TERM)"

step "Writing city=Accra"
kv put city Accra
kv get city

step "Killing the leader ($L)"
docker compose kill "$L"
sleep 1
read -r NEW NEWTERM < <(leader)
echo "New leader is $NEW (term $NEWTERM)"

step "Reading and writing with 4 of 5 nodes"
kv get city
kv put city Kumasi
kv get city

step "Bringing $L back; it catches up from the new leader"
docker compose start "$L"
sleep 1
docker compose logs --no-log-prefix "$L" | tail -3

step "Done. Stop with: docker compose down -v"
