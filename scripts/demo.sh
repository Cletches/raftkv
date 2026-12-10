#!/usr/bin/env bash
# Starts a 5-node raftkv cluster in Docker, writes a key, kills the leader,
# shows the cluster electing a new one and still serving reads and writes,
# then brings the old leader back. It has missed enough writes that it
# catches up from the new leader's snapshot.
set -euo pipefail
cd "$(dirname "$0")/.."

# Quiet progress output hides compose's "Container ... Created" lines, so
# only kvctl's own output shows.
kv() { docker compose --progress quiet run --rm --no-deps kvctl "$@"; }

# kv_many N writes keys key1..keyN from one container, which is much faster
# than starting a container per write.
kv_many() {
  docker compose --progress quiet run --rm --no-deps --entrypoint sh kvctl -c \
    'for i in $(seq 1 '"$1"'); do kvctl -config /etc/raftkv/cluster.json put "key$i" "value$i" >/dev/null; done'
}

# leader prints "<node> <term>" for the leader of the highest term any node
# has logged, or nothing if no node has become leader yet. Choosing by term
# rather than by log line order means a killed leader's old lines can never
# win, and lines logged in the same second can't sort the wrong way.
leader() {
  docker compose logs --no-log-prefix n1 n2 n3 n4 n5 2>/dev/null \
    | sed -nE 's/.*\[(n[0-9])\] became leader for term ([0-9]+).*/\1 \2/p' \
    | sort -k2,2n | tail -1
}

# wait_for_leader [ABOVE_TERM] waits up to 15 s for a leader in a term
# higher than ABOVE_TERM (default 0) and prints "<node> <term>". Polling
# instead of a fixed sleep keeps a slow election from reporting the old
# leader, or none at all.
wait_for_leader() {
  local above=${1:-0} node term
  for _ in $(seq 1 30); do
    node="" term=0
    read -r node term < <(leader) || true
    if [[ -n $node && $term -gt $above ]]; then
      echo "$node $term"
      return
    fi
    sleep 0.5
  done
  echo "no leader elected above term $above within 15s" >&2
  return 1
}

step() { printf '\n==> %s\n' "$*"; }

step "Building and starting 5 nodes"
docker compose up -d --build n1 n2 n3 n4 n5
read -r L TERM < <(wait_for_leader)
echo "Leader is $L (term $TERM)"

step "Writing city=Accra"
kv put city Accra
kv get city

step "Killing the leader ($L)"
docker compose --progress quiet kill "$L"
read -r NEW NEWTERM < <(wait_for_leader "$TERM")
echo "New leader is $NEW (term $NEWTERM)"

step "Reading and writing with 4 of 5 nodes"
kv get city
kv put city Kumasi
kv get city

step "Writing 25 more keys while $L is down"
kv_many 25
echo "The others snapshot every 10 entries, so their logs no longer go back to where $L stopped."

step "Bringing $L back; it catches up from a snapshot"
# Count the old log lines first, so only what the restarted node logs is
# shown. Its log from before the kill still says it became leader, which
# would wrongly suggest it leads again.
before=$(docker compose logs --no-log-prefix "$L" | wc -l)
docker compose --progress quiet start "$L"
sleep 2
echo "New log lines from $L:"
docker compose logs --no-log-prefix "$L" | tail -n +"$((before + 1))" | sed 's/^/  /'

read -r NOW NOWTERM < <(leader)
if [[ $NOW == "$NEW" && $NOWTERM == "$NEWTERM" ]]; then
  echo "Leader is still $NEW (term $NEWTERM): $L rejoined without forcing an election."
else
  echo "Leader is now $NOW (term $NOWTERM)."
fi
kv get city
kv get key25

step "Done. Stop with: docker compose down -v"
