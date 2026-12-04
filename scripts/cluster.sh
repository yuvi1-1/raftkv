#!/usr/bin/env bash
# Run an N-node cluster as local processes (no Docker): ./scripts/cluster.sh 3
# Stop with Ctrl-C. Data goes to ./data/<id>.
set -euo pipefail
N=${1:-3}
cd "$(dirname "$0")/.."
go build -o bin/ ./cmd/...
PEERS=$(for i in $(seq 1 "$N"); do printf "%s%d=127.0.0.1:%d" "$([ "$i" -gt 1 ] && echo ,)" "$i" $((7000 + i)); done)
echo "peers: $PEERS"
echo "try:   RAFTKV_PEERS=$PEERS ./bin/raftkv-cli status"
pids=()
for i in $(seq 1 "$N"); do
  ./bin/raftkv --id "$i" --listen "127.0.0.1:$((7000 + i))" --peers "$PEERS" --data "./data/$i" &
  pids+=($!)
done
trap 'kill "${pids[@]}" 2>/dev/null' EXIT INT TERM
wait
