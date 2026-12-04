#!/usr/bin/env bash
# Sharded deployment as local processes: a 3-node controller cluster
# (127.0.0.1:7001-7003) and G groups of 3 nodes (group g on 71g1-71g3).
#   ./scripts/sharded.sh 3          # then, in another terminal:
#   source <(./scripts/sharded.sh env 3)
#   ./bin/raftkv-cli shard join 1 && ./bin/raftkv-cli put k v
set -euo pipefail
cd "$(dirname "$0")/.."
if [ "${1:-}" = "env" ]; then G=${2:-3}; else G=${1:-3}; fi
CTRL=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
DIR=""
for g in $(seq 1 "$G"); do
  [ -n "$DIR" ] && DIR="$DIR;"
  DIR="$DIR$g:1=127.0.0.1:71${g}1,2=127.0.0.1:71${g}2,3=127.0.0.1:71${g}3"
done
if [ "${1:-}" = "env" ]; then
  echo "export RAFTKV_CONTROLLER='$CTRL'"
  echo "export RAFTKV_GROUPS='$DIR'"
  exit 0
fi
go build -o bin/ ./cmd/...
DATA=${DATA:-./data/sharded}
pids=()
for i in 1 2 3; do
  ./bin/raftkv --id "$i" --listen "127.0.0.1:700$i" --peers "$CTRL" --data "$DATA/ctrl/$i" &
  pids+=($!)
done
for g in $(seq 1 "$G"); do
  PEERS="1=127.0.0.1:71${g}1,2=127.0.0.1:71${g}2,3=127.0.0.1:71${g}3"
  for i in 1 2 3; do
    ./bin/raftkv --id "$i" --listen "127.0.0.1:71${g}${i}" --peers "$PEERS" --data "$DATA/g$g/$i" \
      --group "$g" --controller "$CTRL" --groups "$DIR" &
    pids+=($!)
  done
done
echo "controller: $CTRL"
echo "groups:     $DIR"
echo "env:        source <(./scripts/sharded.sh env $G)"
trap 'kill "${pids[@]}" 2>/dev/null' EXIT INT TERM
wait
