#!/usr/bin/env bash
# Chaos against the Docker Compose cluster: kill -9 (docker kill), pause
# (docker pause = SIGSTOP via cgroup freezer) and disconnect (docker network
# disconnect), while bin/chaos runs the workload and checks the recorded
# history with Porcupine.
#
#   make docker-up && make build && ./scripts/chaos-docker.sh 60
set -euo pipefail
DURATION=${1:-60}
NET=raftkv_raftnet
PEERS=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003,4=127.0.0.1:7004,5=127.0.0.1:7005
cd "$(dirname "$0")/.."

./bin/chaos -addrs "$PEERS" -duration "${DURATION}s" -clients 8 &
CHAOS=$!

heal() {
  for i in 1 2 3 4 5; do
    docker unpause "raft$i" >/dev/null 2>&1 || true
    docker network connect "$NET" "raft$i" >/dev/null 2>&1 || true
    docker start "raft$i" >/dev/null 2>&1 || true
  done
}
trap heal EXIT

end=$((SECONDS + DURATION - 5))
while [ $SECONDS -lt $end ]; do
  n=$((RANDOM % 5 + 1)); hold=$((RANDOM % 3 + 1))
  case $((RANDOM % 3)) in
    0) echo "chaos-docker: kill -9 raft$n for ${hold}s"
       docker kill -s KILL "raft$n" >/dev/null; sleep "$hold"; docker start "raft$n" >/dev/null ;;
    1) echo "chaos-docker: pause raft$n for ${hold}s"
       docker pause "raft$n" >/dev/null; sleep "$hold"; docker unpause "raft$n" >/dev/null ;;
    2) echo "chaos-docker: disconnect raft$n for ${hold}s"
       docker network disconnect "$NET" "raft$n"; sleep "$hold"; docker network connect "$NET" "raft$n" ;;
  esac
  sleep $((RANDOM % 2 + 1))
done
heal
wait "$CHAOS"
