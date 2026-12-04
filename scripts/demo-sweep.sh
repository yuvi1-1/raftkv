#!/usr/bin/env bash
# Compact seed-sweep summary for the demo: ./scripts/demo-sweep.sh 300
N=${1:-300}
cd "$(dirname "$0")/.."
printf "%-12s %7s %12s %9s %8s %9s\n" scenario seeds events crashes moves failures
go test ./sim -run TestSweep -count=1 -seeds="$N" -v 2>&1 | grep 'seeds=' | sed 's/.*: //' |
  awk '{ for (i=2;i<=NF;i++){ split($i,kv,"="); v[kv[1]]=kv[2] }
         printf "%-12s %7s %12s %9s %8s %9s\n", $1, v["seeds"], v["events"], v["crashes"], v["shardMoves"], v["failures"] }'
