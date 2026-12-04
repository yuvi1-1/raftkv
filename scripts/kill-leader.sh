#!/usr/bin/env bash
# kill -9 whichever local raftkv process is the leader (demo helper).
L=$(./bin/raftkv-cli status 2>/dev/null | awk '$4=="leader"{print $2; exit}')
[ -z "$L" ] && { echo "no leader"; exit 1; }
pkill -9 -f "raftkv --id $L " && echo "kill -9 node $L (the leader)"
