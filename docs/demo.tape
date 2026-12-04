# Demo recording: vhs docs/demo.tape  (writes docs/demo.mp4 and docs/demo.gif)
Output docs/demo.mp4
Output docs/demo.gif

Set Shell bash
Set FontSize 15
Set Width 1280
Set Height 760
Set Padding 18
Set TypingSpeed 25ms
Set Theme "Dracula"
Set WaitPattern /^\$ ?$/
Set WaitTimeout 180s

Hide
Type "export PATH=/opt/homebrew/bin:$PATH PS1='$ ' && cd /Users/yuvi11/GAME && make build >/dev/null && rm -rf ./data/demo && clear"
Enter
Sleep 4s
Show

Type "# raftkv: Raft from scratch in Go, tested by a deterministic simulator"
Enter
Sleep 1s
Type "# 1) Sweep 300 seeds of every fault scenario (crashes, torn writes, partitions, shard moves)"
Enter
Type "./scripts/demo-sweep.sh 300"
Enter
Wait
Sleep 2.5s

Type "# 2) Replay one seed with a planted bug: votedFor not fsynced -> two leaders in one term"
Enter
Type "make replay SEED=1131 SCENARIO=fastcrash BUG=skipvotesync 2>/dev/null | grep -E 'LEADER for term 12|n2: (CRASH|start)|VoteResp 2->3 t=12|VIOLATION:' | awk '$1+0>2080 && $1+0<2434'"
Enter
Wait
Sleep 2.5s

Type "# 3) A real 3-node cluster: gRPC, fsync'd WAL"
Enter
Type "./scripts/cluster.sh 3 >/dev/null 2>&1 & sleep 3; export RAFTKV_PEERS=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003"
Enter
Wait
Sleep 2.5s
Type "./bin/raftkv-cli status | cut -c1-110"
Enter
Wait
Sleep 2.5s
Type "./bin/raftkv-cli put lang go && ./bin/raftkv-cli cas lang go raft && ./bin/raftkv-cli get lang"
Enter
Wait
Sleep 2.5s
Type "./scripts/kill-leader.sh; sleep 1; ./bin/raftkv-cli get lang; ./bin/raftkv-cli status | cut -c1-110"
Enter
Wait
Sleep 5s
Type "kill %1; sleep 1; clear"
Enter
Wait
Sleep 0.5s

Type "# 4) Chaos on real processes: kill -9, SIGSTOP, partitions; Porcupine checks the history"
Enter
Type "./bin/chaos -nodes 5 -duration 15s -clients 8 2>/dev/null | tail -5"
Enter
Wait
Sleep 2.5s

Type "# 5) Sharding: 3 Raft groups, shards move while processes die; still linearizable"
Enter
Type "./bin/chaos -groups 3 -duration 15s -clients 8 -port-base 20001 2>/dev/null | tail -6"
Enter
Wait
Sleep 2.5s
Type "# https://github.com/yuvi1-1/raftkv"
Enter
Sleep 3s
