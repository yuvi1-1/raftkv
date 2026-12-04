# raftkv

A linearizable key-value store replicated with **Raft, written from scratch in
Go** — no Raft library — and tested with a **deterministic simulator** that
replays any failure exactly from a seed.

* Consensus core is a pure, single-threaded state machine: events in
  (message, tick, proposal), effects out (entries to persist, messages to
  send, entries to apply). No goroutines, no clock, no I/O.
* The *same* node code (`host` package: persist → apply → send) runs under the
  simulator and inside the real gRPC server.
* Leader election with PreVote and CheckQuorum, log replication with fast
  backtracking, batching and pipelining, a checksummed WAL with crash
  recovery, client sessions for exactly-once writes, ReadIndex linearizable
  reads, snapshots + InstallSnapshot, single-server membership changes.
* **Sharding** across several Raft groups: shards move between groups as
  groups join and leave, with data *and client sessions* handed off through
  each group's log, so linearizability and exactly-once survive the move.
* Verified with safety invariants over 10,000 seeds per scenario, Porcupine
  linearizability checks in simulation **and** against real clusters (local
  processes, Docker Compose, Kubernetes) under `kill -9`, `SIGSTOP`, pod
  force-deletes and network partitions.

![demo](docs/demo.gif)

*[Full-quality video (MP4, 1:47)](docs/demo.mp4), regenerated with
`vhs docs/demo.tape`: seed sweep → replaying the two-leaders bug from its seed →
a real cluster losing its leader → chaos + Porcupine, unsharded and sharded.*

**Headline numbers** (all measured, see below):

* **80,000 simulated runs** — 10,000 seeds × 8 fault scenarios, 929M events,
  549k node crashes, 1.08M torn/corrupt WAL records recovered, 114,605 shard
  moves — **0 safety violations**; Porcupine accepted every simulated history
  (43.6M client ops).
* **1 real Raft bug found by the simulator** (membership bootstrap), plus 5
  planted bugs caught every time CI runs (seeds in [docs/BUGS.md](docs/BUGS.md)).
* **Sharded, real processes:** 3 groups + controller, 19 configurations
  published during 43 s of `kill -9`/pauses/partitions: **12,732 ops,
  Porcupine: linearizable**.
* **Kubernetes** (5-pod StatefulSet): 13 forced pod kills in 60 s, **32,325
  ops, linearizable**.
* **Real 5-node Docker cluster** under `docker kill -9`, `pause` and network
  disconnects: **37,172 ops, Porcupine: linearizable**.
* **2,105 writes/s at p99 45 ms on 3 nodes, 1,654 writes/s at p99 65 ms on 5
  nodes** (every write fsync'd on a quorum, MacBook SSD); **33.8k linearizable
  reads/s** (ReadIndex). Batching: 17× the throughput of unbatched on 3 nodes.

---

## Architecture

```mermaid
flowchart LR
    subgraph Node["raftkv node (one goroutine owns everything below the line)"]
        direction TB
        API["gRPC KV API<br/>Put / Get / Delete / CAS"] --> Loop
        Peers["gRPC Raft transport<br/>per-peer queues, batched sends"] --> Loop
        Ticker["ticker (10ms)"] --> Loop
        Loop["event loop<br/>drain ≤ batch inputs"] --> Host
        subgraph Host["host.Host — shared with the simulator"]
            direction TB
            Raft["raft.Raft<br/>pure state machine"] -- "Ready{HardState, Entries,<br/>Committed, Messages, ReadStates}" --> Proc
            Proc["1 persist (WAL + fsync)<br/>2 apply (KV + sessions)<br/>3 answer clients / reads<br/>4 send messages<br/>5 maybe snapshot"]
        end
        Proc --> WAL[("WAL segments<br/>+ snapshot files<br/>CRC32C records")]
        Proc --> KV["kv.Store<br/>map + client sessions"]
    end
    Proc -- messages --> Peers
```

```mermaid
flowchart LR
    subgraph Sim["sim: one goroutine, one seeded PRNG, virtual time"]
        K["event queue<br/>(virtual µs)"] --> N1["node 1<br/>host.Host"]
        K --> N2["node 2"]
        K --> N3["node …"]
        Net["simulated network<br/>delay · drop · dup · reorder · partitions"] --> K
        Disk["simulated disks<br/>unsynced bytes lost / torn / corrupted on crash"] --- N1
        Nem["nemesis<br/>partition · crash · pause · drop · membership"] --> K
        Cl["clients<br/>retries with same (client, seq)"] --> K
        Chk["checkers<br/>Election Safety · Log Matching ·<br/>Leader Completeness · State Machine Safety ·<br/>exactly-once · Porcupine · liveness/convergence"]
    end
```

The design decision that makes everything else possible: `raft.Raft` never
does I/O. The host calls `Tick`, `Step`, `Propose`, `ReadIndex`, and then
drains `Ready()`, which says what to persist, what to apply and what to send.
etcd's raft library is built the same way. In the simulator, the clock,
network, disks and fault injector are all driven by a single event queue and a
single seeded PRNG on one goroutine — so a seed is a complete description of a
run, and Go's map iteration order is never allowed to leak into behaviour
(`TestDeterminism` checks identical trace hashes).

## Bugs the simulator found

Full write-ups with traces are in **[docs/BUGS.md](docs/BUGS.md)**. Highlights:

| # | What | How it was found | Seed |
|---|---|---|---|
| 1 | **Real bug:** a node added by a membership change believed the cluster was just `{itself}` and elected itself with a one-node quorum — the founding membership lived only in flags, not in the replicated log | `membership` scenario, 7 of the first 50 seeds; Leader Completeness + State Machine Safety + Porcupine | `7` |
| 2 | Oracle bug: Leader Completeness checker was stricter than Raft (a stale node may legitimately win a *lower* term later in wall time) | `election` scenario | `127` |
| 3 | Planted: skip fsync of term/`votedFor` → **two leaders in term 12** | `fastcrash`, 5 / 3,000 seeds | `1131` |
| 4 | Planted: serve `Get` from any replica without ReadIndex → not linearizable | Porcupine, 200 / 200 seeds | `1` |
| 5 | Planted: acknowledge appends before fsync → committed entry lost after crash | `crash`, 20 / 500 seeds | `52` |
| 6 | Planted (sharding): old owner keeps serving a shard it handed off → two groups serve one key | Porcupine, `sharded`, 121 / 200 seeds | `2` |
| 7 | Planted (sharding): sessions not moved with the shard → a retried write executes twice, in two groups | exactly-once checker, 13 / 500 seeds | `4` |

```bash
make replay SEED=1131 SCENARIO=fastcrash BUG=skipvotesync   # watch two leaders appear in term 12
```

Planted bugs run in CI (`TestBug*`): if a checker ever stops catching them,
the build fails.

## Simulation results

`make sim SEEDS=10000` (about 10 minutes on an 8-core MacBook; raw output in
`results/sweep-10k.txt` and `results/sweep-sharded-10k.txt`). Every run checks Election Safety, Log Matching,
Leader Completeness, State Machine Safety and exactly-once continuously;
Porcupine linearizability and liveness/convergence (all members apply the same
state after faults stop) at the end.

| scenario | what it injects | events | client ops | elections | crashes | torn WAL records | snapshots installed | failures |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| election | partitions, drops, crashes, pauses; 5 nodes, no clients | 38.4M | — | 42,028 | 22,611 | — | — | **0** |
| replication | partitions, drops, pauses, reordering, dup; 5 nodes | 160.5M | 7.92M | 43,031 | — | — | — | **0** |
| crash | + crashes with torn/corrupt writes; 3 nodes | 72.7M | 4.99M | 47,070 | 28,399 | 26,144 | — | **0** |
| fastcrash | crash/restart every few ms aimed at elections, classic Raft | 75.5M | 1.64M | 101,616 | 384,036 | 973,007 | — | **0** |
| snapshot | compaction every 20 entries, lagging nodes | 87.6M | 6.62M | 47,022 | 28,713 | 20,776 | 61,702 | **0** |
| membership | add/remove voters (3–5) under all faults | 96.4M | 5.37M | 49,366 | 28,945 | 23,143 | 35,297 | **0** |
| classic | everything, without PreVote/CheckQuorum | 137.2M | 5.65M | 57,054 | 28,685 | 16,553 | 52,546 | **0** |
| sharded | 3 groups × 3 nodes, groups join/leave (114,605 shard moves), all faults in every group | 261.0M | 11.36M | 74,472 | 27,387 | 22,288 | 50,173 | **0** |

Clients retried 2.16M times with the same `(client, seq)`; every retry was
answered from the session cache, and the exactly-once checker never saw a
command execute at two log indexes. 20,238 membership changes committed.
The log stays bounded under compaction (max 67 entries in `snapshot`, 85 in
`membership`, versus 740 with compaction off).

## Real cluster

### Local processes

```bash
make build
./scripts/cluster.sh 3                      # three nodes on 127.0.0.1:7001-7003
export RAFTKV_PEERS=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
./bin/raftkv-cli put hello world
./bin/raftkv-cli get hello
./bin/raftkv-cli cas hello world raft       # swapped
./bin/raftkv-cli status                     # term, leader, commit/applied, voters per node
```

### Docker Compose (5 nodes)

```bash
make docker-up
export RAFTKV_PEERS=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003,4=127.0.0.1:7004,5=127.0.0.1:7005
./bin/raftkv-cli status
make chaos-docker                           # docker kill -9 / pause / network disconnect + Porcupine
make docker-down
```

### Membership changes

Start the new node with `--join` (no initial membership), then:

```bash
./bin/raftkv-cli add 4       # one server at a time; the leader rejects overlapping changes
./bin/raftkv-cli remove 1    # removing the leader makes it step down once the change commits
```

### Chaos + Porcupine against real processes

| setup | faults | ops | result |
|---|---|---:|---|
| `make chaos-docker`: 5 containers, 8 clients, 60 s | `docker kill -s KILL`, `docker pause`, `docker network disconnect` | 37,172 ok, 2 unknown | **Porcupine: Ok** |
| `make chaos-local`: 5 processes, 8 clients, 30 s | 7× `kill -9`, 10× SIGSTOP, 7× partitions (fault-injection RPC) | 5,213 ok | **Porcupine: Ok** |

Operations that time out are recorded as "unknown" and may linearize at any
point after they were invoked. On failure the tool writes Porcupine's HTML
visualization to `results/`.

## Sharding

```mermaid
flowchart LR
    C["ShardClient<br/>key → shard → group"] -- "Get shardcfg/N" --> Ctrl["controller<br/>(an ordinary raftkv group)"]
    C -- ops --> G1["group 1 (Raft)"]
    C -- ops --> G2["group 2 (Raft)"]
    G2 -- "FetchShard(N, s)" --> G1
    G2 -- "DeleteShard(N, s)" --> G1
    G1 & G2 -- "poll config N+1" --> Ctrl
```

The key space is split into 8 shards. Configuration *N* assigns shards to
groups and is stored in the controller at key `shardcfg/N`, created with
compare-and-swap so exactly one config *N* can ever exist. When config *N*
moves shard *s* from group A to group B:

1. A applies config *N* **through its log**: *s* is frozen as an immutable
   copy keyed (*N*, *s*); later ops on *s* at A get `WRONG_GROUP`.
2. B applies config *N*: *s* is *Pulling*. B serves nothing for *s* and will
   not move to *N+1* until *s* arrives.
3. B's leader fetches (*N*, *s*) from any replica of A that has applied *N*
   (the frozen copy is identical everywhere), then proposes
   `Install(N, s, data, sessions)`. Client sessions travel with the data, so a
   write that executed at A and is retried at B is answered from the cache.
4. B asks A to delete (*N*, *s*) through A's log, then clears its own GC marker.

Every step is a log entry re-validated when applied, so duplicated or stale
proposals from deposed leaders are harmless. The same `shardkv.Driver` runs in
the simulator and the server (`shardkv.Env` is implemented by both).

```bash
./scripts/sharded.sh 3                       # controller on 7001-7003, groups on 7111..7133
source <(./scripts/sharded.sh env 3)
./bin/raftkv-cli shard join 1                # publish config 1: group 1 owns all 8 shards
./bin/raftkv-cli put user:42 alice
./bin/raftkv-cli shard join 2 && ./bin/raftkv-cli shard join 3
./bin/raftkv-cli shard leave 1               # group 1 hands its shards over
./bin/raftkv-cli get user:42                 # alice
./bin/raftkv-cli status                      # per node: config, serving and pulling shards
make chaos-sharded                           # kill/pause/partition + joins/leaves, Porcupine
```

## Kubernetes

`deploy/k8s/raftkv.yaml` runs 5 nodes as a StatefulSet (stable DNS names from
a headless service, one PersistentVolume per pod, a PodDisruptionBudget that
keeps a quorum). Tested on a local [kind](https://kind.sigs.k8s.io) cluster:

```bash
kind create cluster --name raftkv
docker build -t raftkv:latest -f deploy/Dockerfile . && kind load docker-image raftkv:latest --name raftkv
kubectl apply -f deploy/k8s/raftkv.yaml
./scripts/chaos-k8s.sh 60      # in-cluster workload + Porcupine while pods are force-deleted
```

| setup | faults | ops | result |
|---|---|---:|---|
| kind, 5-pod StatefulSet, 8 in-cluster clients, 60 s | 13× `kubectl delete pod --force --grace-period=0` | 32,325 ok, 75 unknown | **Porcupine: Ok** |

For EKS (or any cluster pulling from ECR), `./scripts/deploy-eks.sh` builds a
multi-arch image, pushes it to ECR and applies the same manifests to the
current kubectl context; it needs AWS credentials and an EBS-backed default
StorageClass.

## Benchmarks

`make bench`. Environment: darwin/arm64, 8 CPUs, go1.27.4, 64 closed-loop clients, 128B values, 10s per run (after 2s warm-up). Each configuration is a fresh cluster of separate processes on localhost with fsync'd WALs on the local SSD.

| nodes | batch | workload | ops/s | p50 | p99 | p99.9 | max |
|---:|---:|---|---:|---:|---:|---:|---:|
| 3 | 1 | put | 121 | 494.55ms | 1567.68ms | 1665.93ms | 1671.80ms |
| 3 | 16 | put | 1392 | 45.67ms | 68.55ms | 82.18ms | 89.39ms |
| 3 | 64 | put | 2105 | 30.42ms | 44.93ms | 54.08ms | 54.40ms |
| 3 | 256 | put | 2031 | 30.27ms | 65.87ms | 162.03ms | 163.87ms |
| 3 | 256 | get | 33847 | 1.50ms | 8.13ms | 20.00ms | 64.47ms |
| 5 | 1 | put | 75 | 640.15ms | 3786.56ms | 3844.27ms | 3844.27ms |
| 5 | 16 | put | 722 | 87.05ms | 139.99ms | 172.66ms | 180.79ms |
| 5 | 64 | put | 1654 | 37.54ms | 64.73ms | 77.26ms | 79.30ms |
| 5 | 256 | put | 1623 | 38.87ms | 70.43ms | 80.95ms | 81.13ms |
| 5 | 256 | get | 27576 | 1.86ms | 10.50ms | 30.77ms | 81.51ms |

How to read it:

* **Writes are fsync-bound.** macOS `fsync` (Go uses `F_FULLFSYNC`) measures
  p50 2.9 ms / p99 17.6 ms on this machine. A write needs the leader's fsync
  and a follower's fsync in sequence, so with `--batch 1` each request is its
  own fsync and the cluster tops out around 120 writes/s with huge queueing
  delay.
* **Batching (group commit)** folds every request queued while the previous
  fsync ran into one WAL write and one AppendEntries per follower: 17× the
  throughput on 3 nodes and 22× on 5. 64 and 256 behave the same because 64
  closed-loop clients never have more than 64 writes outstanding.
* **Pipelining** keeps up to 64 AppendEntries in flight per follower, so
  replication does not wait a round trip per batch.
* **Reads** don't touch the disk: ReadIndex costs one heartbeat round, shared
  by every read in the batch.
* 5 nodes are slower than 3 because commit needs the third-fastest of five
  fsyncs instead of the second-fastest of three, and the leader sends twice as
  many messages.

## Milestones

| Milestone | Exit criterion | Status |
|---|---|---|
| M0 repo, module, CI (`go test -race`, golangci-lint), Makefile | anyone can clone and run the tests | ✅ `.github/workflows/ci.yml` |
| M1 simulation kernel: seeded PRNG, virtual clock, network (delay/drop/reorder/dup/partition), disk | same seed ⇒ identical event trace | ✅ `TestDeterminism` |
| M2 leader election: terms, RequestVote, randomized timeouts (+PreVote, CheckQuorum) | 10k seeds with partitions, never two leaders in a term | ✅ |
| M3 log replication: AppendEntries, commit index, conflict repair | Log Matching + Leader Completeness across 10k seeds | ✅ |
| M4 persistence: checksummed WAL; simulated disk loses unsynced writes | crash/restart without losing a committed entry | ✅ + vote-fsync demo bug |
| M5 KV + client API: Put/Get/Delete/CAS, sessions with request IDs | a retried request is applied exactly once | ✅ exactly-once invariant |
| M6 linearizable reads: ReadIndex | Porcupine passes over N seeds; flags a follower-read version | ✅ |
| M7 snapshots, log compaction, InstallSnapshot | log stays bounded; far-behind node catches up from a snapshot | ✅ |
| M8 single-server membership changes | join/leave under faults with no safety violations | ✅ |
| M9 real cluster: gRPC, real disk, Docker Compose, chaos script | real-cluster histories pass Porcupine | ✅ |
| M10 batching, pipelining, measured throughput/p99, README, demo video | public, reproducible, measured | ✅ |
| Stretch: sharding across Raft groups with rebalancing | keys move between groups without breaking linearizability | ✅ 10k seeds + real-process chaos |

## Design notes and deliberate limitations

* **Membership is taken from the latest configuration entry in the log**,
  committed or not (thesis §4.1); truncation reverts it. One change at a time,
  and only after the leader has committed an entry in its own term (the fix
  for the single-server-change bug described on raft-dev in 2015).
* **Durability contract:** a Ready's entries and term/vote are fsynced before
  any of its messages are sent. Snapshot files and WAL rotations are written
  to a temp file, fsynced and renamed. WAL replay stops at the first torn or
  corrupt record of a segment; a snapshot that replaced a divergent log but
  whose reset record never hit disk is reconciled on recovery.
* **Reads** use ReadIndex (a heartbeat round per batch of reads). Lease reads
  are not implemented.
* **Peer addresses** come from a static `--peers` directory; membership
  changes alter who votes, not where nodes live.
* **Sessions** are kept for the most recent 10,000 clients (eviction is by
  log position, so every replica evicts the same one). A client evicted
  mid-retry could see a duplicate apply — the thesis's fix (registering
  sessions, expiring them via leader timestamps) is not implemented.
* The simulated disk treats create/rename/remove as immediately durable; data
  writes are the only thing that can be lost or torn.
* The leader fsyncs before sending AppendEntries (no parallel local write).

## Layout

```
raft/        consensus state machine (no I/O), codec, unit tests
host/        Ready processing: persist → apply → reply → send → snapshot (shared)
wal/         segments + snapshot files, CRC32C, crash recovery; FS interface
kv/          state machine: map, Put/Get/Delete/CAS, client sessions
lin/         Porcupine model + history recorder (shared by sim and chaos)
shardkv/     sharded state machine, rebalancer, migration driver (shared)
sim/         deterministic simulator, invariant checkers, scenarios, seed sweeps
transport/   gRPC peer transport
server/      real node: event loop, gRPC KV API
client/      Go client (leader discovery, redirects, retries with stable (client, seq)),
             ShardClient and controller helpers
cmd/         raftkv (server), raftkv-cli, chaos, bench
deploy/      Dockerfile, docker-compose.yml (5 nodes), k8s/ (StatefulSet, chaos Job)
scripts/     cluster.sh, sharded.sh, chaos-docker.sh, chaos-k8s.sh, deploy-eks.sh
docs/        BUGS.md, demo.tape / demo.mp4 / demo.gif
```

## Make targets

| target | what |
|---|---|
| `make test` / `make race` | all tests (unit + 200-seed sweep + planted bugs + determinism) |
| `make sim SEEDS=10000` | 10k-seed sweep of every scenario |
| `make replay SEED=… SCENARIO=… [BUG=…]` | re-run one seed with the full event trace |
| `make chaos-local` | 5 real processes, kill -9 / SIGSTOP / partitions, Porcupine |
| `make chaos-sharded` | controller + 3 groups, the same faults plus groups joining/leaving |
| `make docker-up`, `make chaos-docker` | same against Docker Compose |
| `make bench` | throughput and latency by cluster size and batch size |
| `make lint` | golangci-lint |

## Reading list

The extended Raft paper (Ongaro & Ousterhout), then Diego Ongaro's PhD thesis
chapters 3 (core Raft), 4 (membership changes) and 6 (client interaction:
sessions, ReadIndex). Porcupine (Athalye) checks linearizability.
