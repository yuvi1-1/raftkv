# Bugs the simulator found

Every entry here was found by the deterministic simulator and reproduces
exactly from its seed. Replay any of them with a full event trace:

```bash
make replay SEED=<seed> SCENARIO=<scenario> [BUG=<demo-bug>]
```

The log is split into **real bugs** (in code I wrote and believed correct),
**oracle bugs** (the checker was wrong, not Raft), and **planted bugs** (unsafe
behaviour switched on deliberately, to prove the checkers catch it — these run
in CI as `TestBug*` and fail the build if a checker ever goes blind).

---

## Real bugs

### 1. A newly added server elected itself with a one-node quorum

*Found by:* `membership` scenario, first sweep — 7 of 50 seeds. First seed: `7`.
*Invariant:* Leader Completeness, then State Machine Safety and Porcupine.

**What happened (seed 7):** node 5 is added to the cluster `{1,2,3}` via a
conf-change entry. Node 5 starts with an empty configuration, receives the
log, applies `AddNode(5)` on top of its empty base config and concludes the
cluster is `{5}`. When leader 2 crashes, node 5 times out, counts its own vote
as a majority of one, and becomes leader of term 2 — committing entry 20 by
itself. Node 3 later wins term 3 legitimately without entry 20, and the
replicas diverge.

```
   276.286ms  n5: start (term=0 commit=0 last=0 snap=0 torn=0)
   276.286ms  nemesis: n2 proposes conf change AddNode n5
   400.727ms  n2: CRASH
   516.872ms  n5: became LEADER for term 2 (last=20 commit=20)     <- no votes exchanged
  1381.998ms  n3: became LEADER for term 3 (last=20 commit=19)
  1381.998ms  VIOLATION: LEADER COMPLETENESS: n3 became leader in term 3
              without committed entry 20 (term 2)
```

**Root cause:** the founding membership lived only in each founding node's
command-line flags (`InitialConf`) — local state that is never replicated. A
node that joins later can only learn membership from the replicated log, and
the log only contained the *delta*.

**Fix:** bootstrap writes the initial membership into the log as
`AddNode` entries at term 1, identically on every founding member
(`raft.New`), so the configuration is entirely derivable from the replicated
log or snapshot. This is what etcd does too. 1,000 seeds clean afterwards;
10,000 in the final sweep.

---

## Oracle bugs

### 2. Leader Completeness checker was stricter than Raft

*Found by:* `election` scenario, seed `127`.

The checker asserted that a new leader holds *every* entry committed so far.
Raft's property is narrower: a leader holds every entry committed in a
**lower** term. A node that was partitioned at term 4 can legitimately win
term 4 *after* (in wall-clock time) term 5 has committed more entries. The fix
records the term in which each index was committed (the term of the first
node to apply it, which is always the committing leader) and checks only
entries committed in earlier terms.

Worth logging because a checker that is wrong in the *strict* direction wastes
time; one that is wrong in the *lax* direction hides bugs — which is why the
planted bugs below exist.

---

## Planted bugs (`go test ./sim -run TestBug`)

### 3. Not fsyncing `votedFor` → two leaders in one term (M4 demo)

`Bugs.SkipVoteSync`: a Ready that only changes term/vote is written but not
fsynced. Under `fastcrash` (crash/restart every few milliseconds, aimed at
election windows) the simulator finds it in **5 of 3,000 seeds**; first seed
**`1131`**. The same scenario without the bug: 3,000 seeds, 115k crashes,
293k torn WAL records, zero violations.

```bash
make replay SEED=1131 SCENARIO=fastcrash BUG=skipvotesync
```

```
  2089.629ms  n5: became LEADER for term 12 (last=54 commit=52)   <- votes from n2, n4
  2131.235ms  n2: CRASH                                           <- n2's vote never reached disk
  2138.863ms  n2: start (term=10 commit=52 last=52 ...)           <- n2 forgot term 12 and its vote
  2338.695ms  n2: CRASH
  2365.402ms  n2: start (term=11 commit=52 last=52 ...)
  2433.276ms  n3 <- VoteResp 2->3 t=12 reject=false               <- n2 votes a second time in term 12
  2433.513ms  VIOLATION: ELECTION SAFETY: n5 and n3 are both leader in term 12
```

### 4. Reads served from any replica are not linearizable (M6 demo)

`Bugs.StaleReads`: `Get` is answered from the local state machine of whichever
node the client asks, skipping ReadIndex. Porcupine rejects the history in
**200 of 200 seeds** of the `replication` scenario (seed 1 already fails).
With ReadIndex, Porcupine accepts every seed.

### 5. Acknowledging before fsync loses committed writes

`Bugs.LazyFsync`: entries are acknowledged to the leader before they are
durable and fsynced on the next tick ("group commit" done wrong). A crash in
that window loses an entry a quorum had acknowledged. Found in **20 of 500**
`crash` seeds; first seed **`52`**:
`STATE MACHINE SAFETY: n3 applied index 125 term 3, but term 2 was committed there`.

---

### 6. Sharding: the old owner keeps serving a handed-off shard

`shardkv.Bugs.ServeAfterHandoff`: when a configuration moves a shard away,
the old group freezes a copy for the new owner but keeps accepting writes.
Two groups then both serve the key. Porcupine rejects the history in **121 of
200** `sharded` seeds; first seed **`2`**.

### 7. Sharding: client sessions do not move with the shard

`shardkv.Bugs.DropSessions`: the new owner installs the shard's data but not
its session table. A write that executed at the old owner, whose reply was
lost, is retried at the new owner and executes again. Caught in **13 of 500**
`sharded` seeds; first seed **`4`**:
`EXACTLY-ONCE: command c1#151 executed at g2/index 230 and again at g3/index 35`.

## Optimizations verified by the simulator

* **Early apply** (`host.Process`): committed entries already durable from an
  earlier Ready are applied and answered *before* fsyncing the current Ready's
  new entries — one fsync less on the leader's write path. Safe only when every
  committed entry precedes the new ones; the guard was checked with 2,000 seeds
  per scenario before keeping it.
