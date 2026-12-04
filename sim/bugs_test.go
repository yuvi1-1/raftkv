package sim

import (
	"strings"
	"testing"
)

// These tests switch on deliberately broken behaviour and require the
// simulator to catch it. If a checker silently stopped working, they fail.

func expectCaught(t *testing.T, scenario string, seeds int, want string, mutate func(*Options)) {
	t.Helper()
	failed, _ := sweep(t, scenario, 1, seeds, mutate)
	var first *Result
	for _, r := range failed {
		for _, v := range r.Violations {
			if strings.Contains(v, want) && (first == nil || r.Seed < first.Seed) {
				first = r
			}
		}
	}
	if first == nil {
		t.Fatalf("bug not detected in %d seeds (wanted a %q violation; %d seeds failed otherwise)", seeds, want, len(failed))
	}
	for _, v := range first.Violations {
		if strings.Contains(v, want) {
			t.Logf("caught in %d/%d seeds; first: seed %d: %s", len(failed), seeds, first.Seed, v)
			break
		}
	}
}

// M4 demo: not fsyncing term/vote lets a crashed node vote twice in a term.
func TestBugSkipVoteSync(t *testing.T) {
	expectCaught(t, "fastcrash", 3000, "ELECTION SAFETY", func(o *Options) {
		o.Bugs.SkipVoteSync = true
	})
}

// M6 demo: serving reads from any replica's local state is not linearizable.
func TestBugStaleReads(t *testing.T) {
	expectCaught(t, "replication", 200, "linearizability", func(o *Options) {
		o.Bugs.StaleReads = true
	})
}

// Sharding: the old owner keeps serving a shard it handed off.
func TestBugShardServeAfterHandoff(t *testing.T) {
	expectCaught(t, "sharded", 200, "linearizability", func(o *Options) {
		o.ShardBugs.ServeAfterHandoff = true
	})
}

// Sharding: client sessions do not move with the shard.
func TestBugShardDropSessions(t *testing.T) {
	expectCaught(t, "sharded", 500, "EXACTLY-ONCE", func(o *Options) {
		o.ShardBugs.DropSessions = true
	})
}

// Acknowledging appends before fsync loses committed entries in a crash.
func TestBugLazyFsync(t *testing.T) {
	expectCaught(t, "crash", 500, "SAFETY", func(o *Options) {
		o.Bugs.LazyFsync = true
	})
}
