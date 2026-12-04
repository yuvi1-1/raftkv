package sim

import (
	"fmt"
	"io"
	"sort"

	"github.com/yuvi1-1/raftkv/host"
	"github.com/yuvi1-1/raftkv/shardkv"
)

// Bugs are the host's deliberately unsafe modes.
type Bugs = host.Bugs

// Options configure one simulated run.
type Options struct {
	Seed     int64
	Nodes    int // initial voters
	Spares   int // extra node IDs available for membership changes
	Duration Time
	Settle   Time // final fault-free period (liveness + convergence checks)
	Clients  int
	Keys     int

	Partitions bool
	Crashes    bool
	Pauses     bool
	Drops      bool
	Membership bool
	TornWrites bool
	// FastCrashes makes the nemesis act every few milliseconds and restart
	// crashed nodes almost immediately, aiming crashes at election windows.
	FastCrashes bool

	SnapshotEvery uint64 // 0 disables compaction
	PreVote       bool
	CheckQuorum   bool
	MaxMsgEntries int
	MaxInflight   int

	// Groups > 1 enables sharding: that many Raft groups, NShards shards,
	// and a nemesis that adds/removes groups so shards keep moving.
	Groups        int
	InitialGroups int
	ShardBugs     shardkv.Bugs

	Bugs Bugs

	// CheckLinearizability runs Porcupine over the client history.
	CheckLinearizability bool
	// CheckLiveness requires every client op to finish during Settle and all
	// replicas to converge.
	CheckLiveness bool

	Trace io.Writer
}

// Scenarios is the catalogue used by tests and `make sim`.
var Scenarios = map[string]func(seed int64) Options{
	// M2: elections only, aggressive partitions, drops and crashes.
	"election": func(seed int64) Options {
		return Options{Seed: seed, Nodes: 5, Duration: 4 * Second, Settle: 1 * Second,
			Partitions: true, Drops: true, Crashes: true, Pauses: true, PreVote: true, CheckQuorum: true,
			CheckLiveness: true}
	},
	// M3: replication with clients under partitions, drops, reordering.
	"replication": func(seed int64) Options {
		return Options{Seed: seed, Nodes: 5, Duration: 5 * Second, Settle: 2 * Second, Clients: 4, Keys: 4,
			Partitions: true, Drops: true, Pauses: true, PreVote: true, CheckQuorum: true,
			CheckLinearizability: true, CheckLiveness: true}
	},
	// M4: crashes with torn writes on the simulated disk.
	"crash": func(seed int64) Options {
		return Options{Seed: seed, Nodes: 3, Duration: 5 * Second, Settle: 2 * Second, Clients: 3, Keys: 4,
			Partitions: true, Drops: true, Crashes: true, Pauses: true, TornWrites: true,
			PreVote: true, CheckQuorum: true, CheckLinearizability: true, CheckLiveness: true}
	},
	// M7: tiny snapshot interval so lagging nodes need InstallSnapshot.
	"snapshot": func(seed int64) Options {
		return Options{Seed: seed, Nodes: 3, Duration: 5 * Second, Settle: 2 * Second, Clients: 4, Keys: 6,
			Partitions: true, Drops: true, Crashes: true, Pauses: true, TornWrites: true,
			SnapshotEvery: 20, PreVote: true, CheckQuorum: true,
			CheckLinearizability: true, CheckLiveness: true}
	},
	// M8: membership changes under faults.
	"membership": func(seed int64) Options {
		return Options{Seed: seed, Nodes: 3, Spares: 2, Duration: 6 * Second, Settle: 3 * Second, Clients: 3, Keys: 4,
			Partitions: true, Drops: true, Crashes: true, Pauses: true, TornWrites: true, Membership: true,
			SnapshotEvery: 40, PreVote: true, CheckQuorum: true,
			CheckLinearizability: true, CheckLiveness: true}
	},
	// Crash/restart storms aimed at election windows, classic Raft. This is
	// the configuration that exposes a missing fsync of term/vote.
	"fastcrash": func(seed int64) Options {
		return Options{Seed: seed, Nodes: 5, Duration: 4 * Second, Settle: 2 * Second, Clients: 2, Keys: 3,
			Partitions: true, Drops: true, Crashes: true, FastCrashes: true, TornWrites: true,
			CheckLinearizability: true, CheckLiveness: true}
	},
	// Stretch: 3 Raft groups, shards rebalanced as groups join and leave,
	// all faults within every group; linearizability across moves.
	"sharded": func(seed int64) Options {
		return Options{Seed: seed, Nodes: 3, Groups: 3, InitialGroups: 2, Duration: 6 * Second, Settle: 4 * Second,
			Clients: 4, Keys: 10, Partitions: true, Drops: true, Crashes: true, Pauses: true, TornWrites: true,
			SnapshotEvery: 40, PreVote: true, CheckQuorum: true,
			CheckLinearizability: true, CheckLiveness: true}
	},
	// Everything at once, no PreVote/CheckQuorum (classic Raft).
	"classic": func(seed int64) Options {
		return Options{Seed: seed, Nodes: 5, Duration: 5 * Second, Settle: 3 * Second, Clients: 3, Keys: 4,
			Partitions: true, Drops: true, Crashes: true, Pauses: true, TornWrites: true,
			SnapshotEvery: 50, CheckLinearizability: true, CheckLiveness: true}
	},
}

// ScenarioNames returns the scenario names, sorted.
func ScenarioNames() []string {
	var out []string
	for n := range Scenarios {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// Scenario looks up a scenario.
func Scenario(name string, seed int64) (Options, error) {
	f, ok := Scenarios[name]
	if !ok {
		return Options{}, fmt.Errorf("unknown scenario %q (have %v)", name, ScenarioNames())
	}
	return f(seed), nil
}
