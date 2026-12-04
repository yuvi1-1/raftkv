package sim

import (
	"flag"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

var (
	flagSeeds    = flag.Int("seeds", 200, "seeds per scenario for TestSweep")
	flagStart    = flag.Int64("start", 1, "first seed")
	flagSeed     = flag.Int64("seed", 1, "seed for TestReplay")
	flagScenario = flag.String("scenario", "", "scenario for TestReplay / restrict TestSweep")
	flagTrace    = flag.Bool("simtrace", false, "print the event trace in TestReplay")
	flagBug      = flag.String("bug", "", "TestReplay: enable a demo bug (skipvotesync|stalereads|lazyfsync)")
)

// sweep runs n seeds of a scenario in parallel and returns the failures.
func sweep(t *testing.T, name string, start int64, n int, mutate func(*Options)) (failed []*Result, agg Result) {
	t.Helper()
	var mu sync.Mutex
	var next atomic.Int64
	next.Store(start)
	var wg sync.WaitGroup
	for w := 0; w < runtime.GOMAXPROCS(0); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				seed := next.Add(1) - 1
				if seed >= start+int64(n) {
					return
				}
				opts, err := Scenario(name, seed)
				if err != nil {
					t.Error(err)
					return
				}
				if mutate != nil {
					mutate(&opts)
				}
				r := Run(opts)
				r.History = nil
				mu.Lock()
				agg.Events += r.Events
				agg.Ops += r.Ops
				agg.Elections += r.Elections
				agg.Duplicates += r.Duplicates
				agg.Snapshots += r.Snapshots
				agg.Compactions += r.Compactions
				agg.Crashes += r.Crashes
				agg.ConfChanges += r.ConfChanges
				agg.TornRecords += r.TornRecords
				agg.ShardConfigs += r.ShardConfigs
				agg.ShardMoves += r.ShardMoves
				agg.MaxLogLen = max(agg.MaxLogLen, r.MaxLogLen)
				if r.Failed() {
					failed = append(failed, r)
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return failed, agg
}

func report(t *testing.T, name string, n int, failed []*Result, agg Result) {
	t.Logf("%-12s seeds=%d events=%d ops=%d elections=%d crashes=%d tornRecords=%d dupRetries=%d snapshotsInstalled=%d compactions=%d confChanges=%d shardConfigs=%d shardMoves=%d maxLog=%d failures=%d",
		name, n, agg.Events, agg.Ops, agg.Elections, agg.Crashes, agg.TornRecords, agg.Duplicates,
		agg.Snapshots, agg.Compactions, agg.ConfChanges, agg.ShardConfigs, agg.ShardMoves, agg.MaxLogLen, len(failed))
}

// TestSweep runs every scenario over -seeds seeds and fails on any
// invariant violation, printing the replay command.
func TestSweep(t *testing.T) {
	for _, name := range ScenarioNames() {
		if *flagScenario != "" && *flagScenario != name {
			continue
		}
		t.Run(name, func(t *testing.T) {
			failed, agg := sweep(t, name, *flagStart, *flagSeeds, nil)
			report(t, name, *flagSeeds, failed, agg)
			for i, r := range failed {
				if i == 5 {
					t.Errorf("... and %d more failing seeds", len(failed)-5)
					break
				}
				t.Errorf("seed %d failed:\n  %s\n  replay: make replay SEED=%d SCENARIO=%s",
					r.Seed, strings.Join(r.Violations, "\n  "), r.Seed, name)
			}
		})
	}
}

// TestDeterminism: the same seed must produce the identical event trace.
func TestDeterminism(t *testing.T) {
	for _, name := range ScenarioNames() {
		for seed := int64(1); seed <= 5; seed++ {
			o1, _ := Scenario(name, seed)
			o2, _ := Scenario(name, seed)
			a, b := Run(o1), Run(o2)
			if a.TraceHash != b.TraceHash || a.Events != b.Events {
				t.Fatalf("%s seed %d not deterministic: %x/%d vs %x/%d", name, seed, a.TraceHash, a.Events, b.TraceHash, b.Events)
			}
		}
	}
	o1, _ := Scenario("crash", 1)
	o2, _ := Scenario("crash", 2)
	if Run(o1).TraceHash == Run(o2).TraceHash {
		t.Fatal("different seeds produced identical traces")
	}
}

// TestReplay re-runs one seed, optionally printing the full trace.
func TestReplay(t *testing.T) {
	if *flagScenario == "" {
		t.Skip("use -scenario and -seed")
	}
	opts, err := Scenario(*flagScenario, *flagSeed)
	if err != nil {
		t.Fatal(err)
	}
	if *flagTrace {
		opts.Trace = os.Stdout
	}
	switch *flagBug {
	case "":
	case "skipvotesync":
		opts.Bugs.SkipVoteSync = true
	case "stalereads":
		opts.Bugs.StaleReads = true
	case "lazyfsync":
		opts.Bugs.LazyFsync = true
	default:
		t.Fatalf("unknown bug %q", *flagBug)
	}
	r := Run(opts)
	fmt.Printf("seed=%d events=%d hash=%x ops=%d elections=%d violations=%d lin=%s\n",
		r.Seed, r.Events, r.TraceHash, r.Ops, r.Elections, len(r.Violations), r.Linearizable)
	for _, v := range r.Violations {
		t.Error(v)
	}
}
