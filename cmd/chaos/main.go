// Command chaos runs a linearizability test against a real cluster.
//
// Local mode (default) spawns N raftkv processes and injects faults itself:
// kill -9 + restart, SIGSTOP/SIGCONT pauses, and network partitions through
// the fault-injection RPC. External mode (-addrs) only runs the workload and
// the check; faults come from outside (e.g. scripts/chaos-docker.sh).
//
// Every client operation is recorded with wall-clock call/return times and
// the history is checked with Porcupine at the end.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/yuvi1-1/raftkv/client"
	"github.com/yuvi1-1/raftkv/kv"
	"github.com/yuvi1-1/raftkv/lin"
	"github.com/yuvi1-1/raftkv/server"
)

var (
	nodes     = flag.Int("nodes", 5, "cluster size (local mode)")
	duration  = flag.Duration("duration", 60*time.Second, "fault-injection duration")
	clients   = flag.Int("clients", 8, "concurrent clients")
	keys      = flag.Int("keys", 8, "key space size (small = more contention)")
	bin       = flag.String("bin", "./bin/raftkv", "server binary (local mode)")
	dataDir   = flag.String("data", "", "data dir (default: temp)")
	portBase  = flag.Int("port-base", 18001, "first port (local mode)")
	addrs     = flag.String("addrs", "", "external mode: 1=host:port,... of an existing cluster")
	outDir    = flag.String("out", "results", "where to write history visualizations")
	faultsOn  = flag.String("faults", "kill,pause,partition", "fault types (local mode)")
	nGroups   = flag.Int("groups", 0, "sharded mode: number of Raft groups (adds a 3-node controller and 'reshard' faults)")
	opTimeout = flag.Duration("op-timeout", 3*time.Second, "per-operation deadline before recording it as unknown")
)

type proc struct {
	id   uint64
	cmd  *exec.Cmd
	args []string
	log  *os.File
	mu   sync.Mutex
	up   bool
}

func main() {
	flag.Parse()
	logger := log.New(os.Stderr, "chaos ", log.Lmicroseconds)
	if *nGroups > 0 {
		runSharded(logger)
		return
	}

	var peers map[uint64]string
	var procs map[uint64]*proc
	var err error
	if *addrs != "" {
		if peers, err = server.ParsePeers(*addrs); err != nil {
			logger.Fatal(err)
		}
	} else {
		dir := *dataDir
		if dir == "" {
			dir, _ = os.MkdirTemp("", "raftkv-chaos-")
		}
		peers, procs = startCluster(logger, dir)
		defer func() {
			for _, p := range procs {
				p.kill()
			}
		}()
	}

	cl, err := client.New(peers)
	if err != nil {
		logger.Fatal(err)
	}
	waitLeader(logger, cl)

	hist := &lin.History{}
	start := time.Now()
	now := func() int64 { return time.Since(start).Nanoseconds() }
	var stopWork atomic.Bool
	var wg sync.WaitGroup
	var ok, unknown, failed atomic.Int64
	for i := 0; i < *clients; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			c, err := client.New(peers)
			if err != nil {
				logger.Fatal(err)
			}
			defer c.Close()
			worker(idx, c, hist, now, &stopWork, &ok, &unknown, &failed)
		}(i)
	}

	var faultLog []string
	if procs != nil {
		faultLog = injectFaults(logger, cl, procs, *duration)
	} else {
		logger.Printf("external mode: running workload for %v (inject faults from outside)", *duration)
		time.Sleep(*duration)
	}

	logger.Printf("faults stopped; letting the cluster recover")
	time.Sleep(3 * time.Second)
	stopWork.Store(true)
	wg.Wait()
	elapsed := time.Since(start)

	logger.Printf("checking %d operations with Porcupine...", hist.Len())
	_ = os.MkdirAll(*outDir, 0o755)
	vizPath := filepath.Join(*outDir, fmt.Sprintf("history-%d.html", time.Now().Unix()))
	f, _ := os.Create(vizPath)
	res := hist.Check(5*time.Minute, f)
	_ = f.Close()
	if res != porcupine.Illegal {
		_ = os.Remove(vizPath)
	}

	fmt.Printf("\n=== chaos summary ===\n")
	fmt.Printf("nodes=%d clients=%d duration=%v\n", len(peers), *clients, elapsed.Round(time.Second))
	fmt.Printf("ops ok=%d unknown(timeout)=%d errors=%d  (%.0f ok ops/s)\n", ok.Load(), unknown.Load(), failed.Load(), float64(ok.Load())/elapsed.Seconds())
	if len(faultLog) > 0 {
		counts := map[string]int{}
		for _, f := range faultLog {
			counts[strings.Fields(f)[0]]++
		}
		fmt.Printf("faults injected: %v\n", counts)
	}
	fmt.Printf("linearizability: %s\n", res)
	if res == porcupine.Illegal {
		fmt.Printf("visualization: %s\n", vizPath)
		os.Exit(1)
	}
	if res == porcupine.Unknown {
		os.Exit(3)
	}
}

// store is implemented by client.Client and client.ShardClient.
type store interface {
	Put(ctx context.Context, key string, value []byte) error
	Get(ctx context.Context, key string) ([]byte, bool, error)
	Delete(ctx context.Context, key string) (bool, error)
	CAS(ctx context.Context, key string, expected []byte, expectAbsent bool, value []byte) (bool, []byte, bool, error)
}

func worker(idx int, c store, hist *lin.History, now func() int64, stop *atomic.Bool, ok, unknown, failed *atomic.Int64) {
	r := rand.New(rand.NewPCG(uint64(idx), uint64(time.Now().UnixNano())))
	lastSeen := map[string]string{}
	seq := 0
	for !stop.Load() {
		seq++
		key := fmt.Sprintf("k%d", r.IntN(*keys))
		val := fmt.Sprintf("%d.%d", idx, seq)
		in := lin.Input{Key: key}
		x := r.IntN(100)
		switch {
		case x < 40:
			in.Op, in.Value = kv.OpPut, val
		case x < 75:
			in.Op = kv.OpGet
		case x < 90:
			in.Op, in.Value = kv.OpCAS, val
			if v, ok := lastSeen[key]; ok {
				in.Expected = v
			} else {
				in.ExpectAbsent = true
			}
		default:
			in.Op = kv.OpDelete
		}
		ctx, cancel := context.WithTimeout(context.Background(), *opTimeout)
		call := now()
		var out lin.Output
		var err error
		switch in.Op {
		case kv.OpPut:
			err = c.Put(ctx, key, []byte(in.Value))
			out.OK = true
		case kv.OpGet:
			var v []byte
			v, out.Found, err = c.Get(ctx, key)
			out.Value, out.OK = string(v), true
		case kv.OpDelete:
			out.Found, err = c.Delete(ctx, key)
			out.OK = true
		case kv.OpCAS:
			var cur []byte
			out.OK, cur, out.Found, err = c.CAS(ctx, key, []byte(in.Expected), in.ExpectAbsent, []byte(in.Value))
			out.Value = string(cur)
		}
		ret := now()
		cancel()
		switch {
		case errors.Is(err, client.ErrUnknown):
			out = lin.Output{Unknown: true}
			unknown.Add(1)
		case err != nil:
			failed.Add(1)
			out = lin.Output{Unknown: true}
		default:
			ok.Add(1)
			switch in.Op {
			case kv.OpPut:
				lastSeen[key] = in.Value
			case kv.OpGet:
				if out.Found {
					lastSeen[key] = out.Value
				} else {
					delete(lastSeen, key)
				}
			case kv.OpCAS:
				if out.OK {
					lastSeen[key] = in.Value
				} else if out.Found {
					lastSeen[key] = out.Value
				}
			case kv.OpDelete:
				delete(lastSeen, key)
			}
		}
		hist.Add(idx, in, call, out, ret)
	}
}

func startCluster(logger *log.Logger, dir string) (map[uint64]string, map[uint64]*proc) {
	peers := map[uint64]string{}
	var parts []string
	for i := 1; i <= *nodes; i++ {
		addr := fmt.Sprintf("127.0.0.1:%d", *portBase+i-1)
		peers[uint64(i)] = addr
		parts = append(parts, fmt.Sprintf("%d=%s", i, addr))
	}
	procs := map[uint64]*proc{}
	for i := 1; i <= *nodes; i++ {
		id := uint64(i)
		lf, err := os.Create(filepath.Join(dir, fmt.Sprintf("node-%d.log", i)))
		if err != nil {
			logger.Fatal(err)
		}
		p := &proc{id: id, log: lf, args: []string{
			"--id", fmt.Sprint(i), "--listen", peers[id], "--peers", strings.Join(parts, ","),
			"--data", filepath.Join(dir, fmt.Sprint(i)), "--snapshot-every", "2000",
			"--enable-fault-injection",
		}}
		p.start(logger)
		procs[id] = p
	}
	logger.Printf("started %d nodes, data and logs in %s", *nodes, dir)
	return peers, procs
}

func (p *proc) start(logger *log.Logger) {
	p.mu.Lock()
	defer p.mu.Unlock()
	cmd := exec.Command(*bin, p.args...)
	cmd.Stdout, cmd.Stderr = p.log, p.log
	if err := cmd.Start(); err != nil {
		logger.Fatalf("start node %d: %v", p.id, err)
	}
	p.cmd, p.up = cmd, true
}

func (p *proc) kill() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.up {
		return
	}
	_ = p.cmd.Process.Signal(syscall.SIGCONT)
	_ = p.cmd.Process.Kill() // SIGKILL: no clean shutdown, no final fsync
	_ = p.cmd.Wait()
	p.up = false
}

func (p *proc) signal(s syscall.Signal) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.up {
		_ = p.cmd.Process.Signal(s)
	}
}

func waitLeader(logger *log.Logger, c *client.Client) {
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if l := c.Leader(context.Background()); l != 0 {
			logger.Printf("leader is node %d", l)
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	logger.Fatal("no leader elected within 15s")
}

func injectFaults(logger *log.Logger, c *client.Client, procs map[uint64]*proc, d time.Duration) []string {
	var ids []uint64
	for id := range procs {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	kinds := strings.Split(*faultsOn, ",")
	var faultLog []string
	record := func(format string, args ...interface{}) {
		s := fmt.Sprintf(format, args...)
		faultLog = append(faultLog, s)
		logger.Print(s)
	}
	end := time.Now().Add(d)
	var bg sync.WaitGroup
	for time.Now().Before(end) {
		victim := ids[rand.IntN(len(ids))]
		if l := c.Leader(context.Background()); l != 0 && rand.IntN(2) == 0 {
			victim = l // the leader is where the interesting bugs are
		}
		hold := time.Duration(500+rand.IntN(2500)) * time.Millisecond
		switch kinds[rand.IntN(len(kinds))] {
		case "kill":
			record("kill -9 node %d (restart in %v)", victim, hold)
			procs[victim].kill()
			bg.Add(1)
			go func(p *proc) {
				defer bg.Done()
				time.Sleep(hold)
				p.start(logger)
			}(procs[victim])
		case "pause":
			record("pause (SIGSTOP) node %d for %v", victim, hold)
			procs[victim].signal(syscall.SIGSTOP)
			bg.Add(1)
			go func(p *proc) {
				defer bg.Done()
				time.Sleep(hold)
				p.signal(syscall.SIGCONT)
			}(procs[victim])
		case "partition":
			// Split into a random minority and majority.
			perm := rand.Perm(len(ids))
			k := 1 + rand.IntN(len(ids)/2)
			side := map[uint64]bool{}
			for _, i := range perm[:k] {
				side[ids[i]] = true
			}
			var minority []uint64
			for _, id := range ids {
				if side[id] {
					minority = append(minority, id)
				}
			}
			record("partition %v from the rest for %v", minority, hold)
			setPartition(c, ids, side)
			time.Sleep(hold)
			setPartition(c, ids, nil)
			continue
		}
		time.Sleep(time.Duration(300+rand.IntN(1200)) * time.Millisecond)
	}
	bg.Wait()
	setPartition(c, ids, nil)
	for _, id := range ids {
		procs[id].signal(syscall.SIGCONT)
		if !procs[id].up {
			procs[id].start(logger)
		}
	}
	return faultLog
}

func setPartition(c *client.Client, ids []uint64, side map[uint64]bool) {
	for _, id := range ids {
		var blocked []uint64
		for _, other := range ids {
			if side != nil && side[id] != side[other] {
				blocked = append(blocked, other)
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		_ = c.SetPartition(ctx, id, blocked)
		cancel()
	}
}
