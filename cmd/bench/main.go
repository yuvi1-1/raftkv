// Command bench measures throughput and latency of a local cluster across
// cluster sizes and batch sizes. Each configuration gets a fresh cluster of
// real processes with real disks; results go to stdout and results/bench.md.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/yuvi1-1/raftkv/client"
)

var (
	sizes    = flag.String("sizes", "3,5", "cluster sizes")
	batches  = flag.String("batches", "1,16,64,256", "server batch sizes (--batch)")
	clients  = flag.Int("clients", 64, "concurrent closed-loop clients")
	duration = flag.Duration("duration", 10*time.Second, "measurement time per configuration")
	warmup   = flag.Duration("warmup", 2*time.Second, "warm-up time per configuration")
	valSize  = flag.Int("value-size", 128, "value size in bytes")
	reads    = flag.Bool("reads", true, "also measure linearizable reads (largest batch only)")
	bin      = flag.String("bin", "./bin/raftkv", "server binary")
	out      = flag.String("out", "results/bench.md", "markdown report")
	portBase = flag.Int("port-base", 19001, "first port")
)

type row struct {
	nodes, batch       int
	workload           string
	ops                int64
	tput               float64
	p50, p99, p999, mx time.Duration
}

func main() {
	flag.Parse()
	logger := log.New(os.Stderr, "bench ", log.Lmicroseconds)
	var rows []row
	sz := ints(*sizes)
	bs := ints(*batches)
	for _, n := range sz {
		for _, b := range bs {
			rows = append(rows, run(logger, n, b, "put"))
			if *reads && b == bs[len(bs)-1] {
				rows = append(rows, run(logger, n, b, "get"))
			}
		}
	}
	var sb strings.Builder
	host, _ := os.Hostname()
	_ = host
	fmt.Fprintf(&sb, "Environment: %s/%s, %d CPUs, %s, %d closed-loop clients, %dB values, %v per run (after %v warm-up). Each configuration is a fresh cluster of separate processes on localhost with fsync'd WALs on the local SSD.\n\n",
		runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.Version(), *clients, *valSize, *duration, *warmup)
	fmt.Fprintf(&sb, "| nodes | batch | workload | ops/s | p50 | p99 | p99.9 | max |\n|---:|---:|---|---:|---:|---:|---:|---:|\n")
	for _, r := range rows {
		fmt.Fprintf(&sb, "| %d | %d | %s | %.0f | %s | %s | %s | %s |\n", r.nodes, r.batch, r.workload, r.tput,
			ms(r.p50), ms(r.p99), ms(r.p999), ms(r.mx))
	}
	fmt.Print("\n" + sb.String())
	_ = os.MkdirAll(filepath.Dir(*out), 0o755)
	_ = os.WriteFile(*out, []byte(sb.String()), 0o644)
	logger.Printf("wrote %s", *out)
}

func ms(d time.Duration) string { return fmt.Sprintf("%.2fms", float64(d.Microseconds())/1000) }

func ints(s string) []int {
	var out []int
	for _, p := range strings.Split(s, ",") {
		v, err := strconv.Atoi(strings.TrimSpace(p))
		if err != nil {
			log.Fatalf("bad int %q", p)
		}
		out = append(out, v)
	}
	return out
}

func run(logger *log.Logger, n, batch int, workload string) row {
	dir, _ := os.MkdirTemp("", "raftkv-bench-")
	defer func() { _ = os.RemoveAll(dir) }()
	peers := map[uint64]string{}
	var parts []string
	for i := 1; i <= n; i++ {
		addr := fmt.Sprintf("127.0.0.1:%d", *portBase+i-1)
		peers[uint64(i)] = addr
		parts = append(parts, fmt.Sprintf("%d=%s", i, addr))
	}
	var cmds []*exec.Cmd
	for i := 1; i <= n; i++ {
		cmd := exec.Command(*bin, "--id", fmt.Sprint(i), "--listen", peers[uint64(i)],
			"--peers", strings.Join(parts, ","), "--data", filepath.Join(dir, fmt.Sprint(i)),
			"--batch", fmt.Sprint(batch), "--snapshot-every", "50000")
		lf, _ := os.Create(filepath.Join(dir, fmt.Sprintf("node-%d.log", i)))
		cmd.Stdout, cmd.Stderr = lf, lf
		if err := cmd.Start(); err != nil {
			logger.Fatal(err)
		}
		cmds = append(cmds, cmd)
	}
	defer func() {
		for _, c := range cmds {
			_ = c.Process.Signal(syscall.SIGKILL)
			_ = c.Wait()
		}
	}()

	probe, err := client.New(peers)
	if err != nil {
		logger.Fatal(err)
	}
	defer probe.Close()
	for i := 0; probe.Leader(context.Background()) == 0; i++ {
		if i > 150 {
			logger.Fatal("no leader")
		}
		time.Sleep(100 * time.Millisecond)
	}
	val := make([]byte, *valSize)
	for i := range val {
		val[i] = byte('a' + i%26)
	}
	if workload == "get" {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		for k := 0; k < 1000; k++ {
			_ = probe.Put(ctx, fmt.Sprintf("key-%d", k), val)
		}
		cancel()
	}

	var measuring, stop atomic.Bool
	var count atomic.Int64
	lat := make([][]time.Duration, *clients)
	var wg sync.WaitGroup
	for i := 0; i < *clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c, err := client.New(peers)
			if err != nil {
				logger.Fatal(err)
			}
			defer c.Close()
			for j := 0; !stop.Load(); j++ {
				key := fmt.Sprintf("key-%d", (i*7919+j)%1000)
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				t0 := time.Now()
				var err error
				if workload == "get" {
					_, _, err = c.Get(ctx, key)
				} else {
					err = c.Put(ctx, key, val)
				}
				d := time.Since(t0)
				cancel()
				if err == nil && measuring.Load() {
					lat[i] = append(lat[i], d)
					count.Add(1)
				}
			}
		}(i)
	}
	time.Sleep(*warmup)
	measuring.Store(true)
	t0 := time.Now()
	time.Sleep(*duration)
	measuring.Store(false)
	elapsed := time.Since(t0)
	stop.Store(true)
	wg.Wait()

	var all []time.Duration
	for _, l := range lat {
		all = append(all, l...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	pct := func(p float64) time.Duration {
		if len(all) == 0 {
			return 0
		}
		return all[min(len(all)-1, int(float64(len(all))*p))]
	}
	r := row{nodes: n, batch: batch, workload: workload, ops: count.Load(),
		tput: float64(count.Load()) / elapsed.Seconds(), p50: pct(0.50), p99: pct(0.99), p999: pct(0.999)}
	if len(all) > 0 {
		r.mx = all[len(all)-1]
	}
	logger.Printf("nodes=%d batch=%d %s: %.0f ops/s p50=%s p99=%s", n, batch, workload, r.tput, ms(r.p50), ms(r.p99))
	return r
}
