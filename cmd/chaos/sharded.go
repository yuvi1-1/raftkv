package main

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/yuvi1-1/raftkv/client"
	"github.com/yuvi1-1/raftkv/lin"
)

// runSharded: a 3-node controller cluster plus N groups of 3 nodes, all
// real processes. Faults: kill -9, SIGSTOP, partitions inside any group
// (controller included) and "reshard" — a group joins or leaves, so shards
// move between groups while clients keep writing. The history is checked
// with Porcupine.
func runSharded(logger *log.Logger) {
	dir := *dataDir
	if dir == "" {
		dir, _ = os.MkdirTemp("", "raftkv-shard-chaos-")
	}
	addr := func(g, i int) string { return fmt.Sprintf("127.0.0.1:%d", *portBase+100*g+i) }
	peerStr := func(g int) (string, map[uint64]string) {
		m := map[uint64]string{}
		var parts []string
		for i := 1; i <= 3; i++ {
			m[uint64(i)] = addr(g, i)
			parts = append(parts, fmt.Sprintf("%d=%s", i, addr(g, i)))
		}
		return strings.Join(parts, ","), m
	}
	ctrlStr, ctrlPeers := peerStr(0)
	dirMap := map[uint64]map[uint64]string{}
	var dirParts []string
	for g := 1; g <= *nGroups; g++ {
		ps, pm := peerStr(g)
		dirMap[uint64(g)] = pm
		dirParts = append(dirParts, fmt.Sprintf("%d:%s", g, ps))
	}
	dirStr := strings.Join(dirParts, ";")

	// procs[g][i]: g=0 is the controller.
	procs := map[int]map[uint64]*proc{}
	admin := map[int]*client.Client{}
	for g := 0; g <= *nGroups; g++ {
		ps, pm := peerStr(g)
		procs[g] = map[uint64]*proc{}
		for i := 1; i <= 3; i++ {
			lf, err := os.Create(filepath.Join(dir, fmt.Sprintf("g%d-n%d.log", g, i)))
			if err != nil {
				logger.Fatal(err)
			}
			args := []string{"--id", fmt.Sprint(i), "--listen", addr(g, i), "--peers", ps,
				"--data", filepath.Join(dir, fmt.Sprintf("g%d", g), fmt.Sprint(i)),
				"--snapshot-every", "2000", "--enable-fault-injection"}
			if g > 0 {
				args = append(args, "--group", fmt.Sprint(g), "--controller", ctrlStr, "--groups", dirStr)
			}
			p := &proc{id: uint64(i), log: lf, args: args}
			p.start(logger)
			procs[g][uint64(i)] = p
		}
		c, err := client.New(pm)
		if err != nil {
			logger.Fatal(err)
		}
		admin[g] = c
	}
	defer func() {
		for _, ps := range procs {
			for _, p := range ps {
				p.kill()
			}
		}
	}()
	logger.Printf("controller + %d groups started; data and logs in %s", *nGroups, dir)
	for g := 0; g <= *nGroups; g++ {
		waitLeader(logger, admin[g])
	}

	ctrl, err := client.NewController(ctrlPeers)
	if err != nil {
		logger.Fatal(err)
	}
	members := map[uint64]bool{}
	reshard := func(join bool, gid uint64) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		c, err := ctrl.Change(ctx, func(g map[uint64][]uint64) {
			if join {
				g[gid] = []uint64{1, 2, 3}
			} else {
				delete(g, gid)
			}
		})
		if err != nil {
			logger.Printf("reshard failed: %v", err)
			return
		}
		members[gid] = join
		if !join {
			delete(members, gid)
		}
		logger.Printf("config %d: %v", c.Num, c.Shards)
	}
	for g := 1; g < max(2, *nGroups); g++ {
		reshard(true, uint64(g))
	}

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
			sc, err := client.NewShardClient(ctrlPeers, dirMap)
			if err != nil {
				logger.Fatal(err)
			}
			defer sc.Close()
			worker(idx, sc, hist, now, &stopWork, &ok, &unknown, &failed)
		}(i)
	}

	counts := map[string]int{}
	end := time.Now().Add(*duration)
	var bg sync.WaitGroup
	for time.Now().Before(end) {
		g := rand.IntN(*nGroups + 1)
		ids := []uint64{1, 2, 3}
		victim := ids[rand.IntN(3)]
		if l := admin[g].Leader(context.Background()); l != 0 && rand.IntN(2) == 0 {
			victim = l
		}
		name := fmt.Sprintf("g%d", g)
		if g == 0 {
			name = "controller"
		}
		hold := time.Duration(500+rand.IntN(2000)) * time.Millisecond
		switch []string{"kill", "pause", "partition", "reshard", "reshard"}[rand.IntN(5)] {
		case "kill":
			counts["kill"]++
			logger.Printf("kill -9 %s/n%d for %v", name, victim, hold)
			p := procs[g][victim]
			p.kill()
			bg.Add(1)
			go func() { defer bg.Done(); time.Sleep(hold); p.start(logger) }()
		case "pause":
			counts["pause"]++
			logger.Printf("SIGSTOP %s/n%d for %v", name, victim, hold)
			p := procs[g][victim]
			p.signal(syscall.SIGSTOP)
			bg.Add(1)
			go func() { defer bg.Done(); time.Sleep(hold); p.signal(syscall.SIGCONT) }()
		case "partition":
			counts["partition"]++
			logger.Printf("partition %s/n%d from its group for %v", name, victim, hold)
			setPartition(admin[g], ids, map[uint64]bool{victim: true})
			time.Sleep(hold)
			setPartition(admin[g], ids, nil)
		case "reshard":
			var in, out []uint64
			for gid := uint64(1); gid <= uint64(*nGroups); gid++ {
				if members[gid] {
					in = append(in, gid)
				} else {
					out = append(out, gid)
				}
			}
			sort.Slice(in, func(i, j int) bool { return in[i] < in[j] })
			if len(out) > 0 && (len(in) == 1 || rand.IntN(2) == 0) {
				counts["join"]++
				gid := out[rand.IntN(len(out))]
				logger.Printf("reshard: group %d joins", gid)
				reshard(true, gid)
			} else if len(in) > 1 {
				counts["leave"]++
				gid := in[rand.IntN(len(in))]
				logger.Printf("reshard: group %d leaves", gid)
				reshard(false, gid)
			}
		}
		time.Sleep(time.Duration(300+rand.IntN(900)) * time.Millisecond)
	}
	bg.Wait()
	for g := 0; g <= *nGroups; g++ {
		setPartition(admin[g], []uint64{1, 2, 3}, nil)
		for _, p := range procs[g] {
			p.signal(syscall.SIGCONT)
			if !p.up {
				p.start(logger)
			}
		}
	}
	logger.Printf("faults stopped; waiting for every group to reach the latest config")
	settled := waitSettled(logger, ctrl, admin)
	time.Sleep(2 * time.Second)
	stopWork.Store(true)
	wg.Wait()
	elapsed := time.Since(start)

	logger.Printf("checking %d operations with Porcupine...", hist.Len())
	_ = os.MkdirAll(*outDir, 0o755)
	vizPath := filepath.Join(*outDir, fmt.Sprintf("sharded-history-%d.html", time.Now().Unix()))
	f, _ := os.Create(vizPath)
	res := hist.Check(5*time.Minute, f)
	_ = f.Close()
	if res != porcupine.Illegal {
		_ = os.Remove(vizPath)
	}
	latest, _ := ctrl.Latest(context.Background())
	fmt.Printf("\n=== sharded chaos summary ===\n")
	fmt.Printf("controller=3 nodes, groups=%d×3 nodes, clients=%d, duration=%v\n", *nGroups, *clients, elapsed.Round(time.Second))
	fmt.Printf("ops ok=%d unknown(timeout)=%d errors=%d  (%.0f ok ops/s)\n", ok.Load(), unknown.Load(), failed.Load(), float64(ok.Load())/elapsed.Seconds())
	fmt.Printf("faults injected: %v; configurations published: %d\n", counts, latest.Num)
	fmt.Printf("all groups settled on latest config: %v\n", settled)
	fmt.Printf("linearizability: %s\n", res)
	if res == porcupine.Illegal {
		fmt.Printf("visualization: %s\n", vizPath)
		os.Exit(1)
	}
	if !settled {
		os.Exit(4)
	}
}

func waitSettled(logger *log.Logger, ctrl *client.Controller, admin map[int]*client.Client) bool {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		latest, err := ctrl.Latest(ctx)
		cancel()
		all := err == nil
		for g := 1; all && g < len(admin); g++ {
			l := admin[g].Leader(context.Background())
			if l == 0 {
				all = false
				break
			}
			st, err := admin[g].Status(context.Background(), l)
			if err != nil || st.ConfigNum != latest.Num || len(st.Pulling) > 0 {
				all = false
			}
		}
		if all {
			logger.Printf("all groups on config %d with no shards pulling", latest.Num)
			return true
		}
		time.Sleep(200 * time.Millisecond)
	}
	return false
}
