// Command raftkv-cli talks to a Raft KV cluster.
//
//	raftkv-cli --peers 1=127.0.0.1:7001,... put k v
//	raftkv-cli get k | del k | cas k old new | status | add <id> | remove <id>
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"sort"
	"strconv"
	"time"

	"github.com/yuvi1-1/raftkv/client"
	"github.com/yuvi1-1/raftkv/server"
	"github.com/yuvi1-1/raftkv/shardkv"
)

func main() {
	peers := flag.String("peers", envOr("RAFTKV_PEERS", "1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003"), "node addresses")
	timeout := flag.Duration("timeout", 10*time.Second, "overall deadline")
	controller := flag.String("controller", os.Getenv("RAFTKV_CONTROLLER"), "sharded mode: controller cluster peers")
	groups := flag.String("groups", os.Getenv("RAFTKV_GROUPS"), "sharded mode: \"gid:id=addr,...;gid:...\"")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: raftkv-cli [--peers ...] put <k> <v> | get <k> | del <k> | cas <k> <old|-> <new> | status | add <id> | remove <id>")
		fmt.Fprintln(os.Stderr, "       raftkv-cli --controller ... --groups ... put|get|del|cas ... | shard show | shard join <gid> | shard leave <gid>")
		flag.PrintDefaults()
	}
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		flag.Usage()
		os.Exit(2)
	}
	if *controller != "" {
		sharded(args, *controller, *groups, *timeout)
		return
	}
	pm, err := server.ParsePeers(*peers)
	if err != nil {
		fail(err)
	}
	c, err := client.New(pm)
	if err != nil {
		fail(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	need := func(n int) {
		if len(args) != n {
			flag.Usage()
			os.Exit(2)
		}
	}
	switch args[0] {
	case "put":
		need(3)
		if err := c.Put(ctx, args[1], []byte(args[2])); err != nil {
			fail(err)
		}
		fmt.Println("OK")
	case "get":
		need(2)
		v, ok, err := c.Get(ctx, args[1])
		if err != nil {
			fail(err)
		}
		if !ok {
			fmt.Println("(not found)")
			os.Exit(1)
		}
		fmt.Println(string(v))
	case "del":
		need(2)
		ok, err := c.Delete(ctx, args[1])
		if err != nil {
			fail(err)
		}
		fmt.Println(map[bool]string{true: "deleted", false: "(not found)"}[ok])
	case "cas":
		need(4)
		absent := args[2] == "-"
		swapped, cur, found, err := c.CAS(ctx, args[1], []byte(args[2]), absent, []byte(args[3]))
		if err != nil {
			fail(err)
		}
		if swapped {
			fmt.Println("swapped")
		} else if found {
			fmt.Printf("not swapped (current=%q)\n", cur)
		} else {
			fmt.Println("not swapped (key absent)")
		}
	case "status":
		for id := uint64(1); id <= 64; id++ {
			if _, ok := pm[id]; !ok {
				continue
			}
			sctx, sc := context.WithTimeout(ctx, 500*time.Millisecond)
			st, err := c.Status(sctx, id)
			sc()
			if err != nil {
				fmt.Printf("node %d  %-21s DOWN (%v)\n", id, pm[id], err)
				continue
			}
			fmt.Printf("node %d  %-21s %-13s term=%-4d leader=%d commit=%-7d applied=%-7d last=%-7d snap=%-7d keys=%-6d voters=%v\n",
				id, pm[id], st.State, st.Term, st.Leader, st.Commit, st.Applied, st.LastIndex, st.SnapIndex, st.Keys, st.Voters)
		}
	case "add", "remove":
		need(2)
		id, err := strconv.ParseUint(args[1], 10, 64)
		if err != nil {
			fail(err)
		}
		if err := c.ChangeMembership(ctx, args[0] == "add", id); err != nil {
			fail(err)
		}
		fmt.Println("proposed; run `status` to watch it commit")
	default:
		flag.Usage()
		os.Exit(2)
	}
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}

// sharded handles commands against a sharded deployment.
func sharded(args []string, controller, groups string, timeout time.Duration) {
	ctrlPeers, err := server.ParsePeers(controller)
	if err != nil {
		fail(err)
	}
	dir, err := server.ParseDirectory(groups)
	if err != nil {
		fail(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if args[0] == "status" {
		gids := make([]uint64, 0, len(dir))
		for g := range dir {
			gids = append(gids, g)
		}
		sort.Slice(gids, func(i, j int) bool { return gids[i] < gids[j] })
		for _, g := range gids {
			c, err := client.New(dir[g])
			if err != nil {
				fail(err)
			}
			for id := uint64(1); id <= 64; id++ {
				if _, ok := dir[g][id]; !ok {
					continue
				}
				sctx, sc := context.WithTimeout(ctx, 500*time.Millisecond)
				st, err := c.Status(sctx, id)
				sc()
				if err != nil {
					fmt.Printf("group %d node %d  DOWN\n", g, id)
					continue
				}
				fmt.Printf("group %d node %d  %-9s term=%-3d config=%-3d serving=%v pulling=%v keys=%d\n",
					g, id, st.State, st.Term, st.ConfigNum, st.Serving, st.Pulling, st.Keys)
			}
			c.Close()
		}
		return
	}
	if args[0] == "shard" {
		if len(args) < 2 {
			flag.Usage()
			os.Exit(2)
		}
		ct, err := client.NewController(ctrlPeers)
		if err != nil {
			fail(err)
		}
		defer ct.Close()
		switch args[1] {
		case "show":
			c, err := ct.Latest(ctx)
			if err != nil {
				fail(err)
			}
			fmt.Printf("config %d\n", c.Num)
			for _, g := range c.GIDs() {
				var owned []int
				for s, og := range c.Shards {
					if og == g {
						owned = append(owned, s)
					}
				}
				fmt.Printf("  group %d servers=%v shards=%v\n", g, c.Groups[g], owned)
			}
		case "join", "leave":
			if len(args) != 3 {
				flag.Usage()
				os.Exit(2)
			}
			gid, err := strconv.ParseUint(args[2], 10, 64)
			if err != nil {
				fail(err)
			}
			c, err := ct.Change(ctx, func(g map[uint64][]uint64) {
				if args[1] == "leave" {
					delete(g, gid)
					return
				}
				var ids []uint64
				for id := range dir[gid] {
					ids = append(ids, id)
				}
				sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
				g[gid] = ids
			})
			if err != nil {
				fail(err)
			}
			fmt.Printf("published config %d: %v\n", c.Num, c.Shards)
		default:
			flag.Usage()
			os.Exit(2)
		}
		return
	}
	sc, err := client.NewShardClient(ctrlPeers, dir)
	if err != nil {
		fail(err)
	}
	defer sc.Close()
	switch {
	case args[0] == "put" && len(args) == 3:
		if err := sc.Put(ctx, args[1], []byte(args[2])); err != nil {
			fail(err)
		}
		fmt.Printf("OK (shard %d)\n", shardkv.Shard(args[1]))
	case args[0] == "get" && len(args) == 2:
		v, ok, err := sc.Get(ctx, args[1])
		if err != nil {
			fail(err)
		}
		if !ok {
			fmt.Println("(not found)")
			os.Exit(1)
		}
		fmt.Println(string(v))
	case args[0] == "del" && len(args) == 2:
		ok, err := sc.Delete(ctx, args[1])
		if err != nil {
			fail(err)
		}
		fmt.Println(map[bool]string{true: "deleted", false: "(not found)"}[ok])
	case args[0] == "cas" && len(args) == 4:
		swapped, cur, found, err := sc.CAS(ctx, args[1], []byte(args[2]), args[2] == "-", []byte(args[3]))
		if err != nil {
			fail(err)
		}
		fmt.Println(map[bool]string{true: "swapped", false: fmt.Sprintf("not swapped (found=%v current=%q)", found, cur)}[swapped])
	default:
		flag.Usage()
		os.Exit(2)
	}
}
