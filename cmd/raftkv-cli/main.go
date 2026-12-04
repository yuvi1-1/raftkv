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
	"strconv"
	"time"

	"github.com/yuvi1-1/raftkv/client"
	"github.com/yuvi1-1/raftkv/server"
)

func main() {
	peers := flag.String("peers", envOr("RAFTKV_PEERS", "1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003"), "node addresses")
	timeout := flag.Duration("timeout", 10*time.Second, "overall deadline")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: raftkv-cli [--peers ...] put <k> <v> | get <k> | del <k> | cas <k> <old|-> <new> | status | add <id> | remove <id>")
		flag.PrintDefaults()
	}
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		flag.Usage()
		os.Exit(2)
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
