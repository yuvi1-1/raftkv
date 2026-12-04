// Command raftkv runs one node of the Raft KV store.
//
//	raftkv --id 1 --listen :7001 --data ./data/1 \
//	       --peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 \
//	       --members 1,2,3
//
// A node that will be added later with `raftkv-cli add <id>` is started with
// --join (no --members).
package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/yuvi1-1/raftkv/server"
)

func main() {
	id := flag.Uint64("id", 0, "node ID (>0)")
	listen := flag.String("listen", ":7001", "listen address for peers and clients")
	peers := flag.String("peers", "", "all node addresses: 1=host:port,2=host:port,...")
	members := flag.String("members", "", "initial voters for a new cluster (default: every peer)")
	join := flag.Bool("join", false, "start with no membership; wait to be added")
	data := flag.String("data", "", "data directory (default ./data/<id>)")
	tick := flag.Duration("tick", 10*time.Millisecond, "Raft tick interval")
	snapEvery := flag.Uint64("snapshot-every", 10000, "compact the log every N applied entries")
	batch := flag.Int("batch", 256, "max requests per fsync / entries per AppendEntries (1 = no batching)")
	inflight := flag.Int("inflight", 64, "max pipelined AppendEntries per follower")
	faults := flag.Bool("enable-fault-injection", false, "allow the SetPartition RPC (testing only)")
	group := flag.Uint64("group", 0, "sharded mode: this node's Raft group ID (0 = unsharded)")
	controller := flag.String("controller", "", "sharded mode: controller cluster peers 1=host:port,...")
	groups := flag.String("groups", "", "sharded mode: every group's peers \"1:1=h:p,2=h:p;2:1=h:p,...\"")
	flag.Parse()

	logger := log.New(os.Stderr, "", log.LstdFlags|log.Lmicroseconds)
	if *id == 0 {
		logger.Fatal("--id is required")
	}
	pm, err := server.ParsePeers(*peers)
	if err != nil {
		logger.Fatal(err)
	}
	if _, ok := pm[*id]; !ok {
		logger.Fatalf("--peers must include this node (%d)", *id)
	}
	var initial []uint64
	switch {
	case *join:
	case *members != "":
		if initial, err = server.ParseIDs(*members); err != nil {
			logger.Fatal(err)
		}
	default:
		for pid := range pm {
			initial = append(initial, pid)
		}
	}
	if *data == "" {
		*data = "./data/" + flag.Lookup("id").Value.String()
	}
	var ctrl map[uint64]string
	var dir map[uint64]map[uint64]string
	if *group > 0 {
		if ctrl, err = server.ParsePeers(*controller); err != nil || len(ctrl) == 0 {
			logger.Fatalf("--group needs --controller: %v", err)
		}
		if dir, err = server.ParseDirectory(*groups); err != nil {
			logger.Fatal(err)
		}
	}
	s, err := server.Start(server.Config{
		Group: *group, Controller: ctrl, Directory: dir,
		ID: *id, Listen: *listen, Peers: pm, InitialMembers: initial, DataDir: *data,
		Tick: *tick, SnapshotEvery: *snapEvery, MaxBatch: *batch, MaxInflight: *inflight,
		FaultInjection: *faults, Logger: logger,
	})
	if err != nil {
		logger.Fatal(err)
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	logger.Printf("node %d shutting down", *id)
	s.Stop()
}
