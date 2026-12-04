// Package server runs a Raft KV node for real: wall-clock ticks, a WAL on
// disk, gRPC for peers and clients. All Raft and state-machine work happens
// on a single goroutine that owns a host.Host — the same code the
// simulator exercises.
package server

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yuvi1-1/raftkv/client"
	"github.com/yuvi1-1/raftkv/host"
	"github.com/yuvi1-1/raftkv/kv"
	pb "github.com/yuvi1-1/raftkv/proto"
	"github.com/yuvi1-1/raftkv/raft"
	"github.com/yuvi1-1/raftkv/shardkv"
	"github.com/yuvi1-1/raftkv/transport"
	"github.com/yuvi1-1/raftkv/wal"
	"google.golang.org/grpc"
)

// Config configures a server.
type Config struct {
	ID     uint64
	Listen string
	// Peers maps every node ID that may ever be a member to its address.
	Peers map[uint64]string
	// InitialMembers bootstraps a new cluster. Leave empty on a node that
	// will be added to an existing cluster with ChangeMembership.
	InitialMembers []uint64
	DataDir        string

	Tick           time.Duration
	ElectionTicks  int
	HeartbeatTicks int
	SnapshotEvery  uint64
	// MaxBatch bounds how many queued requests/messages are folded into one
	// Ready (one fsync, one AppendEntries per peer), and how many entries go
	// in one AppendEntries. 1 disables batching.
	MaxBatch       int
	MaxInflight    int
	FaultInjection bool
	Logger         *log.Logger

	// Sharded mode (Group > 0): this node belongs to Raft group Group,
	// configurations come from the Controller cluster, and Directory gives
	// every group's node addresses (gid -> node ID -> address).
	Group      uint64
	Controller map[uint64]string
	Directory  map[uint64]map[uint64]string
}

func (c *Config) defaults() {
	if c.Tick == 0 {
		c.Tick = 10 * time.Millisecond
	}
	if c.ElectionTicks == 0 {
		c.ElectionTicks = 30 // 300-600ms election timeout
	}
	if c.HeartbeatTicks == 0 {
		c.HeartbeatTicks = 5 // 50ms heartbeats
	}
	if c.SnapshotEvery == 0 {
		c.SnapshotEvery = 10000
	}
	if c.MaxBatch == 0 {
		c.MaxBatch = 256
	}
	if c.MaxInflight == 0 {
		c.MaxInflight = 64
	}
	if c.Logger == nil {
		c.Logger = log.Default()
	}
}

type clientReq struct {
	cmd  kv.Command
	done chan host.Reply
}

type adminReq struct {
	cc   raft.ConfChange
	errc chan error
}

// Server is a running node.
type Server struct {
	pb.UnimplementedKVServer

	cfg    Config
	h      *host.Host
	tr     *transport.Transport
	gs     *grpc.Server
	lis    net.Listener
	recvc  chan raft.Message
	reqc   chan *clientReq
	adminc chan adminReq
	stop   chan struct{}
	done   chan struct{}
	status atomic.Pointer[pb.StatusResponse]

	// sharded mode
	callc chan func() // work that must run on the loop goroutine
	sm    *shardkv.Machine
	drv   *shardkv.Driver
	ctrl  *client.Controller
	conns sync.Map // addr -> pb.KVClient
}

// Start opens storage, starts the gRPC server and the Raft loop.
func Start(cfg Config) (*Server, error) {
	cfg.defaults()
	fs, err := wal.NewOSFS(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	s := &Server{
		cfg:    cfg,
		recvc:  make(chan raft.Message, 16384),
		reqc:   make(chan *clientReq, 16384),
		adminc: make(chan adminReq),
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
		callc:  make(chan func(), 1024),
	}
	var sm host.StateMachine
	if cfg.Group > 0 {
		s.sm = shardkv.New(cfg.Group)
		s.drv = shardkv.NewDriver(s.sm, &realEnv{s: s})
		if s.ctrl, err = client.NewController(cfg.Controller); err != nil {
			return nil, err
		}
		sm = s.sm
	}
	s.tr = transport.New(cfg.ID, cfg.Peers, func(m raft.Message) {
		select {
		case s.recvc <- m:
		default: // overloaded: drop, Raft retransmits
		}
	})
	initial := raft.ConfState{Voters: cfg.InitialMembers}
	s.h, err = host.Open(host.Config{
		ID: cfg.ID, FS: fs, InitialConf: initial, SM: sm,
		Raft: raft.Config{
			ElectionTick: cfg.ElectionTicks, HeartbeatTick: cfg.HeartbeatTicks,
			MaxMsgEntries: cfg.MaxBatch, MaxInflight: cfg.MaxInflight,
			PreVote: true, CheckQuorum: true,
			Rand: func(n int) int { return rand.IntN(n) },
		},
		SnapshotEvery: cfg.SnapshotEvery,
		Send:          s.tr.Send,
		Reply: func(tok any, r host.Reply) {
			select {
			case tok.(*clientReq).done <- r:
			default:
			}
		},
	})
	if err != nil {
		return nil, err
	}
	s.lis, err = net.Listen("tcp", cfg.Listen)
	if err != nil {
		return nil, err
	}
	s.gs = grpc.NewServer(grpc.MaxRecvMsgSize(256 << 20))
	pb.RegisterRaftServer(s.gs, s.tr.Server())
	pb.RegisterKVServer(s.gs, s)
	s.publishStatus()
	go func() { _ = s.gs.Serve(s.lis) }()
	go s.loop()
	cfg.Logger.Printf("node %d listening on %s (term=%d commit=%d last=%d snap=%d)",
		cfg.ID, s.lis.Addr(), s.h.R.Term(), s.h.R.Committed(), s.h.R.LastIndex(), s.h.R.SnapIndex())
	return s, nil
}

// Addr is the listening address.
func (s *Server) Addr() string { return s.lis.Addr().String() }

// Stop shuts the node down cleanly.
func (s *Server) Stop() {
	close(s.stop)
	<-s.done
	s.gs.Stop()
	s.tr.Close()
}

func (s *Server) loop() {
	defer close(s.done)
	ticker := time.NewTicker(s.cfg.Tick)
	defer ticker.Stop()
	h := s.h
	lastLeader := uint64(0)
	ticks := 0
	for {
		select {
		case <-s.stop:
			_ = h.Close()
			return
		case <-ticker.C:
			h.Tick()
			if ticks++; s.drv != nil && ticks%5 == 0 {
				s.drv.Poll()
			}
		case f := <-s.callc:
			f()
		case m := <-s.recvc:
			h.Step(m)
		case r := <-s.reqc:
			h.Submit(r.cmd, r)
		case a := <-s.adminc:
			a.errc <- h.ChangeMembership(a.cc)
		}
		// Group commit: fold everything already queued into one Ready.
	drain:
		for i := 1; i < s.cfg.MaxBatch; i++ {
			select {
			case m := <-s.recvc:
				h.Step(m)
			case r := <-s.reqc:
				h.Submit(r.cmd, r)
			default:
				break drain
			}
		}
		if err := h.Process(); err != nil {
			// Losing durability is not recoverable: crash and let
			// recovery from the WAL take over.
			s.cfg.Logger.Fatalf("node %d: persistence failure: %v", s.cfg.ID, err)
		}
		if l := h.R.Lead(); l != lastLeader {
			s.cfg.Logger.Printf("node %d: leader is now %d (term %d, I am %v)", s.cfg.ID, l, h.R.Term(), h.R.State())
			lastLeader = l
		}
		s.publishStatus()
	}
}

func (s *Server) publishStatus() {
	r := s.h.R
	st := &pb.StatusResponse{
		Id: s.cfg.ID, Term: r.Term(), Leader: r.Lead(), State: r.State().String(),
		Commit: r.Committed(), Applied: r.Applied(), LastIndex: r.LastIndex(),
		SnapIndex: r.SnapIndex(), Voters: r.Conf().Voters, Keys: uint64(s.h.SM.Len()),
	}
	if s.sm != nil {
		st.Group, st.ConfigNum = s.cfg.Group, s.sm.Config().Num
		for sh := 0; sh < shardkv.NShards; sh++ {
			switch s.sm.ShardStatus(sh) {
			case shardkv.Serving:
				st.Serving = append(st.Serving, uint32(sh))
			case shardkv.Pulling:
				st.Pulling = append(st.Pulling, uint32(sh))
			}
		}
	}
	s.status.Store(st)
}

// ---------------------------------------------------------------- KV API

// Do executes one client operation.
func (s *Server) Do(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	cmd := kv.Command{ClientID: req.ClientId, Seq: req.Seq, Key: req.Key, Value: req.Value, ExpectAbsent: req.ExpectAbsent}
	switch req.Op {
	case pb.Op_PUT:
		cmd.Op = kv.OpPut
	case pb.Op_GET:
		cmd.Op = kv.OpGet
	case pb.Op_DELETE:
		cmd.Op = kv.OpDelete
	case pb.Op_CAS:
		cmd.Op = kv.OpCAS
		if !req.ExpectAbsent {
			cmd.Expected = req.Expected
			if cmd.Expected == nil {
				cmd.Expected = []byte{}
			}
		}
	default:
		return &pb.Response{Status: pb.Status_ERROR, Error: "unknown op"}, nil
	}
	if cmd.Op != kv.OpGet && req.ClientId == 0 {
		return &pb.Response{Status: pb.Status_ERROR, Error: "client_id required"}, nil
	}
	r := &clientReq{cmd: cmd, done: make(chan host.Reply, 1)}
	select {
	case s.reqc <- r:
	case <-ctx.Done():
		return &pb.Response{Status: pb.Status_RETRY}, nil
	}
	select {
	case rp := <-r.done:
		switch rp.Status {
		case host.StatusOK:
			if rp.Result.WrongGroup {
				return &pb.Response{Status: pb.Status_WRONG_GROUP}, nil
			}
			return &pb.Response{Status: pb.Status_OK, Value: rp.Result.Value, Found: rp.Result.Found, Ok: rp.Result.OK}, nil
		case host.StatusNotLeader:
			return &pb.Response{Status: pb.Status_NOT_LEADER, LeaderId: rp.Leader}, nil
		default:
			return &pb.Response{Status: pb.Status_RETRY}, nil
		}
	case <-ctx.Done():
		return &pb.Response{Status: pb.Status_RETRY}, nil
	case <-time.After(5 * time.Second):
		return &pb.Response{Status: pb.Status_RETRY}, nil
	}
}

// Status reports the node's view of the cluster.
func (s *Server) Status(context.Context, *pb.Empty) (*pb.StatusResponse, error) {
	return s.status.Load(), nil
}

// ChangeMembership proposes adding or removing one voter.
func (s *Server) ChangeMembership(ctx context.Context, req *pb.MembershipRequest) (*pb.Response, error) {
	cc := raft.ConfChange{Type: raft.ConfRemoveNode, NodeID: req.NodeId}
	if req.Add {
		cc.Type = raft.ConfAddNode
		if _, ok := s.cfg.Peers[req.NodeId]; !ok {
			return &pb.Response{Status: pb.Status_ERROR, Error: fmt.Sprintf("node %d has no address in --peers", req.NodeId)}, nil
		}
	}
	a := adminReq{cc: cc, errc: make(chan error, 1)}
	select {
	case s.adminc <- a:
	case <-ctx.Done():
		return &pb.Response{Status: pb.Status_RETRY}, nil
	}
	err := <-a.errc
	switch {
	case err == nil:
		return &pb.Response{Status: pb.Status_OK}, nil
	case errors.Is(err, raft.ErrNotLeader):
		return &pb.Response{Status: pb.Status_NOT_LEADER, LeaderId: s.status.Load().Leader}, nil
	case errors.Is(err, raft.ErrConfChangePending):
		return &pb.Response{Status: pb.Status_RETRY, Error: err.Error()}, nil
	default:
		return &pb.Response{Status: pb.Status_ERROR, Error: err.Error()}, nil
	}
}

// SetPartition blocks Raft traffic with the given peers (fault injection).
func (s *Server) SetPartition(_ context.Context, req *pb.PartitionRequest) (*pb.Empty, error) {
	if !s.cfg.FaultInjection {
		return nil, errors.New("fault injection disabled (start with --enable-fault-injection)")
	}
	s.tr.SetBlocked(req.Blocked)
	s.cfg.Logger.Printf("node %d: partition: blocked=%v", s.cfg.ID, req.Blocked)
	return &pb.Empty{}, nil
}

// ParsePeers parses "1=host:7001,2=host:7002".
func ParsePeers(s string) (map[uint64]string, error) {
	out := map[uint64]string{}
	for _, part := range splitNonEmpty(s, ',') {
		var id uint64
		eq := -1
		for i := range part {
			if part[i] == '=' {
				eq = i
				break
			}
		}
		if eq <= 0 {
			return nil, fmt.Errorf("bad peer %q (want id=host:port)", part)
		}
		if _, err := fmt.Sscanf(part[:eq], "%d", &id); err != nil || id == 0 {
			return nil, fmt.Errorf("bad peer id in %q", part)
		}
		out[id] = part[eq+1:]
	}
	return out, nil
}

// ParseIDs parses "1,2,3".
func ParseIDs(s string) ([]uint64, error) {
	var out []uint64
	for _, p := range splitNonEmpty(s, ',') {
		var id uint64
		if _, err := fmt.Sscanf(p, "%d", &id); err != nil || id == 0 {
			return nil, fmt.Errorf("bad node id %q", p)
		}
		out = append(out, id)
	}
	return out, nil
}

func splitNonEmpty(s string, sep byte) []string {
	var out []string
	start := 0
	for i := 0; i <= len(s); i++ {
		if i == len(s) || s[i] == sep {
			if i > start {
				out = append(out, s[start:i])
			}
			start = i + 1
		}
	}
	return out
}
