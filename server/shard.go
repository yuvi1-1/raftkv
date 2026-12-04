package server

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	pb "github.com/yuvi1-1/raftkv/proto"
	"github.com/yuvi1-1/raftkv/raft"
	"github.com/yuvi1-1/raftkv/shardkv"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// post runs f on the loop goroutine.
func (s *Server) post(f func()) {
	select {
	case s.callc <- f:
	case <-s.stop:
	}
}

// onLoop runs f on the loop goroutine and waits for it.
func (s *Server) onLoop(ctx context.Context, f func()) error {
	done := make(chan struct{})
	select {
	case s.callc <- func() { f(); close(done) }:
	case <-ctx.Done():
		return ctx.Err()
	case <-s.stop:
		return errors.New("stopping")
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Server) peerKV(gid uint64, servers []uint64) (pb.KVClient, error) {
	addrs := s.cfg.Directory[gid]
	if len(servers) == 0 || addrs == nil {
		return nil, fmt.Errorf("no servers for group %d", gid)
	}
	addr, ok := addrs[servers[rand.IntN(len(servers))]]
	if !ok {
		return nil, fmt.Errorf("group %d server not in --groups", gid)
	}
	if c, ok := s.conns.Load(addr); ok {
		return c.(pb.KVClient), nil
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	c := pb.NewKVClient(conn)
	s.conns.Store(addr, c)
	return c, nil
}

// realEnv implements shardkv.Env. Methods are called on the loop goroutine;
// network calls run in goroutines and post their callbacks back.
type realEnv struct{ s *Server }

func (e *realEnv) IsLeader() bool { return e.s.h.R.State() == raft.StateLeader }

func (e *realEnv) Propose(data []byte) { _ = e.s.h.ProposeInternal(data) }

func (e *realEnv) QueryConfig(num uint64, cb func(shardkv.Config, bool)) {
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		c, ok, err := e.s.ctrl.Get(ctx, num)
		e.s.post(func() { cb(c, ok && err == nil) })
	}()
}

func (e *realEnv) Fetch(gid uint64, servers []uint64, k shardkv.Key, cb func([]byte, bool)) {
	go func() {
		var data []byte
		ok := false
		if c, err := e.s.peerKV(gid, servers); err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			r, err := c.FetchShard(ctx, &pb.ShardRequest{ConfigNum: k.Num, Shard: uint32(k.Shard)})
			cancel()
			if err == nil && r.Ok {
				data, ok = r.Data, true
			}
		}
		e.s.post(func() { cb(data, ok) })
	}()
}

func (e *realEnv) Delete(gid uint64, servers []uint64, k shardkv.Key, cb func(bool)) {
	go func() {
		ok := false
		if c, err := e.s.peerKV(gid, servers); err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			r, err := c.DeleteShard(ctx, &pb.ShardRequest{ConfigNum: k.Num, Shard: uint32(k.Shard)})
			cancel()
			ok = err == nil && r.Ok
		}
		e.s.post(func() { cb(ok) })
	}()
}

// FetchShard serves a frozen shard copy to the group that now owns it.
func (s *Server) FetchShard(ctx context.Context, req *pb.ShardRequest) (*pb.ShardResponse, error) {
	if s.sm == nil {
		return nil, errors.New("not in sharded mode")
	}
	resp := &pb.ShardResponse{}
	err := s.onLoop(ctx, func() {
		resp.Data, resp.Ok = s.sm.HandleFetch(shardkv.Key{Num: req.ConfigNum, Shard: int(req.Shard)})
	})
	return resp, err
}

// DeleteShard garbage-collects a frozen copy once the new owner has it.
func (s *Server) DeleteShard(ctx context.Context, req *pb.ShardRequest) (*pb.ShardResponse, error) {
	if s.sm == nil {
		return nil, errors.New("not in sharded mode")
	}
	resp := &pb.ShardResponse{}
	err := s.onLoop(ctx, func() {
		k := shardkv.Key{Num: req.ConfigNum, Shard: int(req.Shard)}
		resp.Ok = s.sm.HandleDelete(k, s.h.R.State() == raft.StateLeader, func(d []byte) { _ = s.h.ProposeInternal(d) })
	})
	return resp, err
}

// ParseDirectory parses "1:1=h:7101,2=h:7102;2:1=h:7201,..." (gid:peers;...).
func ParseDirectory(s string) (map[uint64]map[uint64]string, error) {
	out := map[uint64]map[uint64]string{}
	for _, grp := range splitNonEmpty(s, ';') {
		colon := -1
		for i := range grp {
			if grp[i] == ':' {
				colon = i
				break
			}
		}
		var gid uint64
		if colon <= 0 {
			return nil, fmt.Errorf("bad group %q (want gid:id=addr,...)", grp)
		}
		if _, err := fmt.Sscanf(grp[:colon], "%d", &gid); err != nil || gid == 0 {
			return nil, fmt.Errorf("bad gid in %q", grp)
		}
		peers, err := ParsePeers(grp[colon+1:])
		if err != nil {
			return nil, err
		}
		out[gid] = peers
	}
	return out, nil
}
