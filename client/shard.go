package client

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	pb "github.com/yuvi1-1/raftkv/proto"
	"github.com/yuvi1-1/raftkv/shardkv"
)

// Controller reads and writes shard configurations stored in an ordinary
// raftkv cluster: configuration N lives at key "shardcfg/N" and is created
// with compare-and-swap (expect absent), so exactly one config N can exist.
type Controller struct {
	c *Client
}

// NewController connects to the controller cluster.
func NewController(peers map[uint64]string) (*Controller, error) {
	c, err := New(peers)
	if err != nil {
		return nil, err
	}
	return &Controller{c: c}, nil
}

// Close releases connections.
func (ct *Controller) Close() { ct.c.Close() }

func cfgKey(n uint64) string { return fmt.Sprintf("shardcfg/%d", n) }

// Get returns configuration n, or found=false if it does not exist yet.
func (ct *Controller) Get(ctx context.Context, n uint64) (shardkv.Config, bool, error) {
	if n == 0 {
		return shardkv.Config{Groups: map[uint64][]uint64{}}, true, nil
	}
	v, ok, err := ct.c.Get(ctx, cfgKey(n))
	if err != nil || !ok {
		return shardkv.Config{}, false, err
	}
	c, err := shardkv.DecodeConfig(v)
	return c, err == nil, err
}

// Latest returns the newest configuration (Num 0 if none).
func (ct *Controller) Latest(ctx context.Context) (shardkv.Config, error) {
	start := uint64(0)
	if v, ok, err := ct.c.Get(ctx, "shardcfg/latest"); err != nil {
		return shardkv.Config{}, err
	} else if ok {
		_, _ = fmt.Sscanf(string(v), "%d", &start)
	}
	cur, _, err := ct.Get(ctx, start)
	if err != nil {
		return cur, err
	}
	for {
		next, ok, err := ct.Get(ctx, cur.Num+1)
		if err != nil {
			return cur, err
		}
		if !ok {
			return cur, nil
		}
		cur = next
	}
}

// Change applies f to the latest group set and publishes the rebalanced
// configuration, retrying if another admin wins the race.
func (ct *Controller) Change(ctx context.Context, f func(groups map[uint64][]uint64)) (shardkv.Config, error) {
	for {
		latest, err := ct.Latest(ctx)
		if err != nil {
			return latest, err
		}
		groups := map[uint64][]uint64{}
		for g, s := range latest.Groups {
			groups[g] = s
		}
		f(groups)
		next := shardkv.Next(latest, groups)
		swapped, _, _, err := ct.c.CAS(ctx, cfgKey(next.Num), nil, true, next.Encode())
		if err != nil {
			return next, err
		}
		if swapped {
			_ = ct.c.Put(ctx, "shardcfg/latest", []byte(fmt.Sprint(next.Num)))
			return next, nil
		}
	}
}

// ShardClient routes each key to the group owning its shard, following
// configuration changes. One session (ID, seq) spans all groups, so a
// write retried at a new owner after a move is still applied once.
type ShardClient struct {
	mu     sync.Mutex
	id     uint64
	seq    uint64
	ctrl   *Controller
	dir    map[uint64]map[uint64]string
	groups map[uint64]*Client
	cfg    shardkv.Config
}

// NewShardClient connects to the controller and knows every group's
// addresses (gid -> node ID -> address).
func NewShardClient(controller map[uint64]string, dir map[uint64]map[uint64]string) (*ShardClient, error) {
	ct, err := NewController(controller)
	if err != nil {
		return nil, err
	}
	return &ShardClient{id: rand.Uint64() | 1, ctrl: ct, dir: dir, groups: map[uint64]*Client{}}, nil
}

// Close releases connections.
func (sc *ShardClient) Close() {
	sc.ctrl.Close()
	for _, g := range sc.groups {
		g.Close()
	}
}

func (sc *ShardClient) group(gid uint64) (*Client, error) {
	if g := sc.groups[gid]; g != nil {
		return g, nil
	}
	addrs, ok := sc.dir[gid]
	if !ok {
		return nil, fmt.Errorf("no addresses for group %d", gid)
	}
	g, err := New(addrs)
	if err != nil {
		return nil, err
	}
	sc.groups[gid] = g
	return g, nil
}

// Do runs one operation with a fresh sequence number.
func (sc *ShardClient) Do(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.seq++
	req.ClientId, req.Seq = sc.id, sc.seq
	shard := shardkv.Shard(req.Key)
	for {
		gid := sc.cfg.Shards[shard]
		if gid == 0 {
			if err := sc.refresh(ctx); err != nil {
				return nil, err
			}
			if sc.cfg.Shards[shard] == 0 {
				if err := sleep(ctx, 50*time.Millisecond); err != nil {
					return nil, ErrUnknown
				}
			}
			continue
		}
		g, err := sc.group(gid)
		if err != nil {
			return nil, err
		}
		resp, err := g.DoRaw(ctx, req)
		if errors.Is(err, ErrWrongGroup) {
			// The shard moved, or the new owner is still pulling it.
			if err := sc.refresh(ctx); err != nil {
				return nil, err
			}
			if err := sleep(ctx, 20*time.Millisecond); err != nil {
				return nil, ErrUnknown
			}
			continue
		}
		return resp, err
	}
}

func (sc *ShardClient) refresh(ctx context.Context) error {
	c, err := sc.ctrl.Latest(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return ErrUnknown
		}
		return nil // transient: keep the old config and retry
	}
	sc.cfg = c
	return nil
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// Put sets key to value.
func (sc *ShardClient) Put(ctx context.Context, key string, value []byte) error {
	_, err := sc.Do(ctx, &pb.Request{Op: pb.Op_PUT, Key: key, Value: value})
	return err
}

// Get reads key (linearizable).
func (sc *ShardClient) Get(ctx context.Context, key string) ([]byte, bool, error) {
	r, err := sc.Do(ctx, &pb.Request{Op: pb.Op_GET, Key: key})
	if err != nil {
		return nil, false, err
	}
	return r.Value, r.Found, nil
}

// Delete removes key.
func (sc *ShardClient) Delete(ctx context.Context, key string) (bool, error) {
	r, err := sc.Do(ctx, &pb.Request{Op: pb.Op_DELETE, Key: key})
	if err != nil {
		return false, err
	}
	return r.Found, nil
}

// CAS is compare-and-swap (see Client.CAS).
func (sc *ShardClient) CAS(ctx context.Context, key string, expected []byte, expectAbsent bool, value []byte) (bool, []byte, bool, error) {
	r, err := sc.Do(ctx, &pb.Request{Op: pb.Op_CAS, Key: key, Expected: expected, ExpectAbsent: expectAbsent, Value: value})
	if err != nil {
		return false, nil, false, err
	}
	return r.Ok, r.Value, r.Found, nil
}
