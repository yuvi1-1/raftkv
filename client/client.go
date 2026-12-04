// Package client is a Go client for the Raft KV store. It finds the leader,
// follows redirects and retries with a stable (client ID, sequence number)
// so retried writes apply exactly once.
//
// A Client issues one operation at a time (it is safe for concurrent use,
// but operations are serialized). Use several Clients for concurrency.
package client

import (
	"context"
	"errors"
	"math/rand/v2"
	"sort"
	"sync"
	"time"

	pb "github.com/yuvi1-1/raftkv/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// ErrUnknown means the operation's outcome is unknown: the deadline passed
// before any server answered. A write may or may not have been applied.
var ErrUnknown = errors.New("raftkv: outcome unknown (deadline exceeded)")

// ErrWrongGroup is returned by DoRaw when the group does not serve the
// key's shard; a ShardClient refreshes its configuration and retries.
var ErrWrongGroup = errors.New("raftkv: wrong group for shard")

// Client talks to a cluster.
type Client struct {
	mu      sync.Mutex
	ids     []uint64
	kv      map[uint64]pb.KVClient
	conns   []*grpc.ClientConn
	id      uint64
	seq     uint64
	leader  uint64
	Attempt time.Duration // per-attempt timeout
}

// New connects to the given nodes (id -> address).
func New(peers map[uint64]string) (*Client, error) {
	c := &Client{kv: map[uint64]pb.KVClient{}, id: rand.Uint64() | 1, Attempt: time.Second}
	for id, addr := range peers {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			c.Close()
			return nil, err
		}
		c.conns = append(c.conns, conn)
		c.kv[id] = pb.NewKVClient(conn)
		c.ids = append(c.ids, id)
	}
	sort.Slice(c.ids, func(i, j int) bool { return c.ids[i] < c.ids[j] })
	return c, nil
}

// Close releases connections.
func (c *Client) Close() {
	for _, conn := range c.conns {
		_ = conn.Close()
	}
}

// ID is this client's session ID.
func (c *Client) ID() uint64 { return c.id }

// Do runs a request with retries until ctx expires. ClientId and Seq are
// assigned here.
func (c *Client) Do(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	req.ClientId, req.Seq = c.id, c.seq
	return c.do(ctx, req)
}

// DoRaw sends req with the ClientId and Seq already set by the caller (a
// ShardClient keeps one session across groups). It returns ErrWrongGroup
// instead of retrying when the group does not own the key's shard.
func (c *Client) DoRaw(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.do(ctx, req)
}

func (c *Client) do(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	target := c.leader
	for attempt := 0; ; attempt++ {
		if target == 0 || c.kv[target] == nil {
			target = c.ids[rand.IntN(len(c.ids))]
		}
		actx, cancel := context.WithTimeout(ctx, c.Attempt)
		resp, err := c.kv[target].Do(actx, req)
		cancel()
		if err == nil {
			switch resp.Status {
			case pb.Status_OK:
				c.leader = target
				return resp, nil
			case pb.Status_ERROR:
				return nil, errors.New(resp.Error)
			case pb.Status_WRONG_GROUP:
				c.leader = target
				return nil, ErrWrongGroup
			case pb.Status_NOT_LEADER:
				if resp.LeaderId != 0 && resp.LeaderId != target {
					target = resp.LeaderId
					continue
				}
				target = 0
			default: // RETRY
			}
		} else {
			target = 0
		}
		backoff := time.Duration(min(attempt, 6)+1) * 10 * time.Millisecond
		select {
		case <-ctx.Done():
			return nil, ErrUnknown
		case <-time.After(backoff + time.Duration(rand.Int64N(int64(10*time.Millisecond)))):
		}
	}
}

// Put sets key to value.
func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	_, err := c.Do(ctx, &pb.Request{Op: pb.Op_PUT, Key: key, Value: value})
	return err
}

// Get reads key with a linearizable (ReadIndex) read.
func (c *Client) Get(ctx context.Context, key string) (value []byte, found bool, err error) {
	r, err := c.Do(ctx, &pb.Request{Op: pb.Op_GET, Key: key})
	if err != nil {
		return nil, false, err
	}
	return r.Value, r.Found, nil
}

// Delete removes key, reporting whether it existed.
func (c *Client) Delete(ctx context.Context, key string) (bool, error) {
	r, err := c.Do(ctx, &pb.Request{Op: pb.Op_DELETE, Key: key})
	if err != nil {
		return false, err
	}
	return r.Found, nil
}

// CAS sets key to value if its current value equals expected (or, with
// expectAbsent, if the key does not exist). It returns whether it swapped
// and the value seen.
func (c *Client) CAS(ctx context.Context, key string, expected []byte, expectAbsent bool, value []byte) (swapped bool, current []byte, found bool, err error) {
	r, err := c.Do(ctx, &pb.Request{Op: pb.Op_CAS, Key: key, Expected: expected, ExpectAbsent: expectAbsent, Value: value})
	if err != nil {
		return false, nil, false, err
	}
	return r.Ok, r.Value, r.Found, nil
}

// Status queries one node.
func (c *Client) Status(ctx context.Context, id uint64) (*pb.StatusResponse, error) {
	k := c.kv[id]
	if k == nil {
		return nil, errors.New("unknown node")
	}
	return k.Status(ctx, &pb.Empty{})
}

// Leader returns the ID of a node that reports itself leader, or 0.
func (c *Client) Leader(ctx context.Context) uint64 {
	var best *pb.StatusResponse
	for _, id := range c.ids {
		actx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		st, err := c.kv[id].Status(actx, &pb.Empty{})
		cancel()
		if err == nil && st.State == "leader" && (best == nil || st.Term > best.Term) {
			best = st
		}
	}
	if best == nil {
		return 0
	}
	return best.Id
}

// ChangeMembership adds or removes a voter, retrying until accepted.
func (c *Client) ChangeMembership(ctx context.Context, add bool, node uint64) error {
	for {
		l := c.Leader(ctx)
		if l != 0 {
			actx, cancel := context.WithTimeout(ctx, 2*time.Second)
			r, err := c.kv[l].ChangeMembership(actx, &pb.MembershipRequest{Add: add, NodeId: node})
			cancel()
			if err == nil && r.Status == pb.Status_OK {
				return nil
			}
			if err == nil && r.Status == pb.Status_ERROR {
				return errors.New(r.Error)
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// SetPartition asks node id to block traffic with the given peers.
func (c *Client) SetPartition(ctx context.Context, id uint64, blocked []uint64) error {
	k := c.kv[id]
	if k == nil {
		return errors.New("unknown node")
	}
	_, err := k.SetPartition(ctx, &pb.PartitionRequest{Blocked: blocked})
	return err
}
