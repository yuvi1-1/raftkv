// Package transport carries Raft messages between servers over gRPC.
//
// Each peer gets a bounded queue drained by its own goroutine that sends
// batches with a unary RPC. A slow or dead peer never blocks the Raft loop:
// when its queue is full, messages are dropped, which Raft tolerates.
package transport

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/yuvi1-1/raftkv/proto"
	"github.com/yuvi1-1/raftkv/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	queueSize = 8192
	maxBatch  = 512
)

// Transport sends and receives Raft messages.
type Transport struct {
	id      uint64
	peers   map[uint64]string
	recv    func(raft.Message)
	blocked atomic.Pointer[map[uint64]bool]

	mu     sync.Mutex
	queues map[uint64]chan raft.Message
	conns  []*grpc.ClientConn
	stop   chan struct{}
	wg     sync.WaitGroup

	Dropped atomic.Int64
}

// New creates a transport for node id. peers maps every node ID that may
// ever be a member to its address. recv is called for each inbound message.
func New(id uint64, peers map[uint64]string, recv func(raft.Message)) *Transport {
	t := &Transport{id: id, peers: peers, recv: recv, queues: map[uint64]chan raft.Message{}, stop: make(chan struct{})}
	empty := map[uint64]bool{}
	t.blocked.Store(&empty)
	return t
}

// SetBlocked simulates a network partition: messages to or from these
// peers are dropped. Used only by fault injection.
func (t *Transport) SetBlocked(ids []uint64) {
	m := map[uint64]bool{}
	for _, id := range ids {
		m[id] = true
	}
	t.blocked.Store(&m)
}

func (t *Transport) isBlocked(id uint64) bool { return (*t.blocked.Load())[id] }

// Send enqueues messages; it never blocks.
func (t *Transport) Send(msgs []raft.Message) {
	for _, m := range msgs {
		if t.isBlocked(m.To) {
			continue
		}
		q := t.queue(m.To)
		if q == nil {
			continue
		}
		select {
		case q <- m:
		default:
			t.Dropped.Add(1)
		}
	}
}

func (t *Transport) queue(to uint64) chan raft.Message {
	t.mu.Lock()
	defer t.mu.Unlock()
	if q, ok := t.queues[to]; ok {
		return q
	}
	addr, ok := t.peers[to]
	if !ok {
		return nil
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil
	}
	q := make(chan raft.Message, queueSize)
	t.queues[to] = q
	t.conns = append(t.conns, conn)
	t.wg.Add(1)
	go t.peerLoop(pb.NewRaftClient(conn), q)
	return q
}

func (t *Transport) peerLoop(c pb.RaftClient, q chan raft.Message) {
	defer t.wg.Done()
	batch := &pb.MessageBatch{}
	for {
		select {
		case <-t.stop:
			return
		case m := <-q:
			batch.Msgs = append(batch.Msgs[:0], raft.EncodeMessage(m))
		drain:
			for len(batch.Msgs) < maxBatch {
				select {
				case m := <-q:
					batch.Msgs = append(batch.Msgs, raft.EncodeMessage(m))
				default:
					break drain
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, err := c.Send(ctx, batch)
			cancel()
			if err != nil {
				t.Dropped.Add(int64(len(batch.Msgs)))
				// Back off briefly so a dead peer does not spin the CPU.
				select {
				case <-t.stop:
					return
				case <-time.After(50 * time.Millisecond):
				}
			}
		}
	}
}

type rpcServer struct {
	pb.UnimplementedRaftServer
	t *Transport
}

// Server returns the gRPC service that receives peer messages.
func (t *Transport) Server() pb.RaftServer { return &rpcServer{t: t} }

func (s *rpcServer) Send(_ context.Context, b *pb.MessageBatch) (*pb.Empty, error) {
	t := s.t
	for _, raw := range b.Msgs {
		m, err := raft.DecodeMessage(raw)
		if err != nil || m.To != t.id || t.isBlocked(m.From) {
			continue
		}
		t.recv(m)
	}
	return &pb.Empty{}, nil
}

// Close stops all peer goroutines.
func (t *Transport) Close() {
	close(t.stop)
	t.wg.Wait()
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, c := range t.conns {
		_ = c.Close()
	}
}
