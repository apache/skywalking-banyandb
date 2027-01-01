// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package pub

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/data"
	clusterv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/cluster/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

type scanHandler func(req *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error

type scanServer struct {
	clusterv1.UnimplementedServiceServer
	handler scanHandler
}

func (s *scanServer) Scan(req *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
	return s.handler(req, stream)
}

func (s *scanServer) HealthCheck(context.Context, *clusterv1.HealthCheckRequest) (*clusterv1.HealthCheckResponse, error) {
	return &clusterv1.HealthCheckResponse{}, nil
}

// startScanServer serves handler and returns its address and a hard stop.
func startScanServer(t *testing.T, handler scanHandler) (string, func()) {
	t.Helper()
	srv := grpc.NewServer()
	clusterv1.RegisterServiceServer(srv, &scanServer{handler: handler})
	grpc_health_v1.RegisterHealthServer(srv, health.NewServer())
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = srv.Serve(lis) }()
	var once sync.Once
	stop := func() { once.Do(srv.Stop) }
	t.Cleanup(stop)
	return lis.Addr().String(), stop
}

func chunk(t *testing.T, seq uint32, traceID string, last bool) *clusterv1.ScanResponse {
	t.Helper()
	body, err := proto.Marshal(&tracev1.InternalQueryResponse{InternalTraces: []*tracev1.InternalTrace{{TraceId: traceID}}})
	require.NoError(t, err)
	return &clusterv1.ScanResponse{Seq: seq, Body: body, Last: last}
}

func traceIDOf(t *testing.T, m bus.Message) string {
	t.Helper()
	resp, ok := m.Data().(*tracev1.InternalQueryResponse)
	require.True(t, ok, "unexpected chunk type %T", m.Data())
	require.Len(t, resp.InternalTraces, 1)
	return resp.InternalTraces[0].TraceId
}

func newScatterPub(t *testing.T, nodes map[string]string) *pub {
	t.Helper()
	p := newPub()
	t.Cleanup(p.GracefulStop)
	for name, addr := range nodes {
		p.OnAddOrUpdate(getDataNode(name, addr))
	}
	return p
}

func scatterOne(ctx context.Context, t *testing.T, p *pub, opts queue.ScatterOptions) queue.NodeStream {
	t.Helper()
	streams, err := p.Scatter(ctx, data.TopicTraceQuery, bus.NewMessage(7, &tracev1.QueryRequest{}), opts)
	require.NoError(t, err)
	require.Len(t, streams, 1)
	t.Cleanup(streams[0].Close)
	return streams[0]
}

func TestScatterDeliversChunksInOrderThenEOF(t *testing.T) {
	var gotReq *clusterv1.ScanRequest
	addr, _ := startScanServer(t, func(req *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
		gotReq = req
		for i, id := range []string{"t1", "t2", "t3"} {
			if err := stream.Send(chunk(t, uint32(i+1), id, false)); err != nil {
				return err
			}
		}
		// The last chunk may carry an empty body.
		return stream.Send(&clusterv1.ScanResponse{Seq: 4, Last: true})
	})
	p := newScatterPub(t, map[string]string{"n1": addr})
	ns := scatterOne(context.Background(), t, p, queue.ScatterOptions{MaxChunkBytes: 4096, MaxChunkRows: 16})
	assert.Equal(t, "n1", ns.Node())
	for _, want := range []string{"t1", "t2", "t3"} {
		m, err := ns.Next(context.Background())
		require.NoError(t, err)
		assert.Equal(t, want, traceIDOf(t, m))
		assert.Equal(t, "n1", m.Node())
	}
	_, err := ns.Next(context.Background())
	assert.ErrorIs(t, err, io.EOF)
	_, err = ns.Next(context.Background())
	assert.ErrorIs(t, err, io.EOF)
	require.NotNil(t, gotReq)
	assert.Equal(t, data.TopicTraceQuery.String(), gotReq.Topic)
	assert.EqualValues(t, 7, gotReq.MessageId)
	assert.EqualValues(t, 4096, gotReq.MaxChunkBytes)
	assert.EqualValues(t, 16, gotReq.MaxChunkRows)
	assert.NotNil(t, gotReq.VersionInfo)
}

func TestScatterLastChunkWithBodyIsDeliveredBeforeEOF(t *testing.T) {
	addr, _ := startScanServer(t, func(_ *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
		return stream.Send(chunk(t, 1, "only", true))
	})
	p := newScatterPub(t, map[string]string{"n1": addr})
	ns := scatterOne(context.Background(), t, p, queue.ScatterOptions{})
	m, err := ns.Next(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "only", traceIDOf(t, m))
	_, err = ns.Next(context.Background())
	assert.ErrorIs(t, err, io.EOF)
}

func TestScatterHeartbeatsKeepASlowStreamAlive(t *testing.T) {
	const idle = 300 * time.Millisecond
	release := make(chan struct{})
	addr, _ := startScanServer(t, func(_ *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
		// Heartbeat well within the idle timeout until released, so that the silence
		// before the first chunk outlives the idle timeout several times over.
		ticker := time.NewTicker(idle / 6)
		defer ticker.Stop()
		beats := 0
		for beats < 20 {
			select {
			case <-ticker.C:
				if err := stream.Send(&clusterv1.ScanResponse{}); err != nil {
					return err
				}
				beats++
			case <-stream.Context().Done():
				return stream.Context().Err()
			}
		}
		close(release)
		return stream.Send(chunk(t, 1, "late", true))
	})
	p := newScatterPub(t, map[string]string{"n1": addr})
	ns := scatterOne(context.Background(), t, p, queue.ScatterOptions{IdleTimeout: idle})
	m, err := ns.Next(context.Background())
	require.NoError(t, err, "heartbeats must keep the stream alive")
	assert.Equal(t, "late", traceIDOf(t, m), "heartbeats are not delivered to Next")
	select {
	case <-release:
	default:
		t.Fatal("the chunk arrived before the heartbeats finished")
	}
	_, err = ns.Next(context.Background())
	assert.ErrorIs(t, err, io.EOF)
}

func TestScatterIdleTimeoutFiresOnASilentNode(t *testing.T) {
	serverCtxDone := make(chan struct{})
	addr, _ := startScanServer(t, func(_ *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
		<-stream.Context().Done()
		close(serverCtxDone)
		return stream.Context().Err()
	})
	p := newScatterPub(t, map[string]string{"n1": addr})
	ns := scatterOne(context.Background(), t, p, queue.ScatterOptions{IdleTimeout: 150 * time.Millisecond})
	_, err := ns.Next(context.Background())
	require.Error(t, err)
	assert.ErrorIs(t, err, queue.ErrScanIdleTimeout)
	assert.NotErrorIs(t, err, io.EOF)
	<-serverCtxDone // the failed stream is canceled on the node too
}

func TestScatterTransportErrorIsNotEOF(t *testing.T) {
	addr, _ := startScanServer(t, func(_ *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
		if err := stream.Send(chunk(t, 1, "t1", false)); err != nil {
			return err
		}
		return status.Error(codes.Internal, "disk on fire")
	})
	p := newScatterPub(t, map[string]string{"n1": addr})
	ns := scatterOne(context.Background(), t, p, queue.ScatterOptions{})
	m, err := ns.Next(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "t1", traceIDOf(t, m))
	_, err = ns.Next(context.Background())
	require.Error(t, err)
	assert.NotErrorIs(t, err, io.EOF)
	assert.Contains(t, err.Error(), "disk on fire")
	_, err2 := ns.Next(context.Background())
	assert.Equal(t, err.Error(), err2.Error(), "the terminal error is sticky")
}

func TestScatterServerEndingWithoutLastChunkIsNotEOF(t *testing.T) {
	addr, _ := startScanServer(t, func(_ *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
		return stream.Send(chunk(t, 1, "t1", false))
	})
	p := newScatterPub(t, map[string]string{"n1": addr})
	ns := scatterOne(context.Background(), t, p, queue.ScatterOptions{})
	_, err := ns.Next(context.Background())
	require.NoError(t, err)
	_, err = ns.Next(context.Background())
	require.Error(t, err)
	assert.NotErrorIs(t, err, io.EOF)
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestScatterErrorChunkIsTerminal(t *testing.T) {
	addr, _ := startScanServer(t, func(_ *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
		return stream.Send(&clusterv1.ScanResponse{Error: "scan failed"})
	})
	p := newScatterPub(t, map[string]string{"n1": addr})
	ns := scatterOne(context.Background(), t, p, queue.ScatterOptions{})
	_, err := ns.Next(context.Background())
	require.Error(t, err)
	assert.NotErrorIs(t, err, io.EOF)
	assert.Contains(t, err.Error(), "scan failed")
}

func TestScatterCallerCancellationReachesTheNode(t *testing.T) {
	serverCtxDone := make(chan struct{})
	started := make(chan struct{})
	addr, _ := startScanServer(t, func(_ *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
		close(started)
		<-stream.Context().Done()
		close(serverCtxDone)
		return stream.Context().Err()
	})
	p := newScatterPub(t, map[string]string{"n1": addr})
	ctx, cancel := context.WithCancel(context.Background())
	ns := scatterOne(ctx, t, p, queue.ScatterOptions{})
	<-started
	cancel()
	<-serverCtxDone
	_, err := ns.Next(context.Background())
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
	assert.NotErrorIs(t, err, io.EOF)
}

func TestScatterCloseCancelsTheNodeScan(t *testing.T) {
	serverCtxDone := make(chan struct{})
	started := make(chan struct{})
	addr, _ := startScanServer(t, func(_ *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
		close(started)
		<-stream.Context().Done()
		close(serverCtxDone)
		return stream.Context().Err()
	})
	p := newScatterPub(t, map[string]string{"n1": addr})
	ns := scatterOne(context.Background(), t, p, queue.ScatterOptions{})
	<-started
	ns.Close()
	<-serverCtxDone
	_, err := ns.Next(context.Background())
	assert.ErrorIs(t, err, queue.ErrStreamClosed)
	ns.Close() // idempotent
}

func TestScatterPrefetchBoundsBufferedChunks(t *testing.T) {
	const prefetch = 2
	const total = 12
	addr, _ := startScanServer(t, func(_ *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
		for i := 0; i < total; i++ {
			if err := stream.Send(chunk(t, uint32(i+1), string(rune('a'+i)), i == total-1)); err != nil {
				return err
			}
		}
		return nil
	})
	p := newScatterPub(t, map[string]string{"n1": addr})
	ns := scatterOne(context.Background(), t, p, queue.ScatterOptions{Prefetch: prefetch}).(*nodeStream)
	// The receive goroutine fills the buffer, then holds one more chunk in hand and blocks.
	require.Eventually(t, func() bool { return len(ns.ch) == prefetch }, 5*time.Second, 5*time.Millisecond)
	require.Never(t, func() bool { return len(ns.ch) > prefetch }, 100*time.Millisecond, 10*time.Millisecond)
	for i := 0; i < total; i++ {
		m, err := ns.Next(context.Background())
		require.NoError(t, err)
		assert.Equal(t, string(rune('a'+i)), traceIDOf(t, m))
	}
	_, err := ns.Next(context.Background())
	assert.ErrorIs(t, err, io.EOF)
}

func TestScatterIdleClockPausesWhileTheConsumerLags(t *testing.T) {
	const idle = 200 * time.Millisecond
	addr, _ := startScanServer(t, func(_ *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
		for i := 0; i < 5; i++ {
			if err := stream.Send(chunk(t, uint32(i+1), string(rune('a'+i)), i == 4)); err != nil {
				return err
			}
		}
		return nil
	})
	p := newScatterPub(t, map[string]string{"n1": addr})
	ns := scatterOne(context.Background(), t, p, queue.ScatterOptions{Prefetch: 1, IdleTimeout: idle}).(*nodeStream)
	require.Eventually(t, func() bool { return len(ns.ch) == 1 }, 5*time.Second, 5*time.Millisecond)
	// Stay away for longer than the idle timeout: the node is not silent, we are slow.
	time.Sleep(3 * idle)
	for i := 0; i < 5; i++ {
		m, err := ns.Next(context.Background())
		require.NoError(t, err)
		assert.Equal(t, string(rune('a'+i)), traceIDOf(t, m))
	}
	_, err := ns.Next(context.Background())
	assert.ErrorIs(t, err, io.EOF)
}

func TestScatterPartialOpenFailureClosesOpenedStreams(t *testing.T) {
	firstCtxDone := make(chan struct{})
	started := make(chan struct{})
	addrA, _ := startScanServer(t, func(_ *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
		close(started)
		<-stream.Context().Done()
		close(firstCtxDone)
		return stream.Context().Err()
	})
	addrB, stopB := startScanServer(t, func(*clusterv1.ScanRequest, clusterv1.Service_ScanServer) error { return nil })
	// Nodes open in name order: "a" opens before "b".
	p := newScatterPub(t, map[string]string{"a": addrA, "b": addrB})
	stopB()
	const idleTimeout = 300 * time.Millisecond
	streams, err := p.Scatter(context.Background(), data.TopicTraceQuery, bus.NewMessage(1, &tracev1.QueryRequest{}),
		queue.ScatterOptions{IdleTimeout: idleTimeout})
	if err == nil {
		// Opening a stream does not prove the node is reachable: gRPC may return the stream
		// before the client notices that "b" is gone, and the failure then surfaces on the
		// first Next, bounded by the idle timeout. The caller closes every stream it got.
		var nextErr error
		for _, s := range streams {
			if s.Node() == "b" {
				ctx, cancel := context.WithTimeout(context.Background(), 10*idleTimeout)
				_, nextErr = s.Next(ctx)
				cancel()
			}
		}
		for _, s := range streams {
			s.Close()
		}
		require.Error(t, nextErr, "a stopped node must fail its stream")
		assert.False(t, errors.Is(nextErr, context.DeadlineExceeded), "the idle timeout, not the test deadline, must end the stream: %v", nextErr)
	} else {
		assert.Contains(t, err.Error(), "b")
	}
	<-started
	<-firstCtxDone // the stream opened to "a" was closed
}

func TestScatterHonoursNodeSelectors(t *testing.T) {
	var mu sync.Mutex
	hits := map[string]int{}
	handler := func(name string) scanHandler {
		return func(_ *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
			mu.Lock()
			hits[name]++
			mu.Unlock()
			return stream.Send(&clusterv1.ScanResponse{Last: true})
		}
	}
	addrHot, _ := startScanServer(t, handler("hot"))
	addrCold, _ := startScanServer(t, handler("cold"))
	p := newPub()
	t.Cleanup(p.GracefulStop)
	p.OnAddOrUpdate(getDataNodeWithLabels("hot", addrHot, map[string]string{"type": "hot"}))
	p.OnAddOrUpdate(getDataNodeWithLabels("cold", addrCold, map[string]string{"type": "cold"}))

	msg := bus.NewMessageWithNodeSelectors(1, map[string][]string{"g": {"type=cold"}}, nil, &tracev1.QueryRequest{})
	streams, err := p.Scatter(context.Background(), data.TopicTraceQuery, msg, queue.ScatterOptions{})
	require.NoError(t, err)
	require.Len(t, streams, 1)
	assert.Equal(t, "cold", streams[0].Node())
	_, err = streams[0].Next(context.Background())
	assert.ErrorIs(t, err, io.EOF)
	streams[0].Close()

	all, err := p.Scatter(context.Background(), data.TopicTraceQuery, bus.NewMessage(2, &tracev1.QueryRequest{}), queue.ScatterOptions{})
	require.NoError(t, err)
	require.Len(t, all, 2)
	for _, s := range all {
		_, err = s.Next(context.Background())
		assert.ErrorIs(t, err, io.EOF)
		s.Close()
	}

	none := bus.NewMessageWithNodeSelectors(3, map[string][]string{"g": {"type=warm"}}, nil, &tracev1.QueryRequest{})
	_, err = p.Scatter(context.Background(), data.TopicTraceQuery, none, queue.ScatterOptions{})
	require.Error(t, err)
	assert.False(t, errors.Is(err, io.EOF))

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, map[string]int{"hot": 1, "cold": 2}, hits)
}

func TestScatterCancelOnCloseEndsWithTheClient(t *testing.T) {
	serverCtxDone := make(chan struct{})
	addr, _ := startScanServer(t, func(_ *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
		defer close(serverCtxDone)
		if err := stream.Send(chunk(t, 1, "t1", false)); err != nil {
			return err
		}
		<-stream.Context().Done()
		return stream.Context().Err()
	})
	p := newPub()
	p.OnAddOrUpdate(getDataNode("n1", addr))
	ns := scatterOne(context.Background(), t, p, queue.ScatterOptions{CancelOnClose: true})
	m, err := ns.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, "t1", traceIDOf(t, m))
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		p.GracefulStop()
	}()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("the open scan kept the client from stopping")
	}
	<-serverCtxDone
	_, err = ns.Next(context.Background())
	require.ErrorIs(t, err, queue.ErrStreamClosed)
	require.ErrorContains(t, err, "stopped by shutdown")
}

// chargedScan opens a charged scan of a node that sends the given number of chunks and then heartbeats. The query may
// hold allowance bytes in total.
func chargedScan(t *testing.T, chunks int, allowance uint64) (*nodeStream, *scanLease) {
	t.Helper()
	addr, _ := startScanServer(t, func(_ *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
		for i := range chunks {
			if err := stream.Send(chunk(t, uint32(i+1), string(rune('a'+i)), false)); err != nil {
				return err
			}
		}
		for stream.Context().Err() == nil {
			if err := stream.Send(&clusterv1.ScanResponse{}); err != nil {
				return err
			}
			time.Sleep(20 * time.Millisecond)
		}
		return stream.Context().Err()
	})
	lease := &scanLease{limit: allowance}
	ns := scatterOne(query.WithBudgetLease(context.Background(), lease), t, newScatterPub(t, map[string]string{"n1": addr}),
		queue.ScatterOptions{ChargeChunks: true, IdleTimeout: 200 * time.Millisecond})
	return ns.(*nodeStream), lease
}

type scanLease struct {
	query.BudgetLease
	limit, used uint64
	mu          sync.Mutex
}

func (l *scanLease) Limit() uint64 { return l.limit }

func (l *scanLease) Used() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.used
}

func (l *scanLease) Charge(n uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.used+n > l.limit {
		return errAllowance
	}
	l.used += n
	return nil
}

func (l *scanLease) Refund(n uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.used -= n
}

var errAllowance = errors.New("allowance exhausted")

// chunkCharge is the charge of one chunk with a trace ID of one letter: twice its 5 encoded bytes.
const chunkCharge = 2 * 5

func TestScatterChargeMovesWithTheChunk(t *testing.T) {
	ns, lease := chargedScan(t, 3, 1000)
	m, err := ns.Next(context.Background())
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(ns.ch) == 2 }, 5*time.Second, 5*time.Millisecond)
	// The consumer holds one chunk and two are queued. The loop may have reserved room for a fourth.
	require.GreaterOrEqual(t, lease.Used(), uint64(3*chunkCharge))
	ns.Close()
	require.EqualValues(t, chunkCharge, lease.Used(), "the queued chunks are refunded, the one taken belongs to its consumer")
	m.Charge().Release()
	require.Zero(t, lease.Used())
}

func TestScatterReceivesAheadOnlyWithinHalfTheAllowance(t *testing.T) {
	const chunks = 5
	// Half of it holds one chunk only.
	ns, lease := chargedScan(t, chunks, 3*chunkCharge)
	require.Eventually(t, func() bool { return len(ns.ch) == 1 }, 5*time.Second, 5*time.Millisecond)
	// The pause outlasts the idle timeout, which must not count it.
	require.Never(t, func() bool { return len(ns.ch) > 1 || lease.Used() > 2*chunkCharge }, 500*time.Millisecond, time.Millisecond)
	for i := range chunks {
		m, err := ns.Next(context.Background())
		require.NoError(t, err, "a chunk the consumer waits for may use the whole allowance")
		require.Equal(t, string(rune('a'+i)), traceIDOf(t, m))
		m.Charge().Release()
	}
	ns.Close()
	require.Zero(t, lease.Used())
}

// racingLease charges the reservation of another node's receive loop the moment this one charges, as two loops that checked
// the room at the same time do.
type racingLease struct {
	*scanLease
	other uint64
}

func (l *racingLease) Charge(n uint64) error {
	if other := l.other; other > 0 {
		l.other = 0
		if err := l.scanLease.Charge(other); err != nil {
			return err
		}
	}
	return l.scanLease.Charge(n)
}

func TestScatterReceivesAheadWithinHalfTheAllowanceWhenNodesRace(t *testing.T) {
	lease := &racingLease{scanLease: &scanLease{limit: 100}, other: 40}
	ns := &nodeStream{streamCtx: query.WithBudgetLease(context.Background(), lease)}
	require.Nil(t, ns.reserveAhead(40), "both reservations together hold more than half of the allowance")
	require.EqualValues(t, 40, lease.Used(), "only the reservation of the other node is left")
	require.NotNil(t, ns.reserveAhead(10))
}

func TestScatterFailsWhenAWantedChunkDoesNotFit(t *testing.T) {
	ns, lease := chargedScan(t, 1, chunkCharge-1)
	_, err := ns.Next(context.Background())
	require.ErrorIs(t, err, errAllowance)
	require.Zero(t, lease.Used())
}

func TestScatterCloseEndsTheWaitForRoom(t *testing.T) {
	grown := chunk(t, 2, strings.Repeat("b", 41), false)
	addr, _ := startScanServer(t, func(_ *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
		for _, resp := range []*clusterv1.ScanResponse{chunk(t, 1, "a", false), grown} {
			if err := stream.Send(resp); err != nil {
				return err
			}
		}
		<-stream.Context().Done()
		return stream.Context().Err()
	})
	lease := &scanLease{limit: 100}
	const idle = 50 * time.Millisecond
	ns := scatterOne(query.WithBudgetLease(context.Background(), lease), t, newScatterPub(t, map[string]string{"n1": addr}),
		queue.ScatterOptions{ChargeChunks: true, Prefetch: 2, IdleTimeout: idle}).(*nodeStream)
	require.Eventually(t, func() bool { return len(ns.ch) == 1 }, 10*time.Second, time.Millisecond)
	// The larger chunk takes 90 of the 100 bytes, so it waits for a consumer however long that takes.
	require.Never(t, func() bool { return len(ns.ch) != 1 || isClosed(ns.done) }, 5*idle, time.Millisecond)
	ns.Close()
	require.True(t, isClosed(ns.done))
	require.Zero(t, lease.Used())
}

func TestScatterReportsTheStageOfANode(t *testing.T) {
	p := newPub()
	t.Cleanup(p.GracefulStop)
	for _, stage := range []string{"hot", "warm", "cold"} {
		addr, _ := startScanServer(t, func(_ *clusterv1.ScanRequest, stream clusterv1.Service_ScanServer) error {
			return stream.Send(&clusterv1.ScanResponse{Last: true})
		})
		p.OnAddOrUpdate(getDataNodeWithLabels(stage, addr, map[string]string{"type": stage}))
	}
	selectors := map[string][]string{
		"g": {"type=hot", "type=warm"}, "other": {"type=cold", "type=warm"},
		"either": {"type=hot" + bus.NodeSelectorOr + "type=cold", "type=warm"},
	}
	for group, want := range map[string]map[string]int{
		"g":     {"hot": 0, "warm": 1},
		"other": {"cold": 0, "warm": 1},
		// Two selectors of one stage.
		"either": {"hot": 0, "cold": 0, "warm": 1},
		// A group without stages keeps its data, replicas included, on any node.
		"plain": {"hot": 0, "warm": 0, "cold": 0},
	} {
		msg := bus.NewMessageWithSelectorsAndGroup(1, selectors, nil, group, &tracev1.QueryRequest{})
		streams, err := p.Scatter(context.Background(), data.TopicTraceQuery, msg, queue.ScatterOptions{})
		require.NoError(t, err)
		got := map[string]int{}
		for _, s := range streams {
			got[s.Node()] = s.Stage()
			s.Close()
		}
		assert.Equal(t, want, got, group)
	}
}
