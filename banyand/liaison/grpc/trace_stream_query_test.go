// Licensed to the Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with this work for additional
// information regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file except
// in compliance with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed
// under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
// CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package grpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/liaison/pkg/auth"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/partition"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
)

const (
	queryEquivalent = modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT
	equalKeyRuns    = modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_TRACE_EQUAL_KEY_RUNS
)

// scriptedScan plays the query behind the handler: what it sends is what the merge would produce.
type scriptedScan struct {
	*bus.UnImplementedHealthyListener
	script func(ctx context.Context, send func(any) error) error
	// request is the native request of the last query.
	request atomic.Pointer[tracev1.QueryRequest]
	calls   atomic.Int32
	ended   atomic.Int32
}

func (s *scriptedScan) RevStream(ctx context.Context, msg bus.Message, sink bus.Sink) error {
	s.calls.Add(1)
	if request, ok := msg.Data().(*tracev1.QueryRequest); ok {
		s.request.Store(request)
	}
	defer s.ended.Add(1)
	return s.script(ctx, func(payload any) error { return sink.Send(ctx, bus.NewMessage(1, payload)) })
}

type streamQueryHarness struct {
	client tracev1.TraceServiceClient
	conn   *grpclib.ClientConn
	scan   *scriptedScan
	svc    *traceService
	budget *protector.QueryBudget
	server *grpclib.Server
}

func newStreamQueryHarness(t *testing.T, script func(ctx context.Context, send func(any) error) error, opts ...grpclib.ServerOption) *streamQueryHarness {
	t.Helper()
	return newStreamQueryHarnessWith(t, script, nil, opts...)
}

// newStreamQueryHarnessWith also registers the services that run on top of the trace service.
func newStreamQueryHarnessWith(t *testing.T, script func(ctx context.Context, send func(any) error) error,
	register func(*grpclib.Server, *traceService), opts ...grpclib.ServerOption,
) *streamQueryHarness {
	t.Helper()
	h := &streamQueryHarness{scan: &scriptedScan{script: script}, budget: protector.NewQueryBudget(&protector.Nop{})}
	pipeline := queue.Local()
	require.NoError(t, pipeline.SubscribeStream(data.TopicTraceQuery, h.scan))
	h.svc = &traceService{
		discoveryService: &discoveryService{
			groupRepo:  &groupRepo{inflight: make(map[string]*groupInflight)},
			entityRepo: newEmptyEntityRepo(),
		},
		metrics:     newBypassMetrics(),
		broadcaster: pipeline,
		queryBudget: h.budget,
		l:           logger.GetLogger("stream-query-test"),
	}
	h.svc.entityRepo.traceMap = make(map[identity]*databasev1.Trace)
	h.server = grpclib.NewServer(append(opts, grpclib.StatsHandler(queryAdmissionStatsHandler{}))...)
	tracev1.RegisterTraceServiceServer(h.server, h.svc)
	if register != nil {
		register(h.server, h.svc)
	}
	listener := bufconn.Listen(1 << 20)
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = h.server.Serve(listener)
	}()
	conn, err := grpclib.NewClient("passthrough:///bufnet", grpclib.WithTransportCredentials(insecure.NewCredentials()),
		grpclib.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	h.conn = conn
	h.client = tracev1.NewTraceServiceClient(conn)
	t.Cleanup(func() {
		_ = conn.Close()
		h.server.Stop()
		<-served
		h.requireReleased(t)
	})
	return h
}

// requireReleased proves that a finished query left no scan, sender or memory charge behind.
func (h *streamQueryHarness) requireReleased(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		return h.scan.calls.Load() == h.scan.ended.Load() && h.budget.Reserved() == 0 && !senderRunning()
	}, 10*time.Second, 5*time.Millisecond, "scan, sender and memory must be released")
}

func senderRunning() bool {
	buf := make([]byte, 1<<20)
	return strings.Contains(string(buf[:runtime.Stack(buf, true)]), "newStreamSender")
}

func (h *streamQueryHarness) open(ctx context.Context, t *testing.T, req *tracev1.StreamQueryRequest) tracev1.TraceService_StreamQueryClient {
	t.Helper()
	stream, err := h.client.StreamQuery(ctx, req)
	require.NoError(t, err)
	return stream
}

// receivedStream is everything a client got, checked against the event grammar.
type receivedStream struct {
	header   *modelv1.StreamHeader
	trailer  *modelv1.StreamTrailer
	err      error
	chunks   []*tracev1.StreamQueryResponse
	progress []*modelv1.StreamProgress
}

func (r *receivedStream) traceIDs() []string {
	ids := []string{}
	for _, c := range r.chunks {
		for _, tr := range c.GetChunk().GetTraces() {
			ids = append(ids, tr.GetTraceId())
		}
	}
	return ids
}

func receiveEvents(t *testing.T, stream tracev1.TraceService_StreamQueryClient) *receivedStream {
	t.Helper()
	out := &receivedStream{}
	for {
		event, err := stream.Recv()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				out.err = err
				require.Nil(t, out.trailer, "a failed stream must have no trailer")
			}
			return out
		}
		require.Nil(t, out.trailer, "no event may follow the trailer")
		switch e := event.GetEvent().(type) {
		case *tracev1.StreamQueryResponse_Header:
			require.Nil(t, out.header, "the header must come once")
			out.header = e.Header
		case *tracev1.StreamQueryResponse_Chunk:
			require.NotNil(t, out.header, "the header must come first")
			require.NotEmpty(t, e.Chunk.GetTraces())
			out.chunks = append(out.chunks, event)
		case *tracev1.StreamQueryResponse_Progress:
			require.NotNil(t, out.header, "the header must come first")
			out.progress = append(out.progress, e.Progress)
		case *tracev1.StreamQueryResponse_Trailer:
			require.NotNil(t, out.header, "the header must come first")
			out.trailer = e.Trailer
		default:
			t.Fatalf("unrecognized event %T", e)
		}
	}
}

func streamedTrace(id string, spanBytes int) *tracev1.InternalQueryResponse {
	return &tracev1.InternalQueryResponse{InternalTraces: []*tracev1.InternalTrace{{
		TraceId: id, Spans: []*tracev1.Span{{SpanId: id + "-span", Span: make([]byte, spanBytes)}},
	}}}
}

func streamRequest(limit uint32) *tracev1.StreamQueryRequest {
	return &tracev1.StreamQueryRequest{Query: &tracev1.QueryRequest{Groups: []string{"g"}, Name: "t", Limit: limit}}
}

func numberedTraces(n, spanBytes int) func(context.Context, func(any) error) error {
	return func(_ context.Context, send func(any) error) error {
		if err := send(&executor.StreamPlan{Semantics: queryEquivalent}); err != nil {
			return err
		}
		for i := range n {
			if err := send(streamedTrace(fmt.Sprintf("t%03d", i), spanBytes)); err != nil {
				return err
			}
		}
		return nil
	}
}

func numberedIDs(n int) []string {
	ids := make([]string, 0, n)
	for i := range n {
		ids = append(ids, fmt.Sprintf("t%03d", i))
	}
	return ids
}

func TestTraceStreamQueryChunks(t *testing.T) {
	const traces, spanBytes = 20, 300
	for _, tc := range []struct {
		name       string
		wantChunks []int
		rows       uint32
		effRows    uint32
		bytes      uint64
		effBytes   uint64
	}{
		{name: "defaults", effRows: 256, effBytes: 2 << 20, wantChunks: []int{20}},
		{name: "one row", rows: 1, effRows: 1, effBytes: 2 << 20, wantChunks: []int{1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1}},
		{name: "seven rows", rows: 7, effRows: 7, effBytes: 2 << 20, wantChunks: []int{7, 7, 6}},
		// One trace takes 300 span bytes and 24 bytes of IDs and framing, so three fit in 1 KiB.
		{name: "1 KiB", bytes: 1024, effRows: 256, effBytes: 1024, wantChunks: []int{3, 3, 3, 3, 3, 3, 2}},
		{name: "1 KiB and one row", rows: 1, bytes: 1024, effRows: 1, effBytes: 1024, wantChunks: []int{1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1}},
		{name: "64 KiB", bytes: 64 << 10, effRows: 256, effBytes: 64 << 10, wantChunks: []int{20}},
		{name: "oversized rows go alone", bytes: 100, effRows: 256, effBytes: 100, wantChunks: []int{1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1}},
		{name: "clamped", rows: 1 << 30, bytes: 1 << 40, effRows: 4096, effBytes: 16 << 20, wantChunks: []int{20}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newStreamQueryHarness(t, numberedTraces(traces, spanBytes))
			req := streamRequest(100)
			req.Options = &modelv1.StreamOptions{MaxChunkRows: tc.rows, MaxChunkBytes: tc.bytes}
			got := receiveEvents(t, h.open(t.Context(), t, req))
			require.NoError(t, got.err)
			require.Equal(t, numberedIDs(traces), got.traceIDs())
			require.Equal(t, tc.effRows, got.header.GetEffectiveOptions().GetMaxChunkRows())
			require.Equal(t, tc.effBytes, got.header.GetEffectiveOptions().GetMaxChunkBytes())
			sizes := make([]int, 0, len(got.chunks))
			var bytes uint64
			for _, c := range got.chunks {
				size := uint64(proto.Size(c))
				bytes += size
				sizes = append(sizes, len(c.GetChunk().GetTraces()))
				if len(c.GetChunk().GetTraces()) > 1 {
					require.LessOrEqual(t, size, tc.effBytes)
				}
			}
			require.Equal(t, tc.wantChunks, sizes)
			stats := got.trailer.GetStats()
			require.Equal(t, uint64(traces), stats.GetRows())
			require.Equal(t, uint64(len(got.chunks)), stats.GetChunks())
			require.Equal(t, bytes, stats.GetBytes(), "bytes are the encoded sizes of the chunk events")
			require.Zero(t, stats.GetNodesQueried())
			require.Nil(t, got.trailer.GetTraceQueryResult())
		})
	}
}

// The size used to decide when to flush must be the exact size of the event, at every length-prefix width.
func TestChunkEventSize(t *testing.T) {
	for _, spanBytes := range []int{0, 1, 100, 127, 128, 16000, 16383, 16384, 2 << 20} {
		for _, rows := range []int{1, 2, 5} {
			var traces []*tracev1.Trace
			out := &resultStream[*tracev1.Trace]{settings: streamSettings{maxRows: 100, maxBytes: 1 << 40}}
			for range rows {
				tr := &tracev1.Trace{TraceId: "t", Spans: []*tracev1.Span{{Span: make([]byte, spanBytes)}}}
				traces = append(traces, tr)
				require.NoError(t, out.add(t.Context(), tr))
			}
			require.Equal(t, uint64(proto.Size(traceStreamEvents.chunk(traces))), chunkEventSize(out.pendingBytes), "%d rows of %d bytes", rows, spanBytes)
		}
	}
}

func TestTraceStreamQueryCompletion(t *testing.T) {
	const (
		exhausted    = modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED
		limitReached = modelv1.StreamCompletion_STREAM_COMPLETION_LIMIT_REACHED
	)
	for _, tc := range []struct {
		name      string
		available int
		want      int
		effective uint64
		limit     uint32
		complete  modelv1.StreamCompletion
	}{
		{name: "empty", limit: 5, effective: 5, complete: exhausted},
		{name: "below the limit", available: 4, limit: 5, want: 4, effective: 5, complete: exhausted},
		{name: "exactly the limit", available: 5, limit: 5, want: 5, effective: 5, complete: limitReached},
		{name: "more than the limit", available: 9, limit: 5, want: 5, effective: 5, complete: limitReached},
		{name: "default limit", available: 30, want: 20, effective: 20, complete: limitReached},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newStreamQueryHarness(t, numberedTraces(tc.available, 10))
			got := receiveEvents(t, h.open(t.Context(), t, streamRequest(tc.limit)))
			require.NoError(t, got.err)
			require.Equal(t, numberedIDs(tc.want), got.traceIDs())
			require.Equal(t, tc.complete, got.trailer.GetCompletion())
			require.Equal(t, tc.effective, got.header.GetEffectiveLimit())
			require.Equal(t, queryEquivalent, got.header.GetResultSemantics())
			require.False(t, got.header.GetShortCircuit())
			require.Equal(t, uint64(tc.want), got.trailer.GetStats().GetRows())
		})
	}
}

// The first trace must reach the client while the scan is still running: the scan waits for the client here.
func TestTraceStreamQueryDeliversBeforeTheScanEnds(t *testing.T) {
	received := make(chan struct{})
	nodes := &executor.NodeProgress{}
	h := newStreamQueryHarness(t, func(ctx context.Context, send func(any) error) error {
		nodes.Opened(2)
		if err := send(&executor.StreamPlan{Semantics: equalKeyRuns, Nodes: nodes}); err != nil {
			return err
		}
		if err := send(streamedTrace("first", 10)); err != nil {
			return err
		}
		nodes.Finished()
		select {
		case <-received:
		case <-ctx.Done():
			return ctx.Err()
		}
		return send(streamedTrace("second", 10))
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	req := streamRequest(10)
	req.Options = &modelv1.StreamOptions{ProgressIntervalMs: 1}
	stream := h.open(ctx, t, req)
	event, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, equalKeyRuns, event.GetHeader().GetResultSemantics())
	require.Equal(t, uint32(1000), event.GetHeader().GetEffectiveOptions().GetProgressIntervalMs())
	event, err = stream.Recv()
	require.NoError(t, err)
	require.Equal(t, "first", event.GetChunk().GetTraces()[0].GetTraceId())
	sent := uint64(proto.Size(event))

	// Nothing else is due, so the stream shows that it is alive.
	waited := time.Now()
	event, err = stream.Recv()
	require.NoError(t, err)
	require.GreaterOrEqual(t, time.Since(waited), 900*time.Millisecond)
	require.True(t, proto.Equal(&modelv1.StreamProgress{NodesTotal: 2, NodesDone: 1, RowsSent: 1, BytesSent: sent}, event.GetProgress()), event.String())
	close(received)

	event, err = stream.Recv()
	require.NoError(t, err)
	require.Equal(t, "second", event.GetChunk().GetTraces()[0].GetTraceId())
	event, err = stream.Recv()
	require.NoError(t, err)
	require.Equal(t, uint32(2), event.GetTrailer().GetStats().GetNodesQueried())
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
}

func TestTraceStreamQueryLimitStopsTheScan(t *testing.T) {
	h := newStreamQueryHarness(t, func(ctx context.Context, send func(any) error) error {
		if err := numberedTraces(3, 10)(ctx, send); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	got := receiveEvents(t, h.open(ctx, t, streamRequest(3)))
	require.NoError(t, got.err)
	require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_LIMIT_REACHED, got.trailer.GetCompletion())
}

func TestTraceStreamQueryShortCircuit(t *testing.T) {
	revision := func(h *streamQueryHarness, createdAt time.Time) {
		h.svc.entityRepo.traceMap[identity{name: "t", group: "g"}] = &databasev1.Trace{
			Metadata: &commonv1.Metadata{Name: "t", Group: "g", ModRevision: 7}, CreatedAt: timestamppb.New(createdAt),
		}
		h.svc.entityRepo.entitiesMap[identity{name: "t", group: "g"}] = partition.Locator{ModRevision: 7}
	}
	begin := time.Now().Add(-2 * time.Hour).Truncate(time.Millisecond)
	for _, tc := range []struct {
		name   string
		known  int64
		status modelv1.Status
	}{
		{name: "gate", known: 3, status: modelv1.Status_STATUS_EXPIRED_SCHEMA},
		{name: "clamp", known: 7, status: modelv1.Status_STATUS_SUCCEED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newStreamQueryHarness(t, numberedTraces(1, 10))
			revision(h, time.Now())
			req := streamRequest(0)
			req.Query.Trace = true
			req.Query.GroupModRevisions = map[string]int64{"g": tc.known}
			req.Query.TimeRange = &modelv1.TimeRange{Begin: timestamppb.New(begin), End: timestamppb.New(begin.Add(time.Minute))}
			got := receiveEvents(t, h.open(t.Context(), t, req))
			require.NoError(t, got.err)
			require.Zero(t, h.scan.calls.Load(), "nothing may be scanned")
			require.True(t, got.header.GetShortCircuit())
			require.Equal(t, map[string]modelv1.Status{"g": tc.status}, got.header.GetGroupStatuses())
			require.Equal(t, uint64(20), got.header.GetEffectiveLimit())
			require.NotEqual(t, modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_UNSPECIFIED, got.header.GetResultSemantics())
			require.Empty(t, got.chunks)
			require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_SHORT_CIRCUITED, got.trailer.GetCompletion())
			require.NotNil(t, got.trailer.GetTraceQueryResult())
		})
	}
}

func TestTraceStreamQueryRejectsBeforeTheHeader(t *testing.T) {
	for _, tc := range []struct {
		change func(*tracev1.StreamQueryRequest, *streamQueryHarness)
		name   string
		code   codes.Code
	}{
		{name: "no query", code: codes.InvalidArgument, change: func(r *tracev1.StreamQueryRequest, _ *streamQueryHarness) { r.Query = nil }},
		{name: "deduplication window", code: codes.InvalidArgument, change: func(r *tracev1.StreamQueryRequest, _ *streamQueryHarness) {
			r.Options = &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{}}
		}},
		{name: "window", code: codes.InvalidArgument, change: func(r *tracev1.StreamQueryRequest, _ *streamQueryHarness) {
			r.Query.Limit, r.Query.Offset = 100000, 1
		}},
		{name: "time range", code: codes.InvalidArgument, change: func(r *tracev1.StreamQueryRequest, _ *streamQueryHarness) {
			r.Query.TimeRange = &modelv1.TimeRange{Begin: timestamppb.New(time.Unix(1, 1)), End: timestamppb.New(time.Unix(2, 0))}
		}},
		{name: "pending deletion", code: codes.FailedPrecondition, change: func(_ *tracev1.StreamQueryRequest, h *streamQueryHarness) {
			h.svc.groupRepo.waitInflightRequests("g")
		}},
		{name: "memory", code: codes.ResourceExhausted, change: func(_ *tracev1.StreamQueryRequest, h *streamQueryHarness) {
			release, err := h.budget.Reserve(context.Background(), h.budget.MaxQuery())
			require.NoError(t, err)
			releases := []func(){release}
			for {
				more, reserveErr := h.budget.Reserve(context.Background(), min(h.budget.MaxQuery(), h.budget.Limit()-h.budget.Reserved()))
				require.NoError(t, reserveErr)
				releases = append(releases, more)
				if h.budget.Reserved() == h.budget.Limit() {
					break
				}
			}
			t.Cleanup(func() {
				for _, r := range releases {
					r()
				}
			})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newStreamQueryHarness(t, numberedTraces(1, 10))
			req := streamRequest(10)
			tc.change(req, h)
			got := receiveEvents(t, h.open(t.Context(), t, req))
			require.Equal(t, tc.code, status.Code(got.err), "%v", got.err)
			require.Nil(t, got.header)
			require.Zero(t, h.scan.calls.Load())
			if tc.name == "memory" {
				// The pool is held by this test, not by the query.
				h.budget = protector.NewQueryBudget(&protector.Nop{})
			}
		})
	}
}

func TestTraceStreamQueryFailures(t *testing.T) {
	for _, tc := range []struct {
		err  error
		name string
		code codes.Code
	}{
		{name: "invalid plan", err: executor.InvalidQuery(errors.New("index rule x not found")), code: codes.InvalidArgument},
		{name: "silent node", err: fmt.Errorf("node n1: %w", queue.ErrScanIdleTimeout), code: codes.Unavailable},
		{name: "lost node", err: fmt.Errorf("scan on node n1 failed: %w", status.Error(codes.Unavailable, "connection reset")), code: codes.Unavailable},
		{name: "removed node", err: fmt.Errorf("scan on node n1 failed: %w", status.Error(codes.Canceled, "the client connection is closing")), code: codes.Unavailable},
		{name: "ended without a last chunk", err: fmt.Errorf("node n1: %w", io.ErrUnexpectedEOF), code: codes.Unavailable},
		{name: "node not ready", err: fmt.Errorf("%w: %w", queue.ErrScatterFailed, context.Canceled), code: codes.Unavailable},
		{name: "shutdown", err: fmt.Errorf("node n1: %w", queue.ErrStreamClosed), code: codes.Unavailable},
		{name: "node memory", err: fmt.Errorf("node n1: %w", protector.ErrQueryResourceExhausted), code: codes.ResourceExhausted},
		{name: "local memory", err: common.NewErrorWithStatus(modelv1.Status_STATUS_RESOURCE_EXHAUSTED, "no memory"), code: codes.ResourceExhausted},
		{name: "scan timeout", err: fmt.Errorf("trace scan timed out: %w", context.DeadlineExceeded), code: codes.DeadlineExceeded},
		{name: "old data node", err: fmt.Errorf("node n1: %w", status.Error(codes.Unimplemented, "unknown method Scan")), code: codes.Internal},
		{name: "corrupted block", err: errors.New("node n1: block is corrupted"), code: codes.Internal},
	} {
		t.Run(tc.name+" at the start", func(t *testing.T) {
			h := newStreamQueryHarness(t, func(context.Context, func(any) error) error { return tc.err })
			got := receiveEvents(t, h.open(t.Context(), t, streamRequest(10)))
			require.Equal(t, tc.code, status.Code(got.err), "%v", got.err)
			require.Nil(t, got.header)
		})
		t.Run(tc.name+" after a chunk", func(t *testing.T) {
			delivered := make(chan struct{})
			h := newStreamQueryHarness(t, func(ctx context.Context, send func(any) error) error {
				if err := numberedTraces(2, 10)(ctx, send); err != nil {
					return err
				}
				<-delivered
				return tc.err
			})
			req := streamRequest(10)
			req.Options = &modelv1.StreamOptions{MaxChunkRows: 2}
			stream := h.open(t.Context(), t, req)
			for range 2 {
				_, err := stream.Recv()
				require.NoError(t, err)
			}
			close(delivered)
			_, err := stream.Recv()
			require.Equal(t, tc.code, status.Code(err), "%v", err)
		})
	}

	t.Run("a trace over the memory allowance", func(t *testing.T) {
		h := newStreamQueryHarness(t, numberedTraces(1, 8<<20))
		got := receiveEvents(t, h.open(t.Context(), t, streamRequest(10)))
		require.Equal(t, codes.ResourceExhausted, status.Code(got.err), "%v", got.err)
		require.Empty(t, got.chunks)
	})
}

// A long stream may carry more than the allowance of one query, as only what is in flight counts.
func TestTraceStreamQueryChargesOnlyWhatIsInFlight(t *testing.T) {
	const traces, spanBytes = 100, 512 << 10
	h := newStreamQueryHarness(t, numberedTraces(traces, spanBytes))
	require.Greater(t, uint64(traces*spanBytes), 4*h.budget.MaxQuery())
	got := receiveEvents(t, h.open(t.Context(), t, streamRequest(traces)))
	require.NoError(t, got.err)
	require.Equal(t, numberedIDs(traces), got.traceIDs())
}

// endlessTraces never ends by itself, so only a cancellation stops it.
func endlessTraces() func(context.Context, func(any) error) error {
	return func(ctx context.Context, send func(any) error) error {
		return numberedTraces(1<<30, 100<<10)(ctx, send)
	}
}

func TestTraceStreamQueryBlockedSend(t *testing.T) {
	// The client reads the header and then nothing, so flow control blocks the server's Send.
	blocked := func(ctx context.Context, t *testing.T, h *streamQueryHarness) tracev1.TraceService_StreamQueryClient {
		t.Helper()
		stream := h.open(ctx, t, streamRequest(100000))
		_, err := stream.Recv()
		require.NoError(t, err)
		return stream
	}
	drain := func(stream tracev1.TraceService_StreamQueryClient) error {
		for {
			if _, err := stream.Recv(); err != nil {
				return err
			}
		}
	}
	t.Run("stalled client", func(t *testing.T) {
		h := newStreamQueryHarness(t, endlessTraces())
		h.svc.sendTimeout = 300 * time.Millisecond
		stream := blocked(t.Context(), t, h)
		h.requireReleased(t)
		require.Equal(t, codes.DeadlineExceeded, status.Code(drain(stream)))
	})
	t.Run("canceled client", func(t *testing.T) {
		h := newStreamQueryHarness(t, endlessTraces())
		ctx, cancel := context.WithCancel(t.Context())
		stream := blocked(ctx, t, h)
		time.Sleep(100 * time.Millisecond)
		cancel()
		h.requireReleased(t)
		require.Equal(t, codes.Canceled, status.Code(drain(stream)))
	})
	t.Run("client deadline", func(t *testing.T) {
		h := newStreamQueryHarness(t, endlessTraces())
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		stream := blocked(ctx, t, h)
		h.requireReleased(t)
		require.Equal(t, codes.DeadlineExceeded, status.Code(drain(stream)))
	})
	t.Run("server stop", func(t *testing.T) {
		h := newStreamQueryHarness(t, endlessTraces())
		stream := blocked(t.Context(), t, h)
		time.Sleep(100 * time.Millisecond)
		h.server.Stop()
		h.requireReleased(t)
		require.Error(t, drain(stream))
	})
	t.Run("slow client gets everything", func(t *testing.T) {
		h := newStreamQueryHarness(t, numberedTraces(60, 100<<10))
		req := streamRequest(100)
		req.Options = &modelv1.StreamOptions{MaxChunkRows: 1}
		stream := h.open(t.Context(), t, req)
		rows := 0
		for {
			event, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			rows += len(event.GetChunk().GetTraces())
			time.Sleep(5 * time.Millisecond)
		}
		require.Equal(t, 60, rows)
	})
}

func TestStreamSenderPanicFailsTheQuery(t *testing.T) {
	sender := newStreamSender(t.Context(), logger.GetLogger("test"), time.Minute, func(proto.Message) error { panic("boom") })
	err := sender.send(t.Context(), &tracev1.StreamQueryResponse{})
	require.ErrorIs(t, err, errStreamSender)
	require.Equal(t, codes.Internal, status.Code(streamScanStatus(t.Context(), err)))
	sender.close()
}

func TestTraceStreamQueryExecutionTrace(t *testing.T) {
	h := newStreamQueryHarness(t, func(ctx context.Context, send func(any) error) error {
		if err := numberedTraces(3, 10)(ctx, send); err != nil {
			return err
		}
		return send(&tracev1.InternalQueryResponse{TraceQueryResult: &commonv1.Trace{Spans: []*commonv1.Span{{Message: "node-span"}}}})
	})
	req := streamRequest(3)
	req.Query.Trace = true
	got := receiveEvents(t, h.open(t.Context(), t, req))
	require.NoError(t, got.err)
	require.Len(t, got.traceIDs(), 3)
	require.Contains(t, got.trailer.GetTraceQueryResult().String(), "node-span", "the limit must not cut off the execution trace")
	require.Contains(t, got.trailer.GetTraceQueryResult().String(), "trace-grpc")
}

func TestTraceStreamQueryExcludesSpans(t *testing.T) {
	h := newStreamQueryHarness(t, numberedTraces(1, 10))
	req := streamRequest(3)
	req.Query.ExcludeSpan = true
	got := receiveEvents(t, h.open(t.Context(), t, req))
	require.NoError(t, got.err)
	span := got.chunks[0].GetChunk().GetTraces()[0].GetSpans()[0]
	require.Empty(t, span.GetSpan(), "a data node that ignores the flag must not leak the span")
	require.Equal(t, "t000-span", span.GetSpanId())
}

// A client of a server that predates the method is told so, and its unary query still works.
func TestTraceStreamQueryUnimplementedOnOldServer(t *testing.T) {
	old := tracev1.TraceService_ServiceDesc
	old.Streams = nil
	for _, s := range tracev1.TraceService_ServiceDesc.Streams {
		if s.StreamName != "StreamQuery" {
			old.Streams = append(old.Streams, s)
		}
	}
	server := grpclib.NewServer()
	server.RegisterService(&old, &oldTraceServer{})
	listener := bufconn.Listen(1 << 16)
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	conn, err := grpclib.NewClient("passthrough:///bufnet", grpclib.WithTransportCredentials(insecure.NewCredentials()),
		grpclib.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	defer conn.Close()
	client := tracev1.NewTraceServiceClient(conn)
	stream, err := client.StreamQuery(t.Context(), streamRequest(1))
	require.NoError(t, err)
	_, err = stream.Recv()
	require.Equal(t, codes.Unimplemented, status.Code(err))
	resp, err := client.Query(t.Context(), streamRequest(1).GetQuery())
	require.NoError(t, err)
	require.Len(t, resp.GetTraces(), 1)
}

type oldTraceServer struct {
	tracev1.UnimplementedTraceServiceServer
}

func (*oldTraceServer) Query(context.Context, *tracev1.QueryRequest) (*tracev1.QueryResponse, error) {
	return &tracev1.QueryResponse{Traces: []*tracev1.Trace{{TraceId: "t"}}}, nil
}

const streamQueryUsers = `
users:
  - username: "reader"
    password: "secret"
  - username: "partial"
    password: "secret"
  - username: "writer"
    password: "secret"
`

const streamQueryRBAC = streamQueryUsers + `
rbac:
  enabled: true
  roles:
    read_only:
      permissions: ["data:read"]
    write_only:
      permissions: ["data:write"]
  bindings:
    - principal: "reader"
      role: "read_only"
      groups: ["g", "h"]
    - principal: "partial"
      role: "read_only"
      groups: ["g"]
    - principal: "writer"
      role: "write_only"
      groups: ["g", "h"]
`

type countingObserver struct {
	decisions []Decision
	mu        sync.Mutex
}

func (o *countingObserver) ObserveDecision(_, _ string, decision Decision, _ DecisionReason) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.decisions = append(o.decisions, decision)
}

func (o *countingObserver) recorded() []Decision {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]Decision(nil), o.decisions...)
}

func newStreamQueryReloader(t *testing.T, policy string) (*auth.Reloader, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "auth.yaml")
	require.NoError(t, os.WriteFile(path, []byte(policy), 0o600))
	reloader := auth.InitAuthReloader()
	require.NoError(t, reloader.ConfigAuthReloader(path, false, logger.GetLogger("stream-query-auth")))
	return reloader, path
}

// enableRBACBeforeRequest turns RBAC on after the stream was accepted and before its request is read.
func enableRBACBeforeRequest(reloader *auth.Reloader, path string) grpclib.StreamServerInterceptor {
	return func(server any, stream grpclib.ServerStream, _ *grpclib.StreamServerInfo, handler grpclib.StreamHandler) error {
		if err := os.WriteFile(path, []byte(streamQueryRBAC), 0o600); err != nil {
			return err
		}
		select {
		case <-reloader.GetUpdateChannel():
		case <-time.After(10 * time.Second):
			return errors.New("the policy was not reloaded")
		}
		return handler(server, stream)
	}
}

func TestTraceStreamQueryAuthorization(t *testing.T) {
	for _, tc := range []struct {
		name     string
		policy   string
		user     string
		groups   []string
		recorded []Decision
		code     codes.Code
	}{
		{name: "RBAC off", policy: streamQueryUsers, user: "writer", groups: []string{"g", "h"}, code: codes.OK},
		{name: "read-only user", policy: streamQueryRBAC, user: "reader", groups: []string{"g", "h"}, recorded: []Decision{DecisionAllow}, code: codes.OK},
		{name: "no read permission", policy: streamQueryRBAC, user: "writer", groups: []string{"g"}, recorded: []Decision{DecisionDeny}, code: codes.PermissionDenied},
		{name: "one of two groups", policy: streamQueryRBAC, user: "partial", groups: []string{"g", "h"}, recorded: []Decision{DecisionDeny}, code: codes.PermissionDenied},
		{name: "unknown user", policy: streamQueryRBAC, user: "nobody", groups: []string{"g"}, recorded: []Decision{DecisionDeny}, code: codes.Unauthenticated},
		{name: "no query", policy: streamQueryRBAC, user: "reader", recorded: []Decision{DecisionInvalidRequest}, code: codes.InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reloader, _ := newStreamQueryReloader(t, tc.policy)
			observer := &countingObserver{}
			h := newStreamQueryHarness(t, numberedTraces(1, 10),
				grpclib.ChainStreamInterceptor(NewAuthorizationStreamInterceptor(reloader, GlobalMethodPolicies(), observer)))
			req := &tracev1.StreamQueryRequest{}
			if tc.groups != nil {
				req.Query = &tracev1.QueryRequest{Groups: tc.groups, Name: "t"}
			}
			ctx := metadata.AppendToOutgoingContext(t.Context(), "username", tc.user, "password", "secret")
			got := receiveEvents(t, h.open(ctx, t, req))
			require.Equal(t, tc.code, status.Code(got.err), "%v", got.err)
			require.Equal(t, tc.recorded, observer.recorded())
			if tc.code != codes.OK {
				require.Nil(t, got.header, "a denied query must not disclose a header")
				require.Zero(t, h.scan.calls.Load(), "a denied query must not scan")
			}
		})
	}

	t.Run("RBAC enabled before the request arrives", func(t *testing.T) {
		reloader, path := newStreamQueryReloader(t, streamQueryUsers)
		require.NoError(t, reloader.Start())
		defer reloader.Stop()
		h := newStreamQueryHarness(t, numberedTraces(1, 10),
			grpclib.ChainStreamInterceptor(NewAuthorizationStreamInterceptor(reloader, GlobalMethodPolicies(), nil), enableRBACBeforeRequest(reloader, path)))
		ctx := metadata.AppendToOutgoingContext(t.Context(), "username", "writer", "password", "secret")
		got := receiveEvents(t, h.open(ctx, t, streamRequest(1)))
		require.Equal(t, codes.PermissionDenied, status.Code(got.err), "%v", got.err)
		require.Zero(t, h.scan.calls.Load())
	})
}
