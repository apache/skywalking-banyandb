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
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/partition"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vmeasure "github.com/apache/skywalking-banyandb/pkg/query/vectorized/measure"
)

// pointStep returns the i-th data point of a scripted result; (nil, nil) ends it.
type pointStep func(ctx context.Context, i int) (*measurev1.DataPoint, error)

// scriptedMeasureResult plays the in-process result the measure query hands the liaison.
type scriptedMeasureResult struct {
	step   pointStep
	nodes  *executor.NodeProgress
	closed atomic.Bool
}

func (r *scriptedMeasureResult) Nodes() *executor.NodeProgress { return r.nodes }

func (*scriptedMeasureResult) Init(context.Context) error { return nil }

func (*scriptedMeasureResult) OutputSchema() *vectorized.BatchSchema { return nil }

func (*scriptedMeasureResult) NextBatch(context.Context) (*vectorized.RecordBatch, error) {
	return nil, nil
}

func (r *scriptedMeasureResult) Close() error {
	r.closed.Store(true)
	return nil
}

func (*scriptedMeasureResult) QueryTrace() *commonv1.Trace { return nil }

func (r *scriptedMeasureResult) NativeIteratorFrom(ctx context.Context, _ vectorized.PullOperator) (executor.MIterator, error) {
	return &scriptedPoints{ctx: ctx, step: r.step}, nil
}

type scriptedPoints struct {
	ctx  context.Context
	err  error
	cur  *measurev1.DataPoint
	step pointStep
	i    int
}

func (p *scriptedPoints) Next() bool {
	point, err := p.step(p.ctx, p.i)
	p.i++
	if err != nil {
		p.err = err
		return false
	}
	p.cur = point
	return point != nil
}

func (p *scriptedPoints) Current() []*measurev1.InternalDataPoint {
	return []*measurev1.InternalDataPoint{{DataPoint: p.cur}}
}

func (p *scriptedPoints) Err() error { return p.err }

func (*scriptedPoints) Close() error { return nil }

type measureResultListener struct {
	*bus.UnImplementedHealthyListener
	result *scriptedMeasureResult
	scans  atomic.Int32
}

func (l *measureResultListener) Rev(context.Context, bus.Message) bus.Message {
	l.scans.Add(1)
	return bus.NewMessage(1, l.result)
}

// noNodeClient answers a query the way the cluster does when no data node holds the measure.
type noNodeClient struct{ queue.Client }

func (noNodeClient) Publish(context.Context, bus.Topic, ...bus.Message) (bus.Future, error) {
	return noNodeFuture{}, nil
}

type noNodeFuture struct{ bus.Future }

func (noNodeFuture) Get() (bus.Message, error) { return bus.Message{}, io.EOF }

type measureStreamHarness struct {
	client   measurev1.MeasureServiceClient
	result   *scriptedMeasureResult
	budget   *protector.QueryBudget
	svc      *measureService
	listener *measureResultListener
}

func newMeasureStreamHarness(t *testing.T, step pointStep) *measureStreamHarness {
	t.Helper()
	h := &measureStreamHarness{result: &scriptedMeasureResult{step: step}, budget: protector.NewQueryBudget(&protector.Nop{})}
	pipeline := queue.Local()
	h.listener = &measureResultListener{result: h.result}
	require.NoError(t, pipeline.Subscribe(data.TopicMeasureQuery, h.listener))
	svc := &measureService{
		discoveryService: &discoveryService{
			groupRepo:  &groupRepo{inflight: make(map[string]*groupInflight)},
			entityRepo: newEmptyEntityRepo(),
		},
		metrics:     newBypassMetrics(),
		broadcaster: pipeline,
		queryBudget: h.budget,
		l:           logger.GetLogger("measure-stream-query-test"),
	}
	svc.entityRepo.measureMap = make(map[identity]*databasev1.Measure)
	h.svc = svc
	server := grpclib.NewServer(grpclib.StatsHandler(queryAdmissionStatsHandler{}))
	measurev1.RegisterMeasureServiceServer(server, svc)
	listener := bufconn.Listen(1 << 20)
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.Serve(listener)
	}()
	conn, err := grpclib.NewClient("passthrough:///bufnet", grpclib.WithTransportCredentials(insecure.NewCredentials()),
		grpclib.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	h.client = measurev1.NewMeasureServiceClient(conn)
	t.Cleanup(func() {
		_ = conn.Close()
		server.Stop()
		<-served
		require.Eventually(t, func() bool {
			return h.budget.Reserved() == 0 && !senderRunning()
		}, 10*time.Second, 5*time.Millisecond, "sender and memory must be released")
	})
	return h
}

func measureStreamRequest(limit uint32) *measurev1.StreamQueryRequest {
	now := time.Now().Truncate(time.Millisecond)
	return &measurev1.StreamQueryRequest{Query: &measurev1.QueryRequest{
		Groups: []string{"g"}, Name: "m", Limit: limit,
		TimeRange: &modelv1.TimeRange{Begin: timestamppb.New(now.Add(-time.Hour)), End: timestamppb.New(now)},
	}}
}

// numberedPoints is a result of n data points whose versions are 0 to n-1.
func numberedPoints(n int) pointStep {
	return func(_ context.Context, i int) (*measurev1.DataPoint, error) {
		if i >= n {
			return nil, nil
		}
		return &measurev1.DataPoint{Version: int64(i)}, nil
	}
}

type receivedMeasureStream struct {
	header   *modelv1.StreamHeader
	trailer  *modelv1.StreamTrailer
	err      error
	versions []int64
	chunks   int
}

func receiveMeasureEvents(t *testing.T, stream measurev1.MeasureService_StreamQueryClient) *receivedMeasureStream {
	t.Helper()
	return continueMeasureEvents(t, stream, &receivedMeasureStream{})
}

// continueMeasureEvents receives the rest of a stream whose first events the test read itself.
func continueMeasureEvents(t *testing.T, stream measurev1.MeasureService_StreamQueryClient, out *receivedMeasureStream) *receivedMeasureStream {
	t.Helper()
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
		case *measurev1.StreamQueryResponse_Header:
			require.Nil(t, out.header, "the header must come once")
			out.header = e.Header
		case *measurev1.StreamQueryResponse_Chunk:
			require.NotNil(t, out.header, "the header must come first")
			require.NotEmpty(t, e.Chunk.GetDataPoints())
			out.chunks++
			for _, point := range e.Chunk.GetDataPoints() {
				out.versions = append(out.versions, point.GetVersion())
			}
		case *measurev1.StreamQueryResponse_Progress:
			require.NotNil(t, out.header, "the header must come first")
		case *measurev1.StreamQueryResponse_Trailer:
			require.NotNil(t, out.header, "the header must come first")
			out.trailer = e.Trailer
		default:
			t.Fatalf("unrecognized event %T", e)
		}
	}
}

func versions(n int) []int64 {
	out := make([]int64, 0, n)
	for i := range n {
		out = append(out, int64(i))
	}
	return out
}

func TestMeasureStreamQueryChunksAndCompletes(t *testing.T) {
	h := newMeasureStreamHarness(t, numberedPoints(10))
	req := measureStreamRequest(50)
	req.Options = &modelv1.StreamOptions{MaxChunkRows: 4}
	stream, err := h.client.StreamQuery(t.Context(), req)
	require.NoError(t, err)
	got := receiveMeasureEvents(t, stream)
	require.NoError(t, got.err)
	require.Equal(t, versions(10), got.versions)
	require.Equal(t, 3, got.chunks, "chunks of at most 4 rows")
	require.Equal(t, modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT, got.header.GetResultSemantics())
	require.Equal(t, uint64(50), got.header.GetEffectiveLimit())
	require.Equal(t, uint64(10), got.trailer.GetStats().GetRows())
	require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED, got.trailer.GetCompletion())
	require.Eventually(t, h.result.closed.Load, 5*time.Second, 5*time.Millisecond, "the result must be closed")
}

func TestMeasureStreamQueryDefaultLimit(t *testing.T) {
	h := newMeasureStreamHarness(t, numberedPoints(150))
	stream, err := h.client.StreamQuery(t.Context(), measureStreamRequest(0))
	require.NoError(t, err)
	got := receiveMeasureEvents(t, stream)
	require.NoError(t, got.err)
	require.Equal(t, uint64(100), got.header.GetEffectiveLimit(), "a query without a limit gets the one of the unary query")
	require.Len(t, got.versions, 100)
}

func TestMeasureStreamQueryDeliversBeforeTheResultEnds(t *testing.T) {
	gate := make(chan struct{})
	h := newMeasureStreamHarness(t, func(ctx context.Context, i int) (*measurev1.DataPoint, error) {
		switch i {
		case 0:
			return &measurev1.DataPoint{Version: 0}, nil
		case 1:
			// The next bucket waits for a slow node.
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return &measurev1.DataPoint{Version: 1}, nil
		default:
			return nil, nil
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	stream, err := h.client.StreamQuery(ctx, measureStreamRequest(10))
	require.NoError(t, err)
	event, err := stream.Recv()
	require.NoError(t, err)
	header := event.GetHeader()
	require.NotNil(t, header)
	event, err = stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []*measurev1.DataPoint{{Version: 0}}, event.GetChunk().GetDataPoints(),
		"the first row is sent while the result still waits")
	close(gate)
	got := continueMeasureEvents(t, stream, &receivedMeasureStream{header: header})
	require.NoError(t, got.err)
	require.Equal(t, []int64{1}, got.versions)
	require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED, got.trailer.GetCompletion())
}

func TestMeasureStreamQueryLimitStopsTheResult(t *testing.T) {
	h := newMeasureStreamHarness(t, func(ctx context.Context, i int) (*measurev1.DataPoint, error) {
		if i < 3 {
			return &measurev1.DataPoint{Version: int64(i)}, nil
		}
		// A result that never ends on its own.
		<-ctx.Done()
		return nil, ctx.Err()
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	stream, err := h.client.StreamQuery(ctx, measureStreamRequest(3))
	require.NoError(t, err)
	got := receiveMeasureEvents(t, stream)
	require.NoError(t, got.err)
	require.Equal(t, versions(3), got.versions)
	require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_LIMIT_REACHED, got.trailer.GetCompletion())
	require.Eventually(t, h.result.closed.Load, 5*time.Second, 5*time.Millisecond, "the result must be closed")
}

func TestMeasureStreamQueryFailsWhenTheResultFails(t *testing.T) {
	h := newMeasureStreamHarness(t, func(_ context.Context, i int) (*measurev1.DataPoint, error) {
		if i == 0 {
			return &measurev1.DataPoint{Version: 0}, nil
		}
		return nil, errors.New("a data node failed")
	})
	stream, err := h.client.StreamQuery(t.Context(), measureStreamRequest(10))
	require.NoError(t, err)
	got := receiveMeasureEvents(t, stream)
	require.Error(t, got.err, "a failed result must not end as if it were complete")
	require.Contains(t, got.err.Error(), "a data node failed")
	require.Nil(t, got.trailer)
}

func TestMeasureStreamQueryRejectsBadRequests(t *testing.T) {
	h := newMeasureStreamHarness(t, numberedPoints(1))
	for name, req := range map[string]*measurev1.StreamQueryRequest{
		"no query": {},
		"stream dedup window": {
			Query:   measureStreamRequest(1).GetQuery(),
			Options: &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			stream, err := h.client.StreamQuery(t.Context(), req)
			require.NoError(t, err)
			_, err = stream.Recv()
			require.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
		})
	}
}

func TestMeasureStreamQueryReaderPanicFailsTheQuery(t *testing.T) {
	h := newMeasureStreamHarness(t, func(_ context.Context, i int) (*measurev1.DataPoint, error) {
		if i == 0 {
			return &measurev1.DataPoint{Version: 0}, nil
		}
		panic("a broken result")
	})
	stream, err := h.client.StreamQuery(t.Context(), measureStreamRequest(10))
	require.NoError(t, err)
	got := receiveMeasureEvents(t, stream)
	require.Error(t, got.err, "a panic must fail the query instead of ending it short")
	require.Contains(t, got.err.Error(), "a broken result")
	require.Nil(t, got.trailer)
}

// The reader reads on after the limit until it is stopped. A panic there still fails the query, while an error that
// stopping it causes does not fail a result that is complete.
func TestMeasureStreamQueryReaderAfterTheLimit(t *testing.T) {
	t.Run("panic", func(t *testing.T) {
		h := newMeasureStreamHarness(t, func(_ context.Context, i int) (*measurev1.DataPoint, error) {
			if i == 0 {
				return &measurev1.DataPoint{Version: 0}, nil
			}
			panic("a broken result")
		})
		stream, err := h.client.StreamQuery(t.Context(), measureStreamRequest(1))
		require.NoError(t, err)
		got := receiveMeasureEvents(t, stream)
		require.Error(t, got.err)
		require.Contains(t, got.err.Error(), "a broken result")
		require.Nil(t, got.trailer)
	})
	t.Run("error from the stop", func(t *testing.T) {
		h := newMeasureStreamHarness(t, func(ctx context.Context, i int) (*measurev1.DataPoint, error) {
			if i == 0 {
				return &measurev1.DataPoint{Version: 0}, nil
			}
			<-ctx.Done()
			return nil, errors.New("the node stream was closed")
		})
		stream, err := h.client.StreamQuery(t.Context(), measureStreamRequest(1))
		require.NoError(t, err)
		got := receiveMeasureEvents(t, stream)
		require.NoError(t, got.err)
		require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_LIMIT_REACHED, got.trailer.GetCompletion())
	})
}

// The trailer reports the data nodes the result read from.
func TestMeasureStreamQueryReportsTheNodes(t *testing.T) {
	h := newMeasureStreamHarness(t, numberedPoints(2))
	h.result.nodes = &executor.NodeProgress{}
	h.result.nodes.Opened(2)
	stream, err := h.client.StreamQuery(t.Context(), measureStreamRequest(10))
	require.NoError(t, err)
	got := receiveMeasureEvents(t, stream)
	require.NoError(t, got.err)
	require.EqualValues(t, 2, got.trailer.GetStats().GetNodesQueried())
}

func openMeasureStream(t *testing.T, h *measureStreamHarness, req *measurev1.StreamQueryRequest) measurev1.MeasureService_StreamQueryClient {
	t.Helper()
	stream, err := h.client.StreamQuery(t.Context(), req)
	require.NoError(t, err)
	return stream
}

func TestMeasureStreamQueryShortCircuit(t *testing.T) {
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
			h := newMeasureStreamHarness(t, numberedPoints(10))
			key := identity{name: "m", group: "g"}
			h.svc.entityRepo.measureMap[key] = &databasev1.Measure{
				Metadata: &commonv1.Metadata{Name: "m", Group: "g", ModRevision: 7}, CreatedAt: timestamppb.Now(),
			}
			h.svc.entityRepo.entitiesMap[key] = partition.Locator{ModRevision: 7}
			req := measureStreamRequest(0)
			req.Query.Trace = true
			req.Query.GroupModRevisions = map[string]int64{"g": tc.known}
			req.Query.TimeRange = &modelv1.TimeRange{Begin: timestamppb.New(begin), End: timestamppb.New(begin.Add(time.Minute))}
			got := receiveMeasureEvents(t, openMeasureStream(t, h, req))
			require.NoError(t, got.err)
			require.Zero(t, h.listener.scans.Load(), "nothing may be scanned")
			require.True(t, got.header.GetShortCircuit())
			require.Equal(t, map[string]modelv1.Status{"g": tc.status}, got.header.GetGroupStatuses())
			require.Equal(t, uint64(vmeasure.DefaultLimit), got.header.GetEffectiveLimit())
			require.Zero(t, got.chunks)
			require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_SHORT_CIRCUITED, got.trailer.GetCompletion())
			require.NotNil(t, got.trailer.GetTraceQueryResult())
		})
	}
}

// No data node holds the measure: the stream is the empty result of the unary query.
func TestMeasureStreamQueryNoNode(t *testing.T) {
	h := newMeasureStreamHarness(t, numberedPoints(3))
	h.svc.broadcaster = noNodeClient{Client: h.svc.broadcaster}
	got := receiveMeasureEvents(t, openMeasureStream(t, h, measureStreamRequest(10)))
	require.NoError(t, got.err)
	require.False(t, got.header.GetShortCircuit())
	require.Empty(t, got.versions)
	require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED, got.trailer.GetCompletion())
	require.Zero(t, got.trailer.GetStats().GetNodesQueried())
}

// endlessPoints never ends, and each point is large enough for flow control to block the sender soon.
func endlessPoints(size int) pointStep {
	return func(_ context.Context, i int) (*measurev1.DataPoint, error) {
		return &measurev1.DataPoint{Version: int64(i), Fields: []*measurev1.DataPoint_Field{{
			Name: "f", Value: &modelv1.FieldValue{Value: &modelv1.FieldValue_BinaryData{BinaryData: make([]byte, size)}},
		}}}, nil
	}
}

// The client reads the header and then nothing, so the server's Send blocks until the send timeout ends the stream.
func TestMeasureStreamQueryBlockedSend(t *testing.T) {
	h := newMeasureStreamHarness(t, endlessPoints(64<<10))
	h.svc.sendTimeout = 300 * time.Millisecond
	stream := openMeasureStream(t, h, measureStreamRequest(100000))
	_, err := stream.Recv()
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return h.budget.Reserved() == 0 && !senderRunning()
	}, 10*time.Second, 5*time.Millisecond, "the stalled stream must release its sender and memory")
	for err == nil {
		_, err = stream.Recv()
	}
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
}

func TestStreamedQueryScopesOfMeasure(t *testing.T) {
	scopes, err := streamedQueryScopes(&measurev1.StreamQueryRequest{Query: &measurev1.QueryRequest{Groups: []string{"g", "h"}}})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"g", "h"}, scopes)
}
