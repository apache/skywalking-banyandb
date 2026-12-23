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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/common"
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
	"github.com/apache/skywalking-banyandb/pkg/query/ql"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vmeasure "github.com/apache/skywalking-banyandb/pkg/query/vectorized/measure"
)

// pointStep returns the i-th data point of a scripted result; (nil, nil) ends it.
type pointStep func(ctx context.Context, i int) (*measurev1.DataPoint, error)

// scriptedMeasureResult fakes a measure result: native reads get step's points, planned reads get batches.
type scriptedMeasureResult struct {
	step    pointStep
	nodes   *executor.NodeProgress
	schema  *vectorized.BatchSchema
	trace   *commonv1.Trace
	batches []*vectorized.RecordBatch
	batch   int
	closed  atomic.Bool
	// streamed is whether the rows were read as streamed ones, whose memory is given back as they go.
	streamed atomic.Bool
	// charged is whether converting the rows counts against the memory of the query.
	charged atomic.Bool
}

func (r *scriptedMeasureResult) Nodes() *executor.NodeProgress { return r.nodes }

func (*scriptedMeasureResult) Init(context.Context) error { return nil }

func (r *scriptedMeasureResult) OutputSchema() *vectorized.BatchSchema { return r.schema }

func (r *scriptedMeasureResult) NextBatch(context.Context) (*vectorized.RecordBatch, error) {
	if len(r.batches) == 0 {
		return nil, nil
	}
	batch := r.batches[0]
	r.batches = r.batches[1:]
	return batch, nil
}

func (r *scriptedMeasureResult) Close() error {
	r.closed.Store(true)
	return nil
}

func (r *scriptedMeasureResult) QueryTrace() *commonv1.Trace { return r.trace }

func (r *scriptedMeasureResult) NativeIteratorFrom(ctx context.Context, _ vectorized.PullOperator) (executor.MIterator, error) {
	r.streamed.Store(vectorized.StreamedRows(ctx) != nil)
	r.charged.Store(vectorized.QueryMemoryTracker(ctx, 1).Limit() == scriptedMemoryLimit)
	return &scriptedPoints{ctx: ctx, step: r.step, batch: max(1, r.batch)}, nil
}

// scriptedPoints is an iterator with batches of batch rows, or of one if that is 0.
type scriptedPoints struct {
	ctx   context.Context
	err   error
	cur   *measurev1.DataPoint
	step  pointStep
	batch int
	i     int
}

func (p *scriptedPoints) Next() bool {
	if p.i%p.batch == 0 {
		if p.err = vectorized.StreamedRows(p.ctx)(p.ctx); p.err != nil {
			return false
		}
	}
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

// scriptedMemoryLimit is the memory limit the processor gives the query.
const scriptedMemoryLimit = 1 << 20

type measureResultListener struct {
	*bus.UnImplementedHealthyListener
	result *scriptedMeasureResult
	// failure is the answer instead of result, if set.
	failure any
	// request is the last query the data nodes got.
	request atomic.Pointer[vmeasure.BatchQueryRequest]
	scans   atomic.Int32
}

func (l *measureResultListener) Rev(ctx context.Context, msg bus.Message) bus.Message {
	l.scans.Add(1)
	if request, ok := msg.Data().(*vmeasure.BatchQueryRequest); ok {
		l.request.Store(request)
	}
	if l.failure != nil {
		return bus.NewMessage(1, l.failure)
	}
	vectorized.WithQueryMemoryTracker(ctx, scriptedMemoryLimit)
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
	h := newScriptedMeasureService(t, newEmptyEntityRepo(), step, protector.NewQueryBudget(&protector.Nop{}))
	server := grpclib.NewServer(grpclib.StatsHandler(queryAdmissionStatsHandler{}))
	measurev1.RegisterMeasureServiceServer(server, h.svc)
	h.client = measurev1.NewMeasureServiceClient(serveBufconn(t, server, h.released))
	return h
}

func (h *measureStreamHarness) released() bool {
	return h.budget.Reserved() == 0 && !senderRunning()
}

// newScriptedMeasureService is a measure service over repo whose data nodes answer with step.
func newScriptedMeasureService(t *testing.T, repo *entityRepo, step pointStep, budget *protector.QueryBudget) *measureStreamHarness {
	t.Helper()
	h := &measureStreamHarness{result: &scriptedMeasureResult{step: step}, budget: budget}
	pipeline := queue.Local()
	h.listener = &measureResultListener{result: h.result}
	require.NoError(t, pipeline.Subscribe(data.TopicMeasureQuery, h.listener))
	h.svc = &measureService{
		discoveryService: &discoveryService{groupRepo: &groupRepo{inflight: make(map[string]*groupInflight)}, entityRepo: repo},
		metrics:          newBypassMetrics(),
		broadcaster:      pipeline,
		queryBudget:      budget,
		l:                logger.GetLogger("measure-stream-query-test"),
	}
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
	streamEnds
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
	walkStream(t, &out.streamEnds, stream.Recv, func(e *measurev1.StreamQueryResponse) int { return len(e.GetChunk().GetDataPoints()) },
		func(e *measurev1.StreamQueryResponse) {
			if e.GetChunk() == nil {
				return
			}
			out.chunks++
			for _, point := range e.GetChunk().GetDataPoints() {
				out.versions = append(out.versions, point.GetVersion())
			}
		})
	return out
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
	stream := h.open(t.Context(), t, req)
	got := receiveMeasureEvents(t, stream)
	require.NoError(t, got.err)
	require.Equal(t, versions(10), got.versions)
	require.Equal(t, 3, got.chunks, "chunks of at most 4 rows")
	require.Equal(t, modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT, got.header.GetResultSemantics())
	require.Equal(t, uint64(50), got.header.GetEffectiveLimit())
	require.Equal(t, uint64(10), got.trailer.GetStats().GetRows())
	require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED, got.trailer.GetCompletion())
	require.True(t, h.result.streamed.Load(), "the rows must not stay charged until the query ends")
	require.True(t, h.result.charged.Load(), "the rows must count against the memory of the query")
	require.Eventually(t, h.result.closed.Load, 5*time.Second, 5*time.Millisecond, "the result must be closed")
}

// documentedMeasureLimit is the limit of a request that sets none, as docs/interacting/client.md documents it.
const documentedMeasureLimit = 100

func TestMeasureStreamQueryDefaultLimit(t *testing.T) {
	h := newMeasureStreamHarness(t, numberedPoints(150))
	stream := h.open(t.Context(), t, measureStreamRequest(0))
	got := receiveMeasureEvents(t, stream)
	require.NoError(t, got.err)
	require.Equal(t, uint64(documentedMeasureLimit), got.header.GetEffectiveLimit(), "a query without a limit gets the one of the unary query")
	require.Len(t, got.versions, documentedMeasureLimit)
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
	req := measureStreamRequest(10)
	req.Options = &modelv1.StreamOptions{ProgressIntervalMs: 1}
	stream := h.open(ctx, t, req)
	event, err := stream.Recv()
	require.NoError(t, err)
	header := event.GetHeader()
	require.NotNil(t, header)
	event, err = stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []*measurev1.DataPoint{{Version: 0}}, event.GetChunk().GetDataPoints(),
		"the first row is sent while the result still waits")
	event, err = stream.Recv()
	require.NoError(t, err)
	require.EqualValues(t, 1, event.GetProgress().GetRowsSent(), "nothing else is due, so the stream shows that it is alive")
	close(gate)
	got := continueMeasureEvents(t, stream, &receivedMeasureStream{streamEnds: streamEnds{header: header}})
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
	stream := h.open(ctx, t, measureStreamRequest(3))
	got := receiveMeasureEvents(t, stream)
	require.NoError(t, got.err)
	require.Equal(t, versions(3), got.versions)
	require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_LIMIT_REACHED, got.trailer.GetCompletion())
	require.Eventually(t, h.result.closed.Load, 5*time.Second, 5*time.Millisecond, "the result must be closed")
}

// The rows of a batch reach the stream together, so the chunks and the limit cut through batches.
func TestMeasureStreamQueryBatchesOfRows(t *testing.T) {
	for _, tc := range []struct{ points, limit, rows int }{{10, 50, 10}, {14, 50, 14}, {100, 10, 10}, {100, 14, 14}} {
		h := newMeasureStreamHarness(t, numberedPoints(tc.points))
		h.result.batch = 7
		req := measureStreamRequest(uint32(tc.limit))
		req.Options = &modelv1.StreamOptions{MaxChunkRows: 4}
		got := receiveMeasureEvents(t, h.open(t.Context(), t, req))
		require.NoError(t, got.err)
		require.Equal(t, versions(tc.rows), got.versions)
		require.Equal(t, (tc.rows+3)/4, got.chunks)
	}
}

// A GROUP BY reads the whole scan and then emits batch after batch, here half empty after its HAVING. Each is handed over
// before the next is made.
func TestPlannedRowsAreHandedOverPerBatch(t *testing.T) {
	const size, batches = 1024, 3
	key := vectorized.ColumnDef{Name: "k", Role: vectorized.RoleField, Type: vectorized.ColumnTypeInt64}
	value := vectorized.ColumnDef{Name: "v", Role: vectorized.RoleField, Type: vectorized.ColumnTypeInt64}
	sum := vectorized.ColumnDef{Name: "sum", Role: vectorized.RoleField, Type: vectorized.ColumnTypeInt64}
	result := &scriptedMeasureResult{schema: vectorized.NewBatchSchema([]vectorized.ColumnDef{key, value})}
	for n := range batches {
		b := vectorized.NewRecordBatch(result.schema, size)
		for i := range size {
			b.Columns[0].(*vectorized.TypedColumn[int64]).Append(int64(n*size + i))
			b.Columns[1].(*vectorized.TypedColumn[int64]).Append(int64(i % 2))
		}
		b.Len = size
		result.batches = append(result.batches, b)
	}
	plan := &ql.RawPlan{
		Slots: []ql.Slot{{Source: key, Output: key}, {Source: value, Output: value}},
		Aggregate: &ql.AggregatePlan{
			GroupBy: []vectorized.ColumnDef{key},
			Calls:   []ql.AggregateCall{{Source: value, Function: ql.AggregateSum}},
			Outputs: []ql.AggregateOutput{{Index: 0, IsGroup: true, Column: key}, {Index: 0, Column: sum}},
		},
		Having: &ql.HavingPlan{
			Predicate: &ql.Expression{Op: ">", Args: []*ql.Expression{{Op: "column", Source: sum}, {Op: "literal", Type: ql.ExpressionInt}}},
			Outputs:   []ql.Slot{{Source: key, Output: key}},
		},
	}
	rows := make(chan []*measurev1.DataPoint, size*batches)
	require.NoError(t, readDataPoints(vectorized.WithQueryMemoryTracker(t.Context(), 64<<20), result, result, plan, rows))
	close(rows)
	var sizes []int
	for points := range rows {
		sizes = append(sizes, len(points))
	}
	require.Equal(t, []int{size / 2, size / 2, size / 2}, sizes)
}

func TestMeasureStreamQueryFailsWhenTheResultFails(t *testing.T) {
	h := newMeasureStreamHarness(t, func(_ context.Context, i int) (*measurev1.DataPoint, error) {
		if i == 0 {
			return &measurev1.DataPoint{Version: 0}, nil
		}
		return nil, errors.New("a data node failed")
	})
	stream := h.open(t.Context(), t, measureStreamRequest(10))
	got := receiveMeasureEvents(t, stream)
	require.Error(t, got.err, "a failed result must not end as if it were complete")
	require.Contains(t, got.err.Error(), "a data node failed")
	require.Nil(t, got.trailer)
}

// The query fails before it has a result, so the client gets the status alone.
func TestMeasureStreamQueryFailsWithoutAResult(t *testing.T) {
	for _, tc := range []struct {
		failure any
		name    string
		code    codes.Code
	}{
		{name: "data node out of memory", failure: common.NewErrorWithStatus(modelv1.Status_STATUS_RESOURCE_EXHAUSTED, "no memory"), code: codes.ResourceExhausted},
		{name: "data node error", failure: common.NewError("a broken part"), code: codes.Internal},
		{name: "error", failure: executor.ErrInvalidQuery, code: codes.InvalidArgument},
		{name: "unknown result", failure: "text", code: codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newMeasureStreamHarness(t, numberedPoints(1))
			h.listener.failure = tc.failure
			got := receiveMeasureEvents(t, h.open(t.Context(), t, measureStreamRequest(10)))
			require.Equal(t, tc.code, status.Code(got.err), "%v", got.err)
			require.Nil(t, got.header)
		})
	}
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
			stream := h.open(t.Context(), t, req)
			_, err := stream.Recv()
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
	stream := h.open(t.Context(), t, measureStreamRequest(10))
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
		stream := h.open(t.Context(), t, measureStreamRequest(1))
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
		stream := h.open(t.Context(), t, measureStreamRequest(1))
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
	stream := h.open(t.Context(), t, measureStreamRequest(10))
	got := receiveMeasureEvents(t, stream)
	require.NoError(t, got.err)
	require.EqualValues(t, 2, got.trailer.GetStats().GetNodesQueried())
}

func (h *measureStreamHarness) open(ctx context.Context, t *testing.T, req *measurev1.StreamQueryRequest) measurev1.MeasureService_StreamQueryClient {
	t.Helper()
	stream, err := h.client.StreamQuery(ctx, req)
	require.NoError(t, err)
	return stream
}

func TestMeasureStreamQueryShortCircuit(t *testing.T) {
	begin := time.Now().Add(-2 * time.Hour).Truncate(time.Millisecond)
	for _, tc := range []struct {
		name    string
		expired [][]string
		known   int64
		status  modelv1.Status
	}{
		{name: "gate", known: 3, status: modelv1.Status_STATUS_EXPIRED_SCHEMA, expired: [][]string{{"measure_stream_query", "g"}}},
		{name: "clamp", known: 7, status: modelv1.Status_STATUS_SUCCEED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newMeasureStreamHarness(t, numberedPoints(10))
			var factory *recordingFactory
			factory, h.svc.metrics = newRecordingMetrics(t)
			key := identity{name: "m", group: "g"}
			h.svc.entityRepo.measureMap[key] = &databasev1.Measure{
				Metadata: &commonv1.Metadata{Name: "m", Group: "g", ModRevision: 7}, CreatedAt: timestamppb.Now(),
			}
			h.svc.entityRepo.entitiesMap[key] = partition.Locator{ModRevision: 7}
			req := measureStreamRequest(0)
			req.Query.Trace = true
			req.Query.GroupModRevisions = map[string]int64{"g": tc.known}
			req.Query.TimeRange = &modelv1.TimeRange{Begin: timestamppb.New(begin), End: timestamppb.New(begin.Add(time.Minute))}
			got := receiveMeasureEvents(t, h.open(t.Context(), t, req))
			require.NoError(t, got.err)
			require.Zero(t, h.listener.scans.Load(), "nothing may be scanned")
			require.True(t, got.header.GetShortCircuit())
			require.Equal(t, map[string]modelv1.Status{"g": tc.status}, got.header.GetGroupStatuses())
			require.Equal(t, uint64(documentedMeasureLimit), got.header.GetEffectiveLimit())
			require.Zero(t, got.chunks)
			require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_SHORT_CIRCUITED, got.trailer.GetCompletion())
			require.NotNil(t, got.trailer.GetTraceQueryResult())
			started := factory.counter("total_started").snapshot()
			require.Len(t, started, 1)
			require.Equal(t, []string{"g", "measure", streamQueryMethod}, started[0].labels)
			var expired [][]string
			for _, call := range factory.counter("schema_status_expired_schema_total").snapshot() {
				expired = append(expired, call.labels)
			}
			require.Equal(t, tc.expired, expired)
		})
	}
}

// No data node holds the measure: the stream is the empty result of the unary query.
func TestMeasureStreamQueryNoNode(t *testing.T) {
	h := newMeasureStreamHarness(t, numberedPoints(3))
	h.svc.broadcaster = noNodeClient{Client: h.svc.broadcaster}
	got := receiveMeasureEvents(t, h.open(t.Context(), t, measureStreamRequest(10)))
	require.NoError(t, got.err)
	require.False(t, got.header.GetShortCircuit())
	require.Empty(t, got.versions)
	require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED, got.trailer.GetCompletion())
	require.Zero(t, got.trailer.GetStats().GetNodesQueried())
}

// The trailer of a traced scan carries the execution trace of the data nodes and the number of points sent.
func TestMeasureStreamQueryExecutionTrace(t *testing.T) {
	h := newMeasureStreamHarness(t, numberedPoints(3))
	h.result.trace = &commonv1.Trace{Spans: []*commonv1.Span{{Message: "node-span"}}}
	req := measureStreamRequest(10)
	req.Query.Trace = true
	got := receiveMeasureEvents(t, h.open(t.Context(), t, req))
	require.NoError(t, got.err)
	require.Len(t, got.versions, 3)
	trace := got.trailer.GetTraceQueryResult().String()
	require.Contains(t, trace, "node-span")
	require.Contains(t, trace, "measure-grpc")
	require.Regexp(t, `key:\s*"response_data_point_count"\s+value:\s*"3"`, trace)
}

// With no data node, each traced unary query gets its own empty response with its gate statuses.
func TestMeasureQueryNoNodeTraced(t *testing.T) {
	h := newMeasureStreamHarness(t, numberedPoints(3))
	h.svc.broadcaster = noNodeClient{Client: h.svc.broadcaster}
	// The gate passes a measure it knows at the revision of the request, so the query reaches the data nodes.
	h.svc.entityRepo.OnAddOrUpdate(measureAddEvent(minimalMeasure("g", "m", 1)))
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := measureStreamRequest(10).GetQuery()
			req.Trace = true
			req.GroupModRevisions = map[string]int64{"g": 1}
			resp, err := h.svc.Query(t.Context(), req)
			assert.NoError(t, err)
			assert.Empty(t, resp.GetDataPoints())
			assert.NotEmpty(t, resp.GetTrace().GetSpans())
			assert.Equal(t, map[string]modelv1.Status{"g": modelv1.Status_STATUS_SUCCEED}, resp.GetGroupStatuses())
		}()
	}
	wg.Wait()
}

// endlessPoints never ends, and each point is large enough for flow control to block the sender soon.
func endlessPoints(size int) pointStep {
	return func(_ context.Context, i int) (*measurev1.DataPoint, error) {
		return &measurev1.DataPoint{Version: int64(i), Fields: []*measurev1.DataPoint_Field{{
			Name: "f", Value: &modelv1.FieldValue{Value: &modelv1.FieldValue_BinaryData{BinaryData: make([]byte, size)}},
		}}}, nil
	}
}

// The client reads the header and then nothing, so flow control blocks the server's Send until the stream is ended.
func TestMeasureStreamQueryBlockedSend(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout time.Duration
		cancel  bool
		code    codes.Code
	}{
		{name: "stalled client", timeout: 300 * time.Millisecond, code: codes.DeadlineExceeded},
		{name: "canceled client", timeout: time.Minute, cancel: true, code: codes.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var produced atomic.Int32
			points := endlessPoints(64 << 10)
			h := newMeasureStreamHarness(t, func(ctx context.Context, i int) (*measurev1.DataPoint, error) {
				produced.Add(1)
				return points(ctx, i)
			})
			h.svc.sendTimeout = tc.timeout
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			stream := h.open(ctx, t, measureStreamRequest(100000))
			_, err := stream.Recv()
			require.NoError(t, err)
			if tc.cancel {
				require.Eventually(t, func() bool {
					before := produced.Load()
					time.Sleep(50 * time.Millisecond)
					return before > 0 && produced.Load() == before
				}, 10*time.Second, time.Millisecond, "a blocked Send must hold the result back")
				cancel()
			}
			require.Eventually(t, h.released, 10*time.Second, 5*time.Millisecond, "the stream must release its sender and memory")
			require.Eventually(t, h.result.closed.Load, 5*time.Second, 5*time.Millisecond, "the result must be closed")
			for err == nil {
				_, err = stream.Recv()
			}
			require.Equal(t, tc.code, status.Code(err))
		})
	}
}

func TestStreamedQueryScopesOfMeasure(t *testing.T) {
	scopes, err := streamedQueryScopes(&measurev1.StreamQueryRequest{Query: &measurev1.QueryRequest{Groups: []string{"g", "h"}}})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"g", "h"}, scopes)
}
