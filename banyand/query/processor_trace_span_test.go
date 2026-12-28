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

package query

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/banyand/trace"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

const spanTestTimeout = 20 * time.Second

func spanTestSchema(group string) *databasev1.Trace {
	return &databasev1.Trace{
		Metadata:         &commonv1.Metadata{Name: "segment", Group: group},
		TraceIdTagName:   "trace_id",
		SpanIdTagName:    "span_id",
		TimestampTagName: "timestamp",
		Tags: []*databasev1.TraceTagSpec{
			{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "span_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "timestamp", Type: databasev1.TagType_TAG_TYPE_TIMESTAMP},
			{Name: "svc", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "code", Type: databasev1.TagType_TAG_TYPE_INT},
		},
	}
}

// spanTestService serves the real storage traces of the fixtures by group.
type spanTestService struct {
	trace.Service
	traces map[string]trace.Trace
}

func (s *spanTestService) Trace(meta *commonv1.Metadata) (trace.Trace, error) {
	tr, ok := s.traces[meta.GetGroup()]
	if !ok {
		return nil, errors.New("unknown group " + meta.GetGroup())
	}
	return tr, nil
}

// spanTestDay is noon of yesterday in local time, inside one daily segment and inside the retention.
func spanTestDay() time.Time {
	now := time.Now().Local()
	return time.Date(now.Year(), now.Month(), now.Day()-1, 12, 0, 0, 0, time.Local)
}

func openSpanFixture(t *testing.T, group string) *trace.SpanStreamFixture {
	t.Helper()
	fixture, err := trace.OpenSpanStreamFixture(t.TempDir(), spanTestSchema(group))
	require.NoError(t, err)
	t.Cleanup(fixture.Close)
	return fixture
}

func newSpanProcessor(budget *protector.QueryBudget, traces map[string]trace.Trace) *traceSpanQueryProcessor {
	return &traceSpanQueryProcessor{
		traceService: &spanTestService{traces: traces},
		queryService: &queryService{log: logger.GetLogger("test"), queryBudget: budget},
	}
}

func spanQueryRequest(groups []string, traceID string, projection ...string) *tracev1.QueryRequest {
	day := spanTestDay()
	return &tracev1.QueryRequest{
		Groups: groups,
		Name:   "segment",
		TimeRange: &modelv1.TimeRange{
			Begin: timestamppb.New(day.Add(-time.Hour)),
			End:   timestamppb.New(day.Add(time.Hour)),
		},
		Criteria: &modelv1.Criteria{Exp: &modelv1.Criteria_Condition{Condition: &modelv1.Condition{
			Name:  "trace_id",
			Op:    modelv1.Condition_BINARY_OP_EQ,
			Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: traceID}}},
		}}},
		TagProjection: projection,
	}
}

func strValue(v string) *modelv1.TagValue {
	return &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: v}}}
}

// spanFixtureBlock is one part of the fixture trace: one span of the selected trace, and one span of another trace.
type spanFixtureBlock struct {
	spanID  string
	payload string
	svc     string
	code    int64
}

// writeSpanBlocks writes each block as a part of its own, so the trace "trace-A" is stored in len(blocks) blocks.
func writeSpanBlocks(t *testing.T, fixture *trace.SpanStreamFixture, blocks []spanFixtureBlock) {
	t.Helper()
	day := spanTestDay()
	for i, block := range blocks {
		ts := day.Add(time.Duration(i) * time.Second)
		require.NoError(t, fixture.AddPart([]trace.SpanStreamFixtureSpan{
			{
				TraceID: "trace-A", SpanID: block.spanID, Span: []byte(block.payload), Timestamp: ts,
				Tags: map[string]any{"svc": block.svc, "code": block.code},
			},
			{
				TraceID: "trace-other", SpanID: "other-" + block.spanID, Span: []byte("other-payload"), Timestamp: ts,
				Tags: map[string]any{"svc": "other", "code": int64(-1)},
			},
		}))
	}
}

// The expected values below are written out by hand; they are what the three parts were given.
var threeSpanBlocks = []spanFixtureBlock{
	{spanID: "a-1", payload: "payload-a1", svc: "svc-1", code: 101},
	{spanID: "a-2", payload: "payload-a2", svc: "svc-2", code: 202},
	{spanID: "a-3", payload: "payload-a3", svc: "svc-3", code: 303},
}

// spanRecords reads the records of one scan until the stream ends, checking the order of the records.
type spanRecords struct {
	ready   *data.TraceSpanReady
	spans   []string
	bodies  []string
	codes   []int64
	checker data.TraceSpanStreamChecker
}

func (r *spanRecords) accept(t *testing.T, msg bus.Message) *data.TraceSpanRecord {
	t.Helper()
	frame, ok := msg.Data().([]byte)
	require.True(t, ok, "unexpected chunk type %T", msg.Data())
	record, err := data.DecodeTraceSpanFrame(frame)
	require.NoError(t, err)
	require.NoError(t, r.checker.Accept(record))
	switch record.Kind {
	case data.TraceSpanRecordReady:
		r.ready = record.Ready
	case data.TraceSpanRecordBatch:
		r.spans = append(r.spans, record.Batch.SpanIDs...)
		for _, body := range record.Batch.Spans {
			r.bodies = append(r.bodies, string(body))
		}
		for _, column := range record.Batch.Columns {
			for _, value := range column {
				if i, isInt := value.GetValue().(*modelv1.TagValue_Int); isInt {
					r.codes = append(r.codes, i.Int.GetValue())
				}
			}
		}
	case data.TraceSpanRecordEndTrace:
	}
	return record
}

func scatterSpans(ctx context.Context, t *testing.T, proc *traceSpanQueryProcessor, req *tracev1.QueryRequest) bus.NodeStream {
	t.Helper()
	pipeline := queue.Local()
	require.NoError(t, pipeline.SubscribeStream(data.TopicTraceSpanQuery, proc))
	streams, err := pipeline.Scatter(ctx, data.TopicTraceSpanQuery, bus.NewMessage(1, req), bus.ScatterOptions{Prefetch: 4})
	require.NoError(t, err)
	require.Len(t, streams, 1)
	t.Cleanup(streams[0].Close)
	return streams[0]
}

// TestTraceSpanQueryEmitsFirstBatchBeforeLaterBlocksRead stores one trace in three real blocks, holds the storage read
// of the third block, and receives READY and the batches of the first blocks through the real Scan listener meanwhile.
func TestTraceSpanQueryEmitsFirstBatchBeforeLaterBlocksRead(t *testing.T) {
	fixture := openSpanFixture(t, "g1")
	writeSpanBlocks(t, fixture, threeSpanBlocks)

	reached := make(chan struct{})
	barrier := make(chan struct{})
	var once sync.Once
	restore := trace.SetSpanBlockReadHookForTest(func(decodedBlocks int) {
		if decodedBlocks != 2 {
			return
		}
		once.Do(func() { close(reached) })
		<-barrier
	})
	defer restore()
	releaseBarrier := sync.OnceFunc(func() { close(barrier) })
	defer releaseBarrier()

	ctx, cancel := context.WithTimeout(context.Background(), spanTestTimeout)
	defer cancel()
	proc := newSpanProcessor(protector.NewQueryBudget(&protector.Nop{}), map[string]trace.Trace{"g1": fixture.Trace()})
	stream := scatterSpans(ctx, t, proc, spanQueryRequest([]string{"g1"}, "trace-A", "code", "svc"))

	select {
	case <-reached:
	case <-ctx.Done():
		t.Fatal("the third block was never read")
	}
	// The read of the third block is held, so everything received now was sent before it.
	records := &spanRecords{}
	msg, err := stream.Next(ctx)
	require.NoError(t, err)
	ready := records.accept(t, msg)
	require.Equal(t, data.TraceSpanRecordReady, ready.Kind)
	require.Equal(t, data.TraceSpanProtocolVersion, ready.Ready.Version)
	require.Equal(t, "trace-A", ready.Ready.TraceID)
	require.Equal(t, []data.TraceSpanColumn{
		{Name: "code", Type: databasev1.TagType_TAG_TYPE_INT},
		{Name: "svc", Type: databasev1.TagType_TAG_TYPE_STRING},
	}, ready.Ready.Columns)

	msg, err = stream.Next(ctx)
	require.NoError(t, err)
	first := records.accept(t, msg)
	require.Equal(t, data.TraceSpanRecordBatch, first.Kind)
	require.NotEmpty(t, first.Batch.SpanIDs)
	require.Equal(t, []string{"a-1"}, first.Batch.SpanIDs)
	require.Equal(t, [][]byte{[]byte("payload-a1")}, first.Batch.Spans)
	require.Len(t, first.Batch.Columns, 2)
	require.Equal(t, int64(101), first.Batch.Columns[0][0].GetInt().GetValue())
	require.Equal(t, "svc-1", first.Batch.Columns[1][0].GetStr().GetValue())
	select {
	case <-barrier:
		t.Fatal("the barrier was released before the first batch arrived")
	default:
	}

	releaseBarrier()
	for {
		msg, err = stream.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		if record := records.accept(t, msg); record.Kind == data.TraceSpanRecordEndTrace {
			require.Equal(t, uint64(3), record.End.Spans)
		}
	}
	require.NoError(t, records.checker.Complete())
	require.Equal(t, []string{"a-1", "a-2", "a-3"}, records.spans)
	require.Equal(t, []string{"payload-a1", "payload-a2", "payload-a3"}, records.bodies)
	require.Equal(t, []int64{101, 202, 303}, records.codes)
}

func collectSpanRecords(t *testing.T, chunks [][]byte) *spanRecords {
	t.Helper()
	records := &spanRecords{}
	for _, chunk := range chunks {
		records.accept(t, bus.NewMessage(1, chunk))
	}
	return records
}

func TestTraceSpanQueryGroupsStagesMissingTraceAndExcludeSpan(t *testing.T) {
	first, second := openSpanFixture(t, "g1"), openSpanFixture(t, "g2")
	writeSpanBlocks(t, first, []spanFixtureBlock{{spanID: "g1-1", payload: "payload-g1-1", svc: "svc-g1", code: 1}})
	writeSpanBlocks(t, second, []spanFixtureBlock{
		{spanID: "g2-1", payload: "payload-g2-1", svc: "svc-g2", code: 2},
		{spanID: "g2-2", payload: "payload-g2-2", svc: "svc-g2", code: 3},
	})
	proc := newSpanProcessor(protector.NewQueryBudget(&protector.Nop{}),
		map[string]trace.Trace{"g1": first.Trace(), "g2": second.Trace()})

	t.Run("groups are read in request order and stages leave the data node unchanged", func(t *testing.T) {
		sink := &recordingSink{}
		req := spanQueryRequest([]string{"g2", "g1"}, "trace-A", "svc")
		req.Stages = []string{"hot", "warm"}
		require.NoError(t, proc.RevStream(context.Background(), bus.NewMessage(1, req), sink))
		records := collectSpanRecords(t, sink.chunks)
		require.NoError(t, records.checker.Complete())
		require.Equal(t, []string{"g2-1", "g2-2", "g1-1"}, records.spans)
		require.Equal(t, []string{"payload-g2-1", "payload-g2-2", "payload-g1-1"}, records.bodies)
	})

	t.Run("exclude_span leaves the bodies out", func(t *testing.T) {
		sink := &recordingSink{}
		req := spanQueryRequest([]string{"g1"}, "trace-A", "svc")
		req.ExcludeSpan = true
		require.NoError(t, proc.RevStream(context.Background(), bus.NewMessage(1, req), sink))
		records := collectSpanRecords(t, sink.chunks)
		require.NoError(t, records.checker.Complete())
		require.True(t, records.ready.ExcludeSpan)
		require.Equal(t, []string{"g1-1"}, records.spans)
		require.Empty(t, records.bodies)
	})

	t.Run("a missing trace is READY and END_TRACE only", func(t *testing.T) {
		sink := &recordingSink{}
		require.NoError(t, proc.RevStream(context.Background(), bus.NewMessage(1, spanQueryRequest([]string{"g1", "g2"}, "nope")), sink))
		require.Len(t, sink.chunks, 2)
		records := collectSpanRecords(t, sink.chunks)
		require.NoError(t, records.checker.Complete())
		require.Empty(t, records.spans)
	})
}

func TestTraceSpanQueryRejectsRequestsOutsideTheInitialPath(t *testing.T) {
	fixture := openSpanFixture(t, "g1")
	writeSpanBlocks(t, fixture, threeSpanBlocks)
	proc := newSpanProcessor(protector.NewQueryBudget(&protector.Nop{}), map[string]trace.Trace{"g1": fixture.Trace()})
	condition := func(name string, op modelv1.Condition_BinaryOp, value *modelv1.TagValue) *modelv1.Criteria {
		return &modelv1.Criteria{Exp: &modelv1.Criteria_Condition{Condition: &modelv1.Condition{Name: name, Op: op, Value: value}}}
	}
	and := func(left, right *modelv1.Criteria) *modelv1.Criteria {
		return &modelv1.Criteria{Exp: &modelv1.Criteria_Le{Le: &modelv1.LogicalExpression{
			Op: modelv1.LogicalExpression_LOGICAL_OP_AND, Left: left, Right: right,
		}}}
	}
	idCondition := condition("trace_id", modelv1.Condition_BINARY_OP_EQ, strValue("trace-A"))
	cases := map[string]func(*tracev1.QueryRequest){
		"a residual tag filter": func(r *tracev1.QueryRequest) {
			r.Criteria = and(idCondition, condition("svc", modelv1.Condition_BINARY_OP_EQ, strValue("svc-1")))
		},
		"a span ID filter": func(r *tracev1.QueryRequest) {
			r.Criteria = and(idCondition, condition("span_id", modelv1.Condition_BINARY_OP_EQ, strValue("a-1")))
		},
		"two trace IDs": func(r *tracev1.QueryRequest) {
			r.Criteria = condition("trace_id", modelv1.Condition_BINARY_OP_IN,
				&modelv1.TagValue{Value: &modelv1.TagValue_StrArray{StrArray: &modelv1.StrArray{Value: []string{"trace-A", "trace-B"}}}})
		},
		"no trace ID":      func(r *tracev1.QueryRequest) { r.Criteria = nil },
		"an index order":   func(r *tracev1.QueryRequest) { r.OrderBy = &modelv1.QueryOrder{IndexRuleName: "duration"} },
		"query tracing":    func(r *tracev1.QueryRequest) { r.Trace = true },
		"an offset":        func(r *tracev1.QueryRequest) { r.Offset = 1 },
		"an unknown tag":   func(r *tracev1.QueryRequest) { r.TagProjection = []string{"no-such-tag"} },
		"no time range":    func(r *tracev1.QueryRequest) { r.TimeRange = nil },
		"no groups":        func(r *tracev1.QueryRequest) { r.Groups = nil },
		"an unknown group": func(r *tracev1.QueryRequest) { r.Groups = []string{"g1", "missing"} },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			req := spanQueryRequest([]string{"g1"}, "trace-A")
			mutate(req)
			sink := &recordingSink{}
			err := proc.RevStream(context.Background(), bus.NewMessage(1, req), sink)
			require.Error(t, err)
			require.Empty(t, sink.chunks, "nothing, not even READY, is sent for a request that is not served")
		})
	}
	// A filter that only restates the trace ID is tautological and served.
	req := spanQueryRequest([]string{"g1"}, "trace-A")
	req.Criteria = and(idCondition, idCondition)
	sink := &recordingSink{}
	require.NoError(t, proc.RevStream(context.Background(), bus.NewMessage(1, req), sink))
	require.Equal(t, []string{"a-1", "a-2", "a-3"}, collectSpanRecords(t, sink.chunks).spans)

	require.EqualError(t, proc.RevStream(context.Background(), bus.NewMessage(1, "not a request"), &recordingSink{}), "invalid event data type")
}

// spanChargeLease records the peak of the charges of a request.
type spanChargeLease struct {
	limit uint64
	used  uint64
	peak  uint64
	mu    sync.Mutex
}

func (l *spanChargeLease) Charge(bytes uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.used+bytes > l.limit {
		return fmt.Errorf("span lease exhausted: %w", vectorized.ErrMemoryBudgetExceeded)
	}
	l.used += bytes
	l.peak = max(l.peak, l.used)
	return nil
}

func (l *spanChargeLease) Refund(bytes uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.used -= min(bytes, l.used)
}
func (l *spanChargeLease) Limit() uint64 { return l.limit }
func (l *spanChargeLease) Used() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.used
}
func (l *spanChargeLease) Owner() any { return l }

type failingSpanSink struct {
	recordingSink
	failAfter int
}

func (s *failingSpanSink) Send(ctx context.Context, chunk bus.Message) error {
	if len(s.chunks) >= s.failAfter {
		return errors.New("sink failed")
	}
	return s.recordingSink.Send(ctx, chunk)
}

func TestTraceSpanQueryReleasesChargesOnEveryExit(t *testing.T) {
	fixture := openSpanFixture(t, "g1")
	writeSpanBlocks(t, fixture, []spanFixtureBlock{
		{spanID: "a-1", payload: string(make([]byte, 8<<10)), svc: "svc-1", code: 1},
		{spanID: "a-2", payload: string(make([]byte, 8<<10)), svc: "svc-2", code: 2},
		{spanID: "a-3", payload: string(make([]byte, 8<<10)), svc: "svc-3", code: 3},
	})
	proc := newSpanProcessor(protector.NewQueryBudget(&protector.Nop{}), map[string]trace.Trace{"g1": fixture.Trace()})
	req := spanQueryRequest([]string{"g1"}, "trace-A", "svc")
	run := func(lease *spanChargeLease, sink bus.Sink, ctx context.Context) error {
		return proc.execute(query.WithBudgetLease(ctx, lease), 1, req, sink)
	}

	t.Run("small batches stay within the lease", func(t *testing.T) {
		lease := &spanChargeLease{limit: 128 << 10}
		sink := &recordingSink{}
		require.NoError(t, run(lease, sink, context.Background()))
		require.Len(t, sink.chunks, 5, "READY, three batches, END_TRACE")
		require.LessOrEqual(t, lease.peak, lease.limit)
		require.Zero(t, lease.Used())
	})

	t.Run("an oversized decode unit fails as resource exhaustion", func(t *testing.T) {
		lease := &spanChargeLease{limit: 6 << 10}
		sink := &recordingSink{}
		err := run(lease, sink, context.Background())
		require.Error(t, err)
		var failure *common.Error
		require.ErrorAs(t, streamFailure(err), &failure)
		require.Equal(t, modelv1.Status_STATUS_RESOURCE_EXHAUSTED, failure.Status())
		require.Len(t, sink.chunks, 1, "only READY was sent before the failing unit")
		require.Zero(t, lease.Used())
	})

	t.Run("a failing sink", func(t *testing.T) {
		lease := &spanChargeLease{limit: 128 << 10}
		err := run(lease, &failingSpanSink{failAfter: 2}, context.Background())
		require.ErrorContains(t, err, "sink failed")
		require.Zero(t, lease.Used())
	})

	t.Run("cancellation", func(t *testing.T) {
		lease := &spanChargeLease{limit: 128 << 10}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		canceler := &cancelAfterSend{cancel: cancel, after: 2}
		err := run(lease, canceler, ctx)
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, lease.Used())
	})
}

type cancelAfterSend struct {
	cancel context.CancelFunc
	recordingSink
	after int
}

func (s *cancelAfterSend) Send(ctx context.Context, chunk bus.Message) error {
	if err := s.recordingSink.Send(ctx, chunk); err != nil {
		return err
	}
	if len(s.chunks) == s.after {
		s.cancel()
	}
	return nil
}
