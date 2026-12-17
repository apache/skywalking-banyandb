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
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/trace"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	logical_trace "github.com/apache/skywalking-banyandb/pkg/query/logical/trace"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

type recordingSink struct {
	hook   func(n int)
	chunks [][]byte
}

func (r *recordingSink) Send(ctx context.Context, chunk bus.Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.chunks = append(r.chunks, chunk.Data().([]byte))
	if r.hook != nil {
		r.hook(len(r.chunks))
	}
	return nil
}

func frameChunker(sink bus.Sink, maxRows int, maxBytes uint64) *traceChunker {
	return &traceChunker{
		sink:     sink,
		maxRows:  maxRows,
		maxBytes: maxBytes,
		encode: func(rows []model.TraceResult) (any, error) {
			return logical_trace.EncodeTraceResultFrame(rows), nil
		},
	}
}

func spanPayloadResult(tid string, payloadSize int) model.TraceResult {
	return model.TraceResult{TID: tid, Spans: [][]byte{make([]byte, payloadSize)}, SpanIDs: []string{tid}}
}

func decodeChunkTIDs(t *testing.T, chunks [][]byte) [][]string {
	t.Helper()
	out := make([][]string, 0, len(chunks))
	for _, c := range chunks {
		rows, err := logical_trace.DecodeTraceResultFrame(c)
		require.NoError(t, err)
		tids := make([]string, 0, len(rows))
		for i := range rows {
			tids = append(tids, rows[i].TID)
		}
		out = append(out, tids)
	}
	return out
}

func TestTraceChunkerRowCap(t *testing.T) {
	sink := &recordingSink{}
	chunker := frameChunker(sink, 3, 1<<20)
	for i := 0; i < 7; i++ {
		require.NoError(t, chunker.add(context.Background(), spanPayloadResult(fmt.Sprintf("t%d", i), 8)))
	}
	require.NoError(t, chunker.finish(context.Background(), nil))
	require.Equal(t, [][]string{{"t0", "t1", "t2"}, {"t3", "t4", "t5"}, {"t6"}}, decodeChunkTIDs(t, sink.chunks))
}

func TestTraceChunkerByteCap(t *testing.T) {
	sink := &recordingSink{}
	one := spanPayloadResult("t0", 100)
	oneSize := uint64(logical_trace.ResultFrameSize(&one))
	// Room for two traces but not three.
	chunker := frameChunker(sink, 1000, oneSize*2+oneSize/2)
	for i := 0; i < 5; i++ {
		require.NoError(t, chunker.add(context.Background(), spanPayloadResult(fmt.Sprintf("t%d", i), 100)))
	}
	require.NoError(t, chunker.finish(context.Background(), nil))
	require.Equal(t, [][]string{{"t0", "t1"}, {"t2", "t3"}, {"t4"}}, decodeChunkTIDs(t, sink.chunks))
}

func TestTraceChunkerOversizedTraceGoesAlone(t *testing.T) {
	sink := &recordingSink{}
	chunker := frameChunker(sink, 1000, 1024)
	for _, r := range []model.TraceResult{
		spanPayloadResult("small-1", 10),
		spanPayloadResult("huge", 8192),
		spanPayloadResult("small-2", 10),
		spanPayloadResult("small-3", 10),
	} {
		require.NoError(t, chunker.add(context.Background(), r))
	}
	require.NoError(t, chunker.finish(context.Background(), nil))
	require.Equal(t, [][]string{{"small-1"}, {"huge"}, {"small-2", "small-3"}}, decodeChunkTIDs(t, sink.chunks))
}

func TestTraceChunkerHoldsLastChunkForTheQueryTrace(t *testing.T) {
	var sent []*tracev1.InternalQueryResponse
	sink := sinkFunc(func(_ context.Context, m bus.Message) error {
		sent = append(sent, m.Data().(*tracev1.InternalQueryResponse))
		return nil
	})
	chunker := &traceChunker{
		sink: sink, maxRows: 2, maxBytes: 1 << 20, hold: true,
		encode: func(rows []model.TraceResult) (any, error) {
			resp := &tracev1.InternalQueryResponse{}
			for i := range rows {
				resp.InternalTraces = append(resp.InternalTraces, &tracev1.InternalTrace{TraceId: rows[i].TID})
			}
			return resp, nil
		},
	}
	for i := 0; i < 5; i++ {
		require.NoError(t, chunker.add(context.Background(), spanPayloadResult(fmt.Sprintf("t%d", i), 8)))
	}
	require.Len(t, sent, 1, "the newest full chunk is held back until the next one or finish")
	attached := 0
	require.NoError(t, chunker.finish(context.Background(), func(last any) {
		attached++
		last.(*tracev1.InternalQueryResponse).TraceQueryResult = nil
	}))
	require.Equal(t, 1, attached)
	require.Len(t, sent, 3)
	require.Len(t, sent[2].InternalTraces, 1, "the last chunk carries the remaining trace")

	// With no results the held chunk is made empty so the trace still has a carrier.
	sent = nil
	empty := &traceChunker{sink: sink, hold: true, encode: chunker.encode}
	require.NoError(t, empty.finish(context.Background(), func(any) { attached++ }))
	require.Len(t, sent, 1)
	require.Equal(t, 2, attached)
}

type traceIterFunc func() (model.TraceResult, bool)

func (f traceIterFunc) Next() (model.TraceResult, bool) { return f() }

type sinkFunc func(ctx context.Context, m bus.Message) error

func (f sinkFunc) Send(ctx context.Context, m bus.Message) error { return f(ctx, m) }

func TestScanTraceResultsStopsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pulled := 0
	source := traceIterFunc(func() (model.TraceResult, bool) {
		pulled++
		return spanPayloadResult(fmt.Sprintf("t%d", pulled), 8), true
	})
	sink := &recordingSink{hook: func(n int) {
		if n == 2 {
			cancel()
		}
	}}
	_, err := scanTraceResults(ctx, source, nil, frameChunker(sink, 1, 1<<20))
	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, sink.chunks, 2)
	require.LessOrEqual(t, pulled, 3, "the scan must stop right after the cancellation")
}

func TestScanTraceResultsPropagatesIteratorError(t *testing.T) {
	boom := fmt.Errorf("iterator failed")
	calls := 0
	source := traceIterFunc(func() (model.TraceResult, bool) {
		calls++
		if calls == 3 {
			return model.TraceResult{Error: boom}, false
		}
		return spanPayloadResult(fmt.Sprintf("t%d", calls), 8), true
	})
	_, err := scanTraceResults(context.Background(), source, nil, frameChunker(&recordingSink{}, 10, 1<<20))
	require.ErrorIs(t, err, boom)
}

func TestRevStreamRecoversPanicIntoError(t *testing.T) {
	// A nil trace service panics while the plan is set up.
	p := &traceQueryProcessor{queryService: &queryService{log: logger.GetLogger("test")}}
	req := &tracev1.QueryRequest{Name: "t", Groups: []string{"g"}}
	err := p.RevStream(context.Background(), bus.NewMessage(1, req), &recordingSink{})
	require.ErrorContains(t, err, "panicked")
}

func TestRevStreamRejectsWrongPayload(t *testing.T) {
	p := &traceQueryProcessor{queryService: &queryService{log: logger.GetLogger("test")}}
	err := p.RevStream(context.Background(), bus.NewMessage(1, "not a request"), &recordingSink{})
	require.Error(t, err)
}

func TestTraceRevStreamReportsResourceExhaustion(t *testing.T) {
	budget := protector.NewQueryBudget(&protector.Nop{})
	// A released reservation fails admission with ErrQueryResourceExhausted.
	ctx, release, admitErr := budget.AdmitContext(context.Background(), 10, 0, 20)
	require.NoError(t, admitErr)
	release()
	p := &traceQueryProcessor{queryService: &queryService{log: logger.GetLogger("test"), queryBudget: budget}}
	req := &tracev1.QueryRequest{Name: "t", Groups: []string{"g"}}

	err := p.RevStream(ctx, bus.NewMessage(1, req), &recordingSink{})
	var failure *common.Error
	require.ErrorAs(t, err, &failure)
	require.Equal(t, modelv1.Status_STATUS_RESOURCE_EXHAUSTED, failure.Status())

	err = p.RevStream(context.Background(), bus.NewMessage(1, "not a request"), &recordingSink{})
	require.EqualError(t, err, "invalid event data type")
	require.False(t, errors.As(err, &failure))
}

// failingTraceService serves one trace whose storage query fails with queryErr.
type failingTraceService struct {
	trace.Service
	queryErr error
}

func (s *failingTraceService) Trace(metadata *commonv1.Metadata) (trace.Trace, error) {
	return &failingTrace{metadata: metadata, queryErr: s.queryErr}, nil
}

type failingTrace struct {
	metadata *commonv1.Metadata
	queryErr error
}

func (f *failingTrace) GetSchema() *databasev1.Trace {
	return &databasev1.Trace{
		Metadata:         f.metadata,
		TraceIdTagName:   "trace_id",
		SpanIdTagName:    "span_id",
		TimestampTagName: "timestamp",
		Tags: []*databasev1.TraceTagSpec{
			{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "span_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "timestamp", Type: databasev1.TagType_TAG_TYPE_TIMESTAMP},
		},
	}
}

func (f *failingTrace) GetIndexRules() []*databasev1.IndexRule { return nil }

func (f *failingTrace) Query(context.Context, model.TraceQueryOptions) (model.TraceQueryResult, error) {
	return nil, f.queryErr
}

// TestTraceRevStreamReportsExecutionResourceExhaustion pins that a query admitted and planned, whose storage
// execution runs out of memory, fails with RESOURCE_EXHAUSTED, while any other execution error keeps its identity.
func TestTraceRevStreamReportsExecutionResourceExhaustion(t *testing.T) {
	run := func(queryErr error) error {
		p := &traceQueryProcessor{
			traceService: &failingTraceService{queryErr: queryErr}, queryService: &queryService{log: logger.GetLogger("test")}, distributed: true,
		}
		req := &tracev1.QueryRequest{Name: "t", Groups: []string{"g"}, TimeRange: &modelv1.TimeRange{
			Begin: timestamppb.New(time.Unix(0, 0)), End: timestamppb.New(time.Unix(3600, 0)),
		}}
		return p.RevStream(context.Background(), bus.NewMessage(1, req), &recordingSink{})
	}

	err := run(fmt.Errorf("load spans: %w", vectorized.ErrMemoryBudgetExceeded))
	var failure *common.Error
	require.ErrorAs(t, err, &failure)
	require.Equal(t, modelv1.Status_STATUS_RESOURCE_EXHAUSTED, failure.Status())

	diskErr := errors.New("disk read failed")
	err = run(diskErr)
	require.ErrorIs(t, err, diskErr)
	require.False(t, errors.As(err, &failure), "an ordinary execution error must not be turned into a status")
}

// oneSpanTrace stores one trace per ID and reads it under a scan timeout.
type oneSpanTrace struct {
	failingTrace
	beforeTrace func(ctx context.Context)
	tids        []string
}

func (o *oneSpanTrace) Query(ctx context.Context, _ model.TraceQueryOptions) (model.TraceQueryResult, error) {
	scanCtx, cancel := query.WithScanTimeout(ctx, 20*time.Second)
	return &oneSpanResult{ctx: scanCtx, cancel: cancel, tids: o.tids, beforeTrace: o.beforeTrace}, nil
}

func (o *oneSpanTrace) GetTagValueDecoder() model.TagValueDecoder { return nil }

type oneSpanResult struct {
	ctx    context.Context
	cancel context.CancelFunc
	// beforeTrace stands for the reads that find a trace.
	beforeTrace func(ctx context.Context)
	tids        []string
}

func (o *oneSpanResult) Pull() *model.TraceResult {
	if o.beforeTrace != nil && len(o.tids) > 0 {
		o.beforeTrace(o.ctx)
	}
	if o.ctx.Err() != nil {
		return &model.TraceResult{Error: o.ctx.Err()}
	}
	if len(o.tids) == 0 {
		return nil
	}
	tid := o.tids[0]
	o.tids = o.tids[1:]
	return &model.TraceResult{TID: tid, Spans: [][]byte{[]byte(tid)}, SpanIDs: []string{tid}}
}

func (o *oneSpanResult) Release() { o.cancel() }

type oneSpanTraceService struct {
	trace.Service
	beforeTrace func(ctx context.Context)
	tids        []string
}

func (s *oneSpanTraceService) Trace(metadata *commonv1.Metadata) (trace.Trace, error) {
	return &oneSpanTrace{failingTrace: failingTrace{metadata: metadata}, tids: s.tids, beforeTrace: s.beforeTrace}, nil
}

func oneSpanRequest(tids ...string) *tracev1.QueryRequest {
	return &tracev1.QueryRequest{Name: "t", Groups: []string{"g"}, Limit: 10, TimeRange: &modelv1.TimeRange{
		Begin: timestamppb.New(time.Unix(0, 0)), End: timestamppb.New(time.Unix(3600, 0)),
	}, Criteria: &modelv1.Criteria{Exp: &modelv1.Criteria_Condition{Condition: &modelv1.Condition{
		Name: "trace_id", Op: modelv1.Condition_BINARY_OP_IN,
		Value: &modelv1.TagValue{Value: &modelv1.TagValue_StrArray{StrArray: &modelv1.StrArray{Value: tids}}},
	}}}}
}

// A standalone process serves the public API from its data node, so the node tells the plan first.
func TestTraceRevStreamStandaloneSendsThePlanFirst(t *testing.T) {
	p := &traceQueryProcessor{traceService: &oneSpanTraceService{tids: []string{"t1", "t2"}}, queryService: &queryService{log: logger.GetLogger("test")}}
	var messages []any
	var used []uint64
	err := p.RevStream(context.Background(), bus.NewMessage(1, oneSpanRequest("t1", "t2")), sinkFunc(func(ctx context.Context, m bus.Message) error {
		lease, ok := query.BudgetLeaseFromContext(ctx)
		require.True(t, ok)
		used = append(used, lease.Used())
		messages = append(messages, m.Data())
		return nil
	}))
	require.NoError(t, err)
	require.Len(t, messages, 2)
	plan, ok := messages[0].(*executor.StreamPlan)
	require.True(t, ok, "%T", messages[0])
	require.Equal(t, modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT, plan.Semantics)
	require.Len(t, messages[1].(*tracev1.InternalQueryResponse).InternalTraces, 2)
	require.Greater(t, used[1], used[0], "the chunk is charged while the requester takes it")
}

func TestTraceChunkerRefundsADeliveredChunk(t *testing.T) {
	ctx, release, err := protector.NewQueryBudget(&protector.Nop{}).AdmitStreamContext(context.Background())
	require.NoError(t, err)
	defer release()
	lease, ok := query.BudgetLeaseFromContext(ctx)
	require.True(t, ok)
	base := lease.Used()
	var held []uint64
	c := frameChunker(sinkFunc(func(context.Context, bus.Message) error {
		held = append(held, lease.Used()-base)
		return nil
	}), 1, 1<<20)
	c.encode = func(rows []model.TraceResult) (any, error) {
		return &tracev1.InternalQueryResponse{InternalTraces: []*tracev1.InternalTrace{{TraceId: rows[0].TID}}}, nil
	}
	for i := range 5 {
		require.NoError(t, c.add(ctx, spanPayloadResult(fmt.Sprintf("t%d", i), 100)))
	}
	require.Len(t, held, 5)
	for _, h := range held {
		require.Equal(t, held[0], h, "one chunk is charged at a time")
	}
	require.Positive(t, held[0])
	require.Equal(t, base, lease.Used())
}

// The scan timeout counts the time of the scan and not that of a slow requester.
func TestTraceRevStreamTimeoutExcludesBackpressure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &traceQueryProcessor{
			traceService: &oneSpanTraceService{tids: []string{"t1", "t2", "t3"}}, queryService: &queryService{log: logger.GetLogger("test")}, distributed: true,
		}
		ctx := bus.WithChunkLimits(context.Background(), bus.ChunkLimits{MaxRows: 1})
		chunks := 0
		err := p.RevStream(ctx, bus.NewMessage(1, oneSpanRequest("t1", "t2", "t3")), sinkFunc(func(context.Context, bus.Message) error {
			chunks++
			time.Sleep(time.Minute)
			return nil
		}))
		require.NoError(t, err)
		require.Equal(t, 3, chunks)
	})
}

// A streamed scan may take any time while it advances, also while it finds nothing. One that stands still is ended.
func TestTraceRevStreamEndsOnlyAStuckScan(t *testing.T) {
	for _, tc := range []struct {
		step func(clock *query.ScanClock)
		name string
		// steps are how often the scan reads for 15 seconds before it has a trace.
		steps   int
		expires bool
	}{
		{name: "slow", steps: 1, step: func(clock *query.ScanClock) { clock.Progress() }},
		{name: "nothing matches for minutes", steps: 20, step: func(clock *query.ScanClock) { clock.Progress() }},
		{name: "stuck", steps: 20, expires: true, step: func(*query.ScanClock) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tids := []string{"t1", "t2", "t3", "t4", "t5"}
				service := &oneSpanTraceService{tids: tids, beforeTrace: func(ctx context.Context) {
					for range tc.steps {
						select {
						case <-ctx.Done():
							return
						case <-time.After(15 * time.Second):
						}
						tc.step(query.ScanClockFrom(ctx))
					}
				}}
				p := &traceQueryProcessor{traceService: service, queryService: &queryService{log: logger.GetLogger("test")}, distributed: true}
				start := time.Now()
				sink := &recordingSink{}
				err := p.RevStream(context.Background(), bus.NewMessage(1, oneSpanRequest(tids...)), sink)
				if !tc.expires {
					require.NoError(t, err)
					require.Equal(t, time.Duration(tc.steps*len(tids))*15*time.Second, time.Since(start))
					return
				}
				require.ErrorContains(t, err, "trace scan timed out")
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Equal(t, query.ScanTimeout, time.Since(start))
			})
		})
	}
}

// Whatever ends a scan, the traces that wait for their chunk give their charges back.
func TestTraceChunkerReleasesTheWaitingTraces(t *testing.T) {
	budget := protector.NewQueryBudget(&protector.Nop{})
	ctx, release, err := budget.AdmitStreamContext(t.Context())
	require.NoError(t, err)
	defer release()
	lease, _ := query.BudgetLeaseFromContext(ctx)
	base := lease.Used()
	charged := func(tid string, size uint64) model.TraceResult {
		require.NoError(t, query.Charge(ctx, size))
		result := spanPayloadResult(tid, 10)
		result.Charge = query.HoldCharge(ctx, size)
		return result
	}
	sinkErr := errors.New("the requester is gone")
	c := &traceChunker{maxRows: 10, maxBytes: 1 << 20, sink: sinkFunc(func(context.Context, bus.Message) error { return sinkErr })}
	c.encode = func([]model.TraceResult) (any, error) { return []byte("chunk"), nil }
	require.NoError(t, c.add(ctx, charged("t1", 1000)))
	require.NoError(t, c.add(ctx, charged("t2", 1000)))
	require.Equal(t, base+2000, lease.Used())
	c.release()
	require.Equal(t, base, lease.Used())

	require.NoError(t, c.add(ctx, charged("t3", 1000)))
	// It needs a chunk of its own, and the one before it cannot be sent.
	require.ErrorIs(t, c.add(ctx, charged("t4", query.ScanChunkRowBytes)), sinkErr)
	require.Equal(t, base, lease.Used())
}
