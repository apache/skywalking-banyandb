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
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/ql"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vmeasure "github.com/apache/skywalking-banyandb/pkg/query/vectorized/measure"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

const (
	// defaultMeasureQueryLimit is the limit of a query that sets none, as the measure plans apply it.
	defaultMeasureQueryLimit uint32 = 100
	defaultMeasureStreamRows uint32 = 1024
)

var measureStreamEvents = streamEvents[*measurev1.DataPoint]{
	header: func(h *modelv1.StreamHeader) proto.Message {
		return &measurev1.StreamQueryResponse{Event: &measurev1.StreamQueryResponse_Header{Header: h}}
	},
	chunk: func(points []*measurev1.DataPoint) proto.Message {
		return &measurev1.StreamQueryResponse{Event: &measurev1.StreamQueryResponse_Chunk{Chunk: &measurev1.DataPointChunk{DataPoints: points}}}
	},
	progress: func(p *modelv1.StreamProgress) proto.Message {
		return &measurev1.StreamQueryResponse{Event: &measurev1.StreamQueryResponse_Progress{Progress: p}}
	},
	trailer: func(t *modelv1.StreamTrailer) proto.Message {
		return &measurev1.StreamQueryResponse{Event: &measurev1.StreamQueryResponse_Trailer{Trailer: t}}
	},
}

// StreamQuery runs the query of Query and sends its data points as the query produces them.
func (ms *measureService) StreamQuery(request *measurev1.StreamQueryRequest, stream measurev1.MeasureService_StreamQueryServer) error {
	req := request.GetQuery()
	if req == nil {
		return status.Error(codes.InvalidArgument, "query request is nil")
	}
	return ms.streamQuery(stream.Context(), req, measureStreamCall{
		start:   time.Now(),
		options: request.GetOptions(),
		events:  measureStreamEvents,
		send:    func(event proto.Message) error { return stream.Send(event.(*measurev1.StreamQueryResponse)) },
	})
}

// measureStreamCall is one streamed measure query: how its events are made and sent, and what BydbQL adds to the request.
type measureStreamCall struct {
	start   time.Time
	options *modelv1.StreamOptions
	send    func(proto.Message) error
	events  streamEvents[*measurev1.DataPoint]
	// plan is the compiled plan of a BydbQL statement, run over the rows as in BydbQLService.Query. It is nil for MeasureService.
	plan *ql.RawPlan
	// fromQL is set for a BydbQL statement. Without a plan, its empty count distinct is one row of zero.
	fromQL bool
}

// streamQuery runs an authorized query and sends its events with the call.
func (ms *measureService) streamQuery(ctx context.Context, req *measurev1.QueryRequest, call measureStreamCall) (err error) {
	if call.options.GetStreamDeduplicationWindow() != nil {
		return status.Error(codes.InvalidArgument, "stream_deduplication_window applies to stream queries only")
	}
	limit, offset := streamedMeasureLimit(req, call.plan)
	ctx, release, err := admitStreamQuery(ctx, ms.queryBudget, limit, offset)
	if err != nil {
		return err
	}
	defer release()
	ctx = vectorized.WithQueryMemoryScope(ctx)
	releaseGroups, err := ms.groupRepo.acquireGroups(req.Groups)
	if err != nil {
		return err
	}
	defer releaseGroups()
	for _, g := range req.Groups {
		ms.metrics.totalStarted.Inc(1, g, "measure", streamQueryMethod)
	}
	defer func() { ms.recordStreamQuery(req, call.start, err) }()
	if err = timestamp.CheckTimeRange(req.GetTimeRange()); err != nil {
		return status.Errorf(codes.InvalidArgument, "%v is invalid :%s", req.GetTimeRange(), err)
	}
	timeout := ms.sendTimeout
	if timeout <= 0 {
		timeout = defaultStreamSendTimeout
	}
	sender := newStreamSender(ctx, ms.l, timeout, call.send)
	defer sender.close()
	out := &resultStream[*measurev1.DataPoint]{
		start:    call.start,
		events:   call.events,
		sender:   sender,
		settings: newStreamSettings(call.options, defaultMeasureStreamRows),
		limit:    uint64(limit),
	}
	return streamScanStatus(ctx, ms.streamDataPoints(ctx, req, call, out))
}

// streamedMeasureLimit is the limit and offset of the result. A plan applies the LIMIT and OFFSET of its statement after its
// operators, and a statement without LIMIT returns every row, as in BydbQLService.Query, so its limit is the list-all one.
func streamedMeasureLimit(req *measurev1.QueryRequest, plan *ql.RawPlan) (limit, offset uint32) {
	if plan == nil {
		return cmp.Or(req.GetLimit(), defaultMeasureQueryLimit), req.GetOffset()
	}
	if plan.Limit == nil {
		return math.MaxUint32, 0
	}
	return *plan.Limit, plan.Offset
}

func (ms *measureService) recordStreamQuery(req *measurev1.QueryRequest, start time.Time, err error) {
	duration := time.Since(start)
	for _, g := range req.Groups {
		ms.metrics.totalFinished.Inc(1, g, "measure", streamQueryMethod)
		if err != nil {
			ms.metrics.totalErr.Inc(1, g, "measure", streamQueryMethod)
		}
		ms.metrics.totalLatency.Inc(duration.Seconds(), g, "measure", streamQueryMethod)
	}
	if ms.queryAccessLog != nil {
		if errAccessLog := ms.queryAccessLog.WriteQuery("measure", start, duration, req, err); errAccessLog != nil {
			ms.l.Error().Err(errAccessLog).Msg("query access log error")
		}
	}
}

// streamDataPoints gates and runs the query, sending every event from the header to the trailer.
func (ms *measureService) streamDataPoints(ctx context.Context, req *measurev1.QueryRequest, call measureStreamCall,
	out *resultStream[*measurev1.DataPoint],
) error {
	var tracer *query.Tracer
	var span *query.Span
	if req.Trace {
		tracer, _ = query.NewTracer(ctx, out.start.Format(time.RFC3339Nano))
		span, _ = tracer.StartSpan(ctx, "measure-grpc")
		span.Tag("request", convert.BytesToString(logger.Proto(req)))
	}
	// trailer completes the execution trace and sends the trailer. nodeTrace is missing when nothing was scanned.
	trailer := func(stats *modelv1.StreamStats, completion modelv1.StreamCompletion, nodeTrace *commonv1.Trace) error {
		var executionTrace *commonv1.Trace
		if span != nil {
			span.Tagf("response_data_point_count", "%d", out.rows)
			if nodeTrace != nil {
				span.AddSubTrace(nodeTrace)
			}
			span.Stop()
			executionTrace = tracer.ToProto()
		}
		return out.sender.send(ctx, out.events.trailer(&modelv1.StreamTrailer{
			Stats: stats, TraceQueryResult: executionTrace, Completion: completion,
		}))
	}
	finish := func(nodeTrace *commonv1.Trace) error {
		stats, completion, err := out.finish(ctx)
		if err != nil {
			return err
		}
		return trailer(stats, completion, nodeTrace)
	}
	shortCircuited := func(statuses map[string]modelv1.Status) error {
		// Nothing is scanned, and the empty result is the one of the unary query.
		if err := out.sendHeader(ctx, statuses, true, modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT); err != nil {
			return err
		}
		return trailer(&modelv1.StreamStats{DurationMs: uint64(time.Since(out.start).Milliseconds())},
			modelv1.StreamCompletion_STREAM_COMPLETION_SHORT_CIRCUITED, nil)
	}
	// complete adds what the unary query adds to an empty result: the row of an empty count distinct of BydbQL.
	complete := func(resp *measurev1.QueryResponse) *measurev1.QueryResponse {
		if call.fromQL && call.plan == nil {
			return completeEmptyQLCountDistinct(req, resp)
		}
		return resp
	}
	// whole sends a result the query has completed at once. scanned is false when nothing was read for it.
	whole := func(resp *measurev1.QueryResponse, scanned bool) error {
		resp = complete(resp)
		if !scanned && len(resp.GetDataPoints()) == 0 {
			return shortCircuited(resp.GetGroupStatuses())
		}
		if err := out.sendHeader(ctx, resp.GetGroupStatuses(), false, modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT); err != nil {
			return err
		}
		for _, point := range resp.GetDataPoints() {
			if out.limitReached() {
				break
			}
			if err := out.add(ctx, point); err != nil {
				return err
			}
		}
		return finish(resp.GetTrace())
	}
	plan := call.plan
	gatedStatuses, shortCircuit := ms.checkQueryGate(req, rpcLabelMeasureStreamQuery)
	if shortCircuit {
		return whole(&measurev1.QueryResponse{GroupStatuses: gatedStatuses}, false)
	}
	resp, scanned, err := ms.completedResult(ctx, req, plan, gatedStatuses)
	if err != nil {
		return err
	}
	if resp != nil {
		return whole(resp, scanned)
	}
	feat, err := ms.broadcaster.Publish(ctx, data.TopicMeasureQuery,
		bus.NewMessage(bus.MessageID(out.start.UnixNano()), measureBatchRequest(req, plan)))
	if err != nil {
		return err
	}
	msg, err := feat.Get()
	if errors.Is(err, io.EOF) {
		// No node holds the measure: the result is empty, as in the unary query.
		resp := &measurev1.QueryResponse{GroupStatuses: gatedStatuses}
		if plan != nil && plan.Aggregate != nil {
			if resp, err = emptyPlannedMeasure(ctx, gatedStatuses, plan); err != nil {
				return err
			}
		}
		return whole(resp, true)
	}
	if err != nil {
		return err
	}
	switch result := msg.Data().(type) {
	case vmeasure.BatchQueryResult:
		if err = ms.relayDataPoints(ctx, gatedStatuses, result, plan, out); err != nil {
			return err
		}
		if out.rows+uint64(len(out.pending)) == 0 {
			// Only a row the unary query adds to an empty result can be due here.
			for _, point := range complete(&measurev1.QueryResponse{GroupStatuses: gatedStatuses}).GetDataPoints() {
				if err = out.add(ctx, point); err != nil {
					return err
				}
			}
		}
		return finish(result.QueryTrace())
	case *common.Error:
		return dataNodeQueryError(result)
	case error:
		return result
	default:
		return fmt.Errorf("unexpected result %T of a streamed measure query", msg.Data())
	}
}

// completedResult is the result of a query that needs no rows from the data nodes, or nil. scanned is false when nothing was
// read for it.
func (ms *measureService) completedResult(ctx context.Context, req *measurev1.QueryRequest, plan *ql.RawPlan,
	statuses map[string]modelv1.Status,
) (resp *measurev1.QueryResponse, scanned bool, err error) {
	if ms.clampToCreation(req) || isEmptyRawQuery(plan) {
		// An aggregate of a statement still has its row over no input.
		resp, err = emptyPlannedMeasure(ctx, statuses, plan)
		return resp, false, err
	}
	if ms.canUseNativeAggregate(req, plan) {
		// The data nodes merge the groups of the aggregate, so its result comes at once. MaxGroups bounds it.
		resp, err = ms.executeNativeAggregate(ctx, req, statuses, plan)
		return resp, true, err
	}
	return nil, false, nil
}

// relayDataPoints sends the header and then the data points of result until it ends or the limit is reached.
func (ms *measureService) relayDataPoints(ctx context.Context, statuses map[string]modelv1.Status,
	result vmeasure.BatchQueryResult, plan *ql.RawPlan, out *resultStream[*measurev1.DataPoint],
) (err error) {
	scan := ql.NewNativeScan(result)
	defer func() {
		if closeErr := scan.Close(); err == nil {
			err = closeErr
		}
	}()
	if counted, ok := result.(interface{ Nodes() *executor.NodeProgress }); ok {
		out.nodes = counted.Nodes()
	}
	if err = out.sendHeader(ctx, statuses, false, modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT); err != nil {
		return err
	}
	rows := startDataPointRows(ctx, ms.l, result, scan, plan)
	defer func() {
		if closeErr := rows.close(); err == nil {
			err = closeErr
		}
	}()
	for !out.limitReached() {
		msg, nextErr := out.next(ctx, rows)
		if errors.Is(nextErr, io.EOF) {
			return nil
		}
		if nextErr != nil {
			return nextErr
		}
		if err = out.add(ctx, msg.Data().(*measurev1.DataPoint)); err != nil {
			return err
		}
	}
	return out.flush(ctx)
}

// dataPointRows reads the rows of a measure result in a goroutine of its own, so the stream can send what is due while
// the query waits for its nodes. It is the bus.NodeStream the shared resultStream waits on.
type dataPointRows struct {
	rows   chan *measurev1.DataPoint
	cancel context.CancelFunc
	task   *run.Task
	err    error
	ended  bool
}

func startDataPointRows(ctx context.Context, log *logger.Logger, result vmeasure.BatchQueryResult, scan vectorized.PullOperator,
	plan *ql.RawPlan,
) *dataPointRows {
	readCtx, cancel := context.WithCancel(ctx)
	r := &dataPointRows{rows: make(chan *measurev1.DataPoint), cancel: cancel}
	r.task = run.Go(readCtx, "measure-stream-query-read", log, func(readCtx context.Context) {
		defer close(r.rows)
		r.err = readDataPoints(readCtx, result, scan, plan, r.rows)
	})
	return r
}

func readDataPoints(ctx context.Context, result vmeasure.BatchQueryResult, scan vectorized.PullOperator, plan *ql.RawPlan,
	rows chan<- *measurev1.DataPoint,
) (err error) {
	iter, err := measureRowIterator(ctx, result, scan, plan)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := iter.Close(); err == nil {
			err = closeErr
		}
	}()
	for iter.Next() {
		current := iter.Current()
		if len(current) == 0 {
			continue
		}
		select {
		case rows <- current[0].GetDataPoint():
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if errIterator, ok := iter.(interface{ Err() error }); ok {
		if err = errIterator.Err(); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// measureRowIterator returns the rows of the result as the unary query reads them: with the operators of the plan of a
// BydbQL statement, or with the native limit and projection.
func measureRowIterator(ctx context.Context, result vmeasure.BatchQueryResult, scan vectorized.PullOperator,
	plan *ql.RawPlan,
) (executor.MIterator, error) {
	if plan == nil {
		return result.NativeIteratorFrom(ctx, scan)
	}
	operator, err := ql.WrapRaw(ctx, scan, plan)
	if err != nil {
		return nil, err
	}
	return ql.RawIterator(ctx, operator)
}

func (r *dataPointRows) Node() string { return "" }

// Next returns the next data point, or io.EOF once the result has ended.
func (r *dataPointRows) Next(ctx context.Context) (bus.Message, error) {
	if r.ended {
		return bus.Message{}, io.EOF
	}
	select {
	case point, ok := <-r.rows:
		if ok {
			return bus.NewMessage(0, point), nil
		}
		// The reader closes rows when it ends, also when it panics, and sets err before that.
		r.ended = true
		if err := r.panicked(); err != nil {
			return bus.Message{}, err
		}
		if r.err != nil {
			return bus.Message{}, r.err
		}
		return bus.Message{}, io.EOF
	case <-ctx.Done():
		return bus.Message{}, ctx.Err()
	}
}

// Close is close without its error, for the bus.NodeStream interface.
func (r *dataPointRows) Close() { _ = r.close() }

// close stops the reader and waits for it, so the result is no longer in use. A reader that ended on its own reported
// its error in Next, and any other error comes from stopping it after the rows that were needed, so only a panic fails.
func (r *dataPointRows) close() error {
	r.cancel()
	return r.panicked()
}

// panicked waits for the reader and returns an error if it panicked.
func (r *dataPointRows) panicked() error {
	if outcome := r.task.Wait(); outcome != nil && outcome.Panicked {
		return fmt.Errorf("the measure stream reader panicked: %v", outcome.PanicValue)
	}
	return nil
}
