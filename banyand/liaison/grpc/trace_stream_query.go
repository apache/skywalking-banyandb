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
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

const (
	defaultTraceQueryLimit uint32 = 20
	defaultTraceStreamRows uint32 = 256

	streamQueryMethod = "stream_query"
)

var traceStreamEvents = streamEvents[*tracev1.Trace]{
	header: func(h *modelv1.StreamHeader) proto.Message {
		return &tracev1.StreamQueryResponse{Event: &tracev1.StreamQueryResponse_Header{Header: h}}
	},
	chunk: func(traces []*tracev1.Trace) proto.Message {
		return &tracev1.StreamQueryResponse{Event: &tracev1.StreamQueryResponse_Chunk{Chunk: &tracev1.TraceChunk{Traces: traces}}}
	},
	progress: func(p *modelv1.StreamProgress) proto.Message {
		return &tracev1.StreamQueryResponse{Event: &tracev1.StreamQueryResponse_Progress{Progress: p}}
	},
	trailer: func(t *modelv1.StreamTrailer) proto.Message {
		return &tracev1.StreamQueryResponse{Event: &tracev1.StreamQueryResponse_Trailer{Trailer: t}}
	},
}

// StreamQuery runs the query of Query and sends its traces as the merge completes them.
func (s *traceService) StreamQuery(request *tracev1.StreamQueryRequest, stream tracev1.TraceService_StreamQueryServer) error {
	start := time.Now()
	req := request.GetQuery()
	if req == nil {
		return status.Error(codes.InvalidArgument, "query request is nil")
	}
	return s.streamQuery(stream.Context(), req, traceStreamCall{
		start:   start,
		options: request.GetOptions(),
		events:  traceStreamEvents,
		send:    func(event proto.Message) error { return stream.Send(event.(*tracev1.StreamQueryResponse)) },
	})
}

// traceStreamCall is how one RPC delivers the result of a streamed trace query.
type traceStreamCall struct {
	start   time.Time
	options *modelv1.StreamOptions
	send    func(proto.Message) error
	events  streamEvents[*tracev1.Trace]
	// empty is set when the statement asks for no row. A request has no way to say so: its limit of zero is the default.
	empty bool
}

// streamQuery runs an authorized query and sends its events with the call.
func (s *traceService) streamQuery(ctx context.Context, req *tracev1.QueryRequest, call traceStreamCall) (err error) {
	if call.options.GetStreamDeduplicationWindow() != nil {
		return status.Error(codes.InvalidArgument, "stream_deduplication_window applies to stream queries only")
	}
	var limit uint32
	if !call.empty {
		if limit = req.GetLimit(); limit == 0 {
			limit = defaultTraceQueryLimit
		}
		var release func()
		if ctx, release, err = admitStreamQuery(ctx, s.queryBudget, limit, req.GetOffset()); err != nil {
			return err
		}
		defer release()
	}
	releaseGroups, err := s.groupRepo.acquireGroups(req.Groups)
	if err != nil {
		return err
	}
	defer releaseGroups()
	for _, g := range req.Groups {
		s.metrics.totalStarted.Inc(1, g, "trace", streamQueryMethod)
	}
	defer func() { s.recordStreamQuery(req, call.start, err) }()
	if req.GetTimeRange() == nil {
		req.TimeRange = timestamp.DefaultTimeRange
	}
	if err = timestamp.CheckTimeRange(req.GetTimeRange()); err != nil {
		return status.Errorf(codes.InvalidArgument, "%v is invalid :%s", req.GetTimeRange(), err)
	}

	sender := newStreamSender(ctx, s.l, s.streamSendTimeout(), call.send)
	defer sender.close()
	out := &resultStream[*tracev1.Trace]{
		start:    call.start,
		events:   call.events,
		sender:   sender,
		settings: newStreamSettings(call.options, defaultTraceStreamRows),
		limit:    uint64(limit),
	}
	return streamScanStatus(ctx, s.streamTraces(ctx, req, out))
}

func (s *traceService) streamSendTimeout() time.Duration {
	if s.sendTimeout > 0 {
		return s.sendTimeout
	}
	return defaultStreamSendTimeout
}

func (s *traceService) recordStreamQuery(req *tracev1.QueryRequest, start time.Time, err error) {
	duration := time.Since(start)
	for _, g := range req.Groups {
		s.metrics.totalFinished.Inc(1, g, "trace", streamQueryMethod)
		if err != nil {
			s.metrics.totalErr.Inc(1, g, "trace", streamQueryMethod)
		}
		s.metrics.totalLatency.Inc(duration.Seconds(), g, "trace", streamQueryMethod)
	}
	if s.queryAccessLog != nil {
		if errAccessLog := s.queryAccessLog.WriteQuery("trace", start, duration, req, err); errAccessLog != nil {
			s.l.Error().Err(errAccessLog).Msg("query access log error")
		}
	}
}

// streamTraces gates and runs the query, sending every event from the header to the trailer.
func (s *traceService) streamTraces(ctx context.Context, req *tracev1.QueryRequest, out *resultStream[*tracev1.Trace]) (err error) {
	var tracer *query.Tracer
	var span *query.Span
	if req.Trace {
		tracer, _ = query.NewTracer(ctx, out.start.Format(time.RFC3339Nano))
		span, _ = tracer.StartSpan(ctx, "trace-grpc")
		span.Tag("request", convert.BytesToString(logger.Proto(req)))
	}
	// executionTrace completes the execution trace of the trailer. nodeTrace is missing when nothing was scanned.
	executionTrace := func(nodeTrace *commonv1.Trace) *commonv1.Trace {
		if span == nil {
			return nil
		}
		span.Tagf("response_trace_count", "%d", out.rows)
		if nodeTrace != nil {
			span.AddSubTrace(nodeTrace)
		}
		span.Stop()
		return tracer.ToProto()
	}

	traceReg := schemaRevisionRegistry(s.metadataRepo)
	gatedStatuses, shortCircuit := checkQueryGate(req.Groups, req.Name, req.GroupModRevisions,
		func(name, group string) (int64, bool) {
			loc, ok := s.entityRepo.getLocator(identity{name: name, group: group})
			return resolveQueryGateRevision(traceReg, schema.KindTrace, group, name, loc.ModRevision, ok)
		}, s.maxWaitDuration)
	recordQueryGateStatuses(s.metrics, rpcLabelTraceStreamQuery, gatedStatuses)
	// The limit is zero only for a statement that asks for no row.
	if shortCircuit || out.limit == 0 || s.applyClamp(req) {
		// Nothing is scanned, and the empty result is the one of the unary query.
		if err = out.sendHeader(ctx, gatedStatuses, true, modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT); err != nil {
			return err
		}
		return out.sender.send(ctx, out.events.trailer(&modelv1.StreamTrailer{
			Stats:            &modelv1.StreamStats{DurationMs: uint64(time.Since(out.start).Milliseconds())},
			TraceQueryResult: executionTrace(nil),
			Completion:       modelv1.StreamCompletion_STREAM_COMPLETION_SHORT_CIRCUITED,
		}))
	}

	// One message is prefetched. It waits with the charge of its producer, which the rows take over when they are added.
	streams, err := s.broadcaster.Scatter(ctx, data.TopicTraceQuery, bus.NewMessage(bus.MessageID(out.start.UnixNano()), req),
		bus.ScatterOptions{Prefetch: 1, MaxChunkRows: out.settings.maxRows, MaxChunkBytes: out.settings.maxBytes})
	if err != nil {
		return fmt.Errorf("%w: %w", queue.ErrScatterFailed, err)
	}
	for _, ns := range streams {
		defer ns.Close()
	}
	if len(streams) != 1 {
		return fmt.Errorf("a local query must have one stream, got %d", len(streams))
	}
	nodeTrace, err := s.relayTraces(ctx, req, gatedStatuses, streams[0], out)
	if err != nil {
		return err
	}
	stats, completion, err := out.finish(ctx)
	if err != nil {
		return err
	}
	return out.sender.send(ctx, out.events.trailer(&modelv1.StreamTrailer{
		Stats: stats, TraceQueryResult: executionTrace(nodeTrace), Completion: completion,
	}))
}

// relayTraces sends the header once the query is planned and then its traces, until the query ends or the limit is
// reached. A traced query is read to its end, because its execution trace comes last.
func (s *traceService) relayTraces(ctx context.Context, req *tracev1.QueryRequest, statuses map[string]modelv1.Status,
	source bus.NodeStream, out *resultStream[*tracev1.Trace],
) (*commonv1.Trace, error) {
	first, err := source.Next(ctx)
	if err != nil {
		return nil, err
	}
	plan, ok := first.Data().(*executor.StreamPlan)
	if !ok {
		return nil, fmt.Errorf("unexpected first message %T of a streamed query", first.Data())
	}
	out.nodes = plan.Nodes
	if err = out.sendHeader(ctx, statuses, false, plan.Semantics); err != nil {
		return nil, err
	}
	var nodeTrace *commonv1.Trace
	for {
		msg, nextErr := out.next(ctx, source)
		if errors.Is(nextErr, io.EOF) {
			return nodeTrace, nil
		}
		if nextErr != nil {
			return nil, nextErr
		}
		resp, isResponse := msg.Data().(*tracev1.InternalQueryResponse)
		if !isResponse {
			return nil, fmt.Errorf("unexpected message %T of a streamed query", msg.Data())
		}
		if resp.TraceQueryResult != nil {
			nodeTrace = resp.TraceQueryResult
		}
		out.held = msg.Charge()
		for _, trace := range buildTracesFromInternal(resp.InternalTraces, req.GetExcludeSpan()) {
			if out.limitReached() {
				break
			}
			if err = out.add(ctx, trace); err != nil {
				return nil, err
			}
		}
		out.held.Release()
		if out.limitReached() {
			if err = out.flush(ctx); err != nil {
				return nil, err
			}
			if !req.Trace {
				return nil, nil
			}
		}
	}
}
