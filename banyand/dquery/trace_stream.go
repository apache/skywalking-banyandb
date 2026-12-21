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

package dquery

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

var _ bus.StreamListener = (*traceQueryProcessor)(nil)

// RevStream implements bus.StreamListener. It plans the query as Rev does and sends a
// *executor.StreamPlan, then every merged trace in an *tracev1.InternalQueryResponse of its own as soon
// as the merge completes it. The execution trace of a traced query comes last.
func (p *traceQueryProcessor) RevStream(ctx context.Context, message bus.Message, sink bus.Sink) (err error) {
	start := time.Now()
	queryCriteria, ok := message.Data().(*tracev1.QueryRequest)
	if !ok {
		return errors.New("invalid event data type")
	}
	plan, nodeSelectors, planErr := p.planQuery(queryCriteria)
	if planErr != nil {
		return executor.InvalidQuery(planErr)
	}
	var tracer *query.Tracer
	if queryCriteria.Trace {
		var span *query.Span
		tracer, ctx = query.NewTracer(ctx, start.Format(time.RFC3339Nano))
		span, ctx = tracer.StartSpan(ctx, "distributed-%s", p.queryService.nodeID)
		span.Tag("plan", plan.String())
		span.Tagf("nodeSelectors", "%v", nodeSelectors)
		defer func() {
			if err != nil {
				span.Error(err)
				return
			}
			span.Stop()
			err = sink.Send(ctx, bus.NewMessage(message.ID(), &tracev1.InternalQueryResponse{TraceQueryResult: tracer.ToProto()}))
		}()
	}
	nodes := &executor.NodeProgress{}
	streamPlan := &executor.StreamPlan{Semantics: traceStreamSemantics(queryCriteria, nodeSelectors), Nodes: nodes}
	if err = sink.Send(ctx, bus.NewMessage(message.ID(), streamPlan)); err != nil {
		return err
	}
	// A requester that wants smaller chunks gets its first trace sooner when the nodes send smaller ones too.
	limits := bus.ChunkLimitsFrom(ctx)
	scatterer := chunkCapScatterer{Scatterer: p.scatterer, maxBytes: uint64(p.maxChunkBytes), maxRows: p.maxChunkRowsTrace}
	if limits.MaxRows > 0 {
		scatterer.maxRows = min(scatterer.maxRows, limits.MaxRows)
	}
	if limits.MaxBytes > 0 {
		scatterer.maxBytes = min(scatterer.maxBytes, limits.MaxBytes)
	}
	te := plan.(executor.TraceExecutable)
	defer te.Close()
	spanCount := 0
	err = plan.(executor.TraceStreamExecutable).ExecuteStream(executor.WithDistributedExecutionContext(ctx, &distributedContext{
		Broadcaster:   p.broadcaster,
		Scatterer:     progressScatterer{Scatterer: scatterer, nodes: nodes},
		timeRange:     queryCriteria.TimeRange,
		nodeSelectors: nodeSelectors,
	}), func(result model.TraceResult) error {
		trace := buildInternalTrace(&result, queryCriteria)
		spanCount += len(trace.Spans)
		response := &tracev1.InternalQueryResponse{InternalTraces: []*tracev1.InternalTrace{trace}}
		return sink.Send(ctx, bus.NewMessage(message.ID(), response).WithCharge(result.Charge))
	})
	if err != nil {
		if ctx.Err() == nil {
			p.log.Error().Err(err).RawJSON("req", logger.Proto(queryCriteria)).Msg("fail to stream the trace query")
		}
		return fmt.Errorf("execute the query plan for trace %s: %w", queryCriteria.Name, err)
	}
	if latency := time.Since(start); !queryCriteria.Trace && p.slowQuery > 0 && latency > p.slowQuery {
		p.log.Warn().Dur("latency", latency).RawJSON("req", logger.Proto(queryCriteria)).Int("resp_count", spanCount).Msg("trace slow stream query")
	}
	return nil
}

// traceStreamSemantics tells whether merging trace IDs within runs of equal sort keys gives the unary
// result. It does when the trace ID is the sort key. In key order it does when every piece of a
// trace has one key, which needs a single group read from a single stage.
func traceStreamSemantics(queryCriteria *tracev1.QueryRequest, nodeSelectors map[string][]string) modelv1.StreamResultSemantics {
	if queryCriteria.GetOrderBy().GetIndexRuleName() == "" {
		return modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT
	}
	if len(queryCriteria.Groups) == 1 && len(nodeSelectors[queryCriteria.Groups[0]]) <= 1 {
		return modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT
	}
	return modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_TRACE_EQUAL_KEY_RUNS
}

// progressScatterer reports the opened and the finished node streams, and lets them end with the client.
type progressScatterer struct {
	bus.Scatterer
	nodes *executor.NodeProgress
}

func (s progressScatterer) Scatter(ctx context.Context, topic bus.Topic, message bus.Message, opts bus.ScatterOptions) ([]bus.NodeStream, error) {
	opts.CancelOnClose = true
	streams, err := s.Scatterer.Scatter(ctx, topic, message, opts)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", queue.ErrScatterFailed, err)
	}
	s.nodes.Opened(uint32(len(streams)))
	for i := range streams {
		streams[i] = &progressNodeStream{NodeStream: streams[i], nodes: s.nodes}
	}
	return streams, nil
}

type progressNodeStream struct {
	bus.NodeStream
	nodes    *executor.NodeProgress
	finished bool
}

func (s *progressNodeStream) Next(ctx context.Context) (bus.Message, error) {
	msg, err := s.NodeStream.Next(ctx)
	if errors.Is(err, io.EOF) && !s.finished {
		s.finished = true
		s.nodes.Finished()
	}
	return msg, err
}
