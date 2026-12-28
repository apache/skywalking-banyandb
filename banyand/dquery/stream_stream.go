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
	"time"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
)

var _ bus.StreamListener = (*streamQueryProcessor)(nil)

// RevStream implements bus.StreamListener. It plans the stream query, sends a
// *executor.StreamPlan, and streams merged elements lazily as *streamv1.QueryResponse
// messages. When tracing is enabled, a trailing response carries the execution trace.
func (p *streamQueryProcessor) RevStream(ctx context.Context, message bus.Message, sink bus.Sink) (err error) {
	start := time.Now()
	var (
		queryCriteria *streamv1.QueryRequest
		dedupWindow   *modelv1.StreamDeduplicationWindow
	)
	switch req := message.Data().(type) {
	case *streamv1.StreamQueryRequest:
		if req.GetQuery() == nil {
			return executor.InvalidQuery(errors.New("query request is nil"))
		}
		queryCriteria = req.GetQuery()
		dedupWindow = req.GetOptions().GetStreamDeduplicationWindow()
	case *streamv1.QueryRequest:
		queryCriteria = req
	default:
		return errors.New("invalid event data type")
	}
	if dedupWindow != nil && queryCriteria.GetOrderBy().GetIndexRuleName() != "" {
		return executor.InvalidQuery(errors.New("stream_deduplication_window requires timestamp order"))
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
			err = sink.Send(ctx, bus.NewMessage(message.ID(), &streamv1.QueryResponse{Trace: tracer.ToProto()}))
		}()
	}
	nodes := &executor.NodeProgress{}
	semantics := modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT
	if dedupWindow != nil {
		semantics = modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_STREAM_TIMESTAMP_WINDOW
	}
	streamPlan := &executor.StreamPlan{Semantics: semantics, Nodes: nodes}
	if err = sink.Send(ctx, bus.NewMessage(message.ID(), streamPlan)); err != nil {
		return err
	}
	limits := bus.ChunkLimitsFrom(ctx)
	scatterer := chunkCapScatterer{Scatterer: p.scatterer, maxBytes: uint64(p.maxChunkBytes), maxRows: p.maxChunkRowsStream}
	if limits.MaxRows > 0 {
		scatterer.maxRows = min(scatterer.maxRows, limits.MaxRows)
	}
	if limits.MaxBytes > 0 {
		scatterer.maxBytes = min(scatterer.maxBytes, limits.MaxBytes)
	}
	se := plan.(executor.StreamCloser)
	defer se.Close()
	rowCount := 0
	err = plan.(executor.StreamStreamExecutable).ExecuteStream(executor.WithDistributedExecutionContext(ctx, &distributedContext{
		Broadcaster:   p.broadcaster,
		Scatterer:     newNodeProgressScatterer(clientScatterer{scatterer}, nodes),
		timeRange:     queryCriteria.TimeRange,
		nodeSelectors: nodeSelectors,
	}), dedupWindow, func(res executor.StreamElementResult) error {
		rowCount += len(res.Elements)
		return sink.Send(ctx, bus.NewMessage(message.ID(), &streamv1.QueryResponse{
			Elements: res.Elements,
		}).WithCharge(res.Charge))
	})
	if err != nil {
		if ctx.Err() == nil {
			p.log.Error().Err(err).RawJSON("req", logger.Proto(queryCriteria)).Msg("fail to stream the stream query")
		}
		return fmt.Errorf("execute the query plan for stream %s: %w", queryCriteria.Name, err)
	}
	if latency := time.Since(start); !queryCriteria.Trace && p.slowQuery > 0 && latency > p.slowQuery {
		p.log.Warn().Dur("latency", latency).RawJSON("req", logger.Proto(queryCriteria)).Int("resp_count", rowCount).Msg("stream slow stream query")
	}
	return nil
}
