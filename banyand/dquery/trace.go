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
	"slices"
	"time"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/trace"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/iter"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/logical"
	logical_trace "github.com/apache/skywalking-banyandb/pkg/query/logical/trace"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

type traceQueryProcessor struct {
	traceService trace.Service
	broadcaster  bus.Broadcaster
	scatterer    bus.Scatterer
	*queryService
	*bus.UnImplementedHealthyListener
}

func (p *traceQueryProcessor) Rev(ctx context.Context, message bus.Message) (resp bus.Message) {
	n := time.Now()
	now := n.UnixNano()
	queryCriteria, ok := message.Data().(*tracev1.QueryRequest)
	if !ok {
		resp = bus.NewMessage(bus.MessageID(now), common.NewError("invalid event data type"))
		return
	}
	if p.log.Debug().Enabled() {
		p.log.Debug().RawJSON("criteria", logger.Proto(queryCriteria)).Msg("received a query request")
	}

	plan, nodeSelectors, planErr := p.planQuery(queryCriteria)
	if planErr != nil {
		resp = bus.NewMessage(bus.MessageID(now), planErr)
		return
	}
	if queryCriteria.Trace {
		var tracer *query.Tracer
		var span *query.Span
		tracer, ctx = query.NewTracer(ctx, n.Format(time.RFC3339Nano))
		span, ctx = tracer.StartSpan(ctx, "distributed-%s", p.queryService.nodeID)
		span.Tag("plan", plan.String())
		span.Tagf("nodeSelectors", "%v", nodeSelectors)
		defer func() {
			data := resp.Data()
			switch d := data.(type) {
			case *tracev1.InternalQueryResponse:
				span.Stop()
				d.TraceQueryResult = tracer.ToProto()
			case *common.Error:
				span.Error(errors.New(d.Error()))
				span.Stop()
				resp = bus.NewMessage(bus.MessageID(now), &tracev1.QueryResponse{TraceQueryResult: tracer.ToProto()})
			default:
				panic("unexpected data type")
			}
		}()
	}
	te := plan.(executor.TraceExecutable)
	defer te.Close()
	resultIterator, err := te.Execute(executor.WithDistributedExecutionContext(ctx, &distributedContext{
		Broadcaster:   p.broadcaster,
		Scatterer:     chunkCapScatterer{Scatterer: p.scatterer, maxBytes: uint64(p.maxChunkBytes), maxRows: p.maxChunkRowsTrace},
		timeRange:     queryCriteria.TimeRange,
		nodeSelectors: nodeSelectors,
	}))
	if err != nil {
		p.log.Error().Err(err).RawJSON("req", logger.Proto(queryCriteria)).Msg("fail to execute the query plan")
		resp = bus.NewMessage(bus.MessageID(now), protector.QueryFailure(err, "execute the query plan for trace %s: %v", queryCriteria.Name, err))
		return
	}

	traces, err := BuildTracesFromResult(resultIterator, queryCriteria)
	if err != nil {
		p.log.Error().Err(err).Msg("fail to build traces from result")
		resp = bus.NewMessage(bus.MessageID(now), protector.QueryFailure(err, "fail to build traces from result: %v", err))
		return
	}
	resp = bus.NewMessage(bus.MessageID(now), &tracev1.InternalQueryResponse{InternalTraces: traces})
	if !queryCriteria.Trace && p.slowQuery > 0 {
		latency := time.Since(n)
		if latency > p.slowQuery {
			spanCount := 0
			for _, trace := range traces {
				spanCount += len(trace.Spans)
			}
			p.log.Warn().Dur("latency", latency).RawJSON("req", logger.Proto(queryCriteria)).Int("resp_count", spanCount).Msg("trace slow query")
		}
	}
	return
}

// planQuery analyzes the query and resolves the nodes it runs on.
func (p *traceQueryProcessor) planQuery(queryCriteria *tracev1.QueryRequest) (logical.Plan, map[string][]string, *common.Error) {
	var schemas []logical.Schema
	for _, group := range queryCriteria.Groups {
		meta := &commonv1.Metadata{
			Name:  queryCriteria.Name,
			Group: group,
		}
		ec, err := p.traceService.Trace(meta)
		if err != nil {
			return nil, nil, protector.QueryFailure(err, "fail to get execution context for trace %s: %v", meta.GetName(), err)
		}
		s, err := logical_trace.BuildSchema(ec.GetSchema(), ec.GetIndexRules())
		if err != nil {
			return nil, nil, protector.QueryFailure(err, "fail to build schema for trace %s: %v", meta.GetName(), err)
		}
		schemas = append(schemas, s)
	}

	plan, err := logical_trace.DistributedAnalyze(queryCriteria, schemas)
	if err != nil {
		return nil, nil, protector.QueryFailure(err, "fail to analyze the query request for trace %s: %v", queryCriteria.Name, err)
	}

	if p.log.Debug().Enabled() {
		p.log.Debug().Str("plan", plan.String()).Msg("query plan")
	}
	nodeSelectors := make(map[string][]string)
	for _, g := range queryCriteria.Groups {
		if gs, ok := p.traceService.LoadGroup(g); ok {
			if ns, exist := p.parseNodeSelector(queryCriteria.Stages, gs.GetSchema().ResourceOpts); exist {
				nodeSelectors[g] = ns
			} else if len(gs.GetSchema().ResourceOpts.Stages) > 0 {
				p.log.Error().Strs("req_stages", queryCriteria.Stages).Strs("default_stages", gs.GetSchema().GetResourceOpts().GetDefaultStages()).Msg("no stage found")
				return nil, nil, common.NewError("no stage found in request or default stages in resource opts")
			}
		} else {
			p.log.Error().RawJSON("req", logger.Proto(queryCriteria)).Msg("group not found")
			return nil, nil, common.NewError("group %s not found", g)
		}
	}
	if len(queryCriteria.Stages) > 0 && len(nodeSelectors) == 0 {
		p.log.Error().RawJSON("req", logger.Proto(queryCriteria)).Msg("no stage found")
		return nil, nil, common.NewError("no stage found")
	}
	return plan, nodeSelectors, nil
}

// BuildTracesFromResult builds traces from the result iterator.
func BuildTracesFromResult(resultIterator iter.Iterator[model.TraceResult], queryCriteria *tracev1.QueryRequest) ([]*tracev1.InternalTrace, error) {
	traces := make([]*tracev1.InternalTrace, 0)
	for {
		result, hasNext := resultIterator.Next()
		if result.Error != nil {
			return nil, result.Error
		}
		if !hasNext {
			break
		}
		traces = append(traces, buildInternalTrace(&result, queryCriteria))
	}
	return traces, nil
}

// buildInternalTrace converts one merged result into the trace of a response.
func buildInternalTrace(result *model.TraceResult, queryCriteria *tracev1.QueryRequest) *tracev1.InternalTrace {
	trace := &tracev1.InternalTrace{
		TraceId: result.TID,
		Spans:   make([]*tracev1.Span, 0),
	}
	// Rows are counted by span ID: the span bytes may be excluded.
	for i, spanID := range result.SpanIDs {
		var traceTags []*modelv1.Tag
		if result.Tags != nil && len(queryCriteria.TagProjection) > 0 {
			for _, tag := range result.Tags {
				if !slices.Contains(queryCriteria.TagProjection, tag.Name) {
					continue
				}
				if i < len(tag.Values) {
					traceTags = append(traceTags, &modelv1.Tag{
						Key:   tag.Name,
						Value: tag.Values[i],
					})
				}
			}
		}
		span := &tracev1.Span{
			Tags:   traceTags,
			SpanId: spanID,
		}
		if !queryCriteria.GetExcludeSpan() && i < len(result.Spans) {
			span.Span = result.Spans[i]
		}
		trace.Spans = append(trace.Spans, span)
	}
	return trace
}
