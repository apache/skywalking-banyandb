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
	"slices"
	"time"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	"github.com/apache/skywalking-banyandb/banyand/measure"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/tracelabels"
	vmeasure "github.com/apache/skywalking-banyandb/pkg/query/vectorized/measure"
	vecplan "github.com/apache/skywalking-banyandb/pkg/query/vectorized/measure/plan"
)

type measureQueryProcessor struct {
	measureService measure.Service
	broadcaster    bus.Broadcaster
	scatterer      bus.Scatterer
	*queryService
	*bus.UnImplementedHealthyListener
}

type measureVectorizedExecutionContext interface {
	VectorizedConfig() vmeasure.VectorizedConfig
}

type measureDistributedExecutable interface {
	executor.MeasureExecutable
	fmt.Stringer
	// RequiresSingleStage reports whether the plan's Agg is a
	// COUNT_DISTINCT that must resolve to exactly one lifecycle stage
	// (design §7.4) — distinct counts are not additive across stages.
	// The plan itself cannot check this (AnalyzeDistributed never
	// resolves node selectors), so Rev checks it here, after
	// buildNodeSelectors resolves them and before dispatch.
	RequiresSingleStage() bool
	// SetUnreplicated tells the plan which groups have no replicas.
	SetUnreplicated(groups map[string]bool)
}

func (p *measureQueryProcessor) Rev(ctx context.Context, message bus.Message) (resp bus.Message) {
	queryCriteria, ok := message.Data().(*measurev1.QueryRequest)
	batchRequest, batchMode := message.Data().(*vmeasure.BatchQueryRequest)
	var patterns []model.IndexedPattern
	if batchMode {
		queryCriteria = batchRequest.Request
		ok = queryCriteria != nil
		patterns = batchRequest.Patterns
	}
	n := time.Now()
	now := n.UnixNano()
	if !ok || len(queryCriteria.GetGroups()) == 0 {
		resp = bus.NewMessage(bus.MessageID(now), common.NewError("invalid event data type"))
		return
	}
	ml := p.log.Named("measure", queryCriteria.Groups[0], queryCriteria.Name)
	if e := ml.Debug(); e.Enabled() {
		e.RawJSON("req", logger.Proto(queryCriteria)).Msg("received a query event")
	}

	measureSchemas, measureIndexRules, vecCfg, loadErr := p.loadMeasureSchemas(queryCriteria)
	if loadErr != nil {
		resp = bus.NewMessage(bus.MessageID(now), common.NewError("%s", loadErr.Error()))
		return
	}
	plan, err := p.analyzeDistributedPlan(queryCriteria, measureSchemas, measureIndexRules, vecCfg, patterns...)
	if err != nil {
		resp = bus.NewMessage(bus.MessageID(now), protector.QueryFailure(err, "fail to analyze the query request for measure %s: %v", queryCriteria.Name, err))
		return
	}

	if e := ml.Debug(); e.Enabled() {
		e.Str("plan", plan.String()).Msg("query plan")
	}
	plan.SetUnreplicated(p.unreplicatedGroups(queryCriteria.Groups))
	nodeSelectors, selErr := p.buildNodeSelectors(queryCriteria, ml)
	if selErr != nil {
		resp = bus.NewMessage(bus.MessageID(now), common.NewError("%s", selErr.Error()))
		return
	}
	if len(queryCriteria.Stages) > 0 && len(nodeSelectors) == 0 {
		ml.Error().RawJSON("req", logger.Proto(queryCriteria)).Msg("no stage found")
		resp = bus.NewMessage(bus.MessageID(now), common.NewError("no stage found"))
		return
	}
	// COUNT_DISTINCT's decomposability condition (design §7.4) does not
	// extend across lifecycle stages: a distinct value can legitimately
	// recur in both a hot and a warm stage, so summing per-shard counts
	// from more than one resolved stage would double-count. The analyzer
	// cannot check this itself (AnalyzeDistributed never resolves node
	// selectors), so it is checked here, once stage resolution has
	// actually run.
	if stageErr := validateMeasureStages(plan, nodeSelectors); stageErr != nil {
		resp = bus.NewMessage(bus.MessageID(now), common.NewError("%s", stageErr.Error()))
		return
	}

	var tracer *query.Tracer
	var span *query.Span
	if queryCriteria.Trace {
		tracer, ctx = query.NewTracer(ctx, n.Format(time.RFC3339Nano))
		span, ctx = tracer.StartSpan(ctx, "distributed-%s", p.queryService.nodeID)
		span.Tag(tracelabels.TagPlan, plan.String())
		span.Tagf(tracelabels.TagNodeSelectors, "%v", nodeSelectors)
		defer func() {
			data := resp.Data()
			switch d := data.(type) {
			case *vecplan.BatchResult:
				d.TraceIterator(ctx)
				d.SetTraceFinalizer(func() *commonv1.Trace {
					return finishMeasureBatchTrace(ctx, tracer, span)
				})
			case *measurev1.QueryResponse:
				span.Stop()
				d.Trace = tracer.ToProto()
			case *common.Error:
				span.Error(errors.New(d.Error()))
				span.Stop()
			case error:
				span.Error(d)
				span.Stop()
			default:
				panic("unexpected data type")
			}
		}()
	}

	var scatterer bus.Scatterer = chunkCapScatterer{Scatterer: p.scatterer, maxBytes: uint64(p.maxChunkBytes), maxRows: p.maxChunkRowsMeasure}
	var nodes *executor.NodeProgress
	if batchMode {
		// Batch queries, unary and streamed, report the data nodes they read.
		nodes = &executor.NodeProgress{}
		scatterer = newNodeProgressScatterer(scatterer, nodes)
	}
	executionCtx := executor.WithDistributedExecutionContext(ctx, &distributedContext{
		Broadcaster:   p.broadcaster,
		Scatterer:     scatterer,
		timeRange:     queryCriteria.TimeRange,
		nodeSelectors: nodeSelectors,
	})
	var mIterator executor.MIterator
	batchPlan, supportsBatches := plan.(interface {
		ExecuteBatches(context.Context) (*vecplan.BatchResult, error)
	})
	switch {
	case supportsBatches:
		var result *vecplan.BatchResult
		result, err = batchPlan.ExecuteBatches(executionCtx)
		if err == nil {
			if batchMode {
				result.SetNodes(nodes)
				vmeasure.RecordBatchExecution(true)
				return bus.NewMessage(bus.MessageID(now), result)
			}
			vmeasure.RecordBatchExecution(false)
			mIterator, err = result.NativeIterator(executionCtx)
		}
	case batchMode:
		err = fmt.Errorf("measure plan does not support batch execution")
	default:
		mIterator, err = plan.Execute(executionCtx)
	}
	if err != nil {
		ml.Error().Err(err).Dur("latency", time.Since(n)).RawJSON("req", logger.Proto(queryCriteria)).Msg("fail to query")
		resp = bus.NewMessage(bus.MessageID(now), fmt.Errorf("fail to execute the query plan for measure %s: %w", queryCriteria.Name, err))
		return
	}
	defer func() {
		if err = mIterator.Close(); err != nil {
			ml.Error().Err(err).RawJSON("req", logger.Proto(queryCriteria)).Msg("fail to close the query plan")
			if span != nil {
				span.Error(fmt.Errorf("fail to close the query plan: %w", err))
			}
		}
	}()
	result, collectErr := collectNativeMeasureResult(ctx, tracer, mIterator)
	if collectErr != nil {
		return bus.NewMessage(bus.MessageID(now), collectErr)
	}

	qr := &measurev1.QueryResponse{DataPoints: result}
	if e := ml.Debug(); e.Enabled() {
		e.RawJSON("ret", logger.Proto(qr)).Msg("got a measure")
	}
	resp = bus.NewMessage(bus.MessageID(now), qr)
	if !queryCriteria.Trace && p.slowQuery > 0 {
		latency := time.Since(n)
		if latency > p.slowQuery {
			p.log.Warn().Dur("latency", latency).RawJSON("req", logger.Proto(queryCriteria)).Int("resp_count", len(result)).Msg("measure slow query")
		}
	}
	return
}

func finishMeasureBatchTrace(ctx context.Context, tracer *query.Tracer, span *query.Span) *commonv1.Trace {
	if ctxErr := ctx.Err(); ctxErr != nil {
		span.Error(ctxErr)
	}
	span.Stop()
	return tracer.ToProto()
}

func (p *measureQueryProcessor) loadMeasureSchemas(queryCriteria *measurev1.QueryRequest) (
	[]*databasev1.Measure, [][]*databasev1.IndexRule, vmeasure.VectorizedConfig, error,
) {
	var measureSchemas []*databasev1.Measure
	var measureIndexRules [][]*databasev1.IndexRule
	var vecCfg vmeasure.VectorizedConfig
	for groupIdx, g := range queryCriteria.Groups {
		meta := &commonv1.Metadata{Name: queryCriteria.Name, Group: g}
		ec, measureErr := p.measureService.Measure(meta)
		if measureErr != nil {
			return nil, nil, vecCfg, fmt.Errorf("fail to get execution context for measure %s: %w", meta.GetName(), measureErr)
		}
		measureSchemas = append(measureSchemas, ec.GetSchema())
		measureIndexRules = append(measureIndexRules, ec.GetIndexRules())
		vecEC, ok := ec.(measureVectorizedExecutionContext)
		if !ok {
			return nil, nil, vecCfg, fmt.Errorf("measure %s is not vectorized-capable", meta.GetName())
		}
		if groupIdx == 0 {
			vecCfg = vecEC.VectorizedConfig()
		}
	}
	return measureSchemas, measureIndexRules, vecCfg, nil
}

func (p *measureQueryProcessor) analyzeDistributedPlan(
	queryCriteria *measurev1.QueryRequest,
	measureSchemas []*databasev1.Measure,
	measureIndexRules [][]*databasev1.IndexRule,
	vecCfg vmeasure.VectorizedConfig, patterns ...model.IndexedPattern,
) (measureDistributedExecutable, error) {
	if len(measureSchemas) == 0 {
		return nil, fmt.Errorf("vec distributed plan requires at least one measure schema")
	}
	return vecplan.AnalyzeDistributed(queryCriteria, measureSchemas, measureIndexRules, vecCfg, patterns...)
}

func (p *measureQueryProcessor) unreplicatedGroups(groups []string) map[string]bool {
	unreplicated := make(map[string]bool, len(groups))
	for _, g := range groups {
		if gs, ok := p.measureService.LoadGroup(g); ok {
			unreplicated[g] = !hasReplicas(gs.GetSchema().GetResourceOpts())
		}
	}
	return unreplicated
}

// hasReplicas reports whether the group keeps copies of a shard in any lifecycle stage.
func hasReplicas(opts *commonv1.ResourceOpts) bool {
	return opts.GetReplicas() > 0 || slices.ContainsFunc(opts.GetStages(), func(stage *commonv1.LifecycleStage) bool {
		return stage.GetReplicas() > 0
	})
}

func (p *measureQueryProcessor) buildNodeSelectors(queryCriteria *measurev1.QueryRequest, ml *logger.Logger) (map[string][]string, error) {
	nodeSelectors := make(map[string][]string)
	for _, g := range queryCriteria.Groups {
		gs, ok := p.measureService.LoadGroup(g)
		if !ok {
			ml.Error().RawJSON("req", logger.Proto(queryCriteria)).Msg("group not found")
			return nil, fmt.Errorf("group %s not found", g)
		}
		ns, exist := p.parseNodeSelector(queryCriteria.Stages, gs.GetSchema().ResourceOpts)
		if exist {
			nodeSelectors[g] = ns
			continue
		}
		if len(gs.GetSchema().ResourceOpts.Stages) > 0 {
			ml.Error().Strs("req_stages", queryCriteria.Stages).Strs("default_stages", gs.GetSchema().GetResourceOpts().GetDefaultStages()).Msg("no stage found")
			return nil, fmt.Errorf("no stage found in request or default stages in resource opts")
		}
	}
	return nodeSelectors, nil
}

func collectNativeMeasureResult(ctx context.Context, tracer *query.Tracer, mIterator executor.MIterator) ([]*measurev1.DataPoint, error) {
	result := make([]*measurev1.DataPoint, 0)
	func() {
		var r int
		if tracer != nil {
			iterSpan, _ := tracer.StartSpan(ctx, "iterator")
			defer func() {
				iterSpan.Tag(tracelabels.TagRounds, fmt.Sprintf("%d", r))
				iterSpan.Tag(tracelabels.TagSize, fmt.Sprintf("%d", len(result)))
				iterSpan.Stop()
			}()
		}
		for mIterator.Next() {
			r++
			current := mIterator.Current()
			if len(current) > 0 {
				result = append(result, current[0].GetDataPoint())
			}
		}
	}()
	if source, hasErr := mIterator.(interface{ Err() error }); hasErr {
		if iterErr := source.Err(); iterErr != nil {
			return nil, fmt.Errorf("fail to execute query: %w", iterErr)
		}
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, fmt.Errorf("query canceled: %w", ctxErr)
	}
	return result, nil
}

func validateMeasureStages(plan measureDistributedExecutable, nodeSelectors map[string][]string) error {
	if !plan.RequiresSingleStage() {
		return nil
	}
	resolvedStages := 0
	for _, selectors := range nodeSelectors {
		resolvedStages += len(selectors)
	}
	if resolvedStages > 1 {
		return fmt.Errorf("COUNT_DISTINCT cannot be evaluated across more than one lifecycle stage; restrict the query to a single stage")
	}
	return nil
}
