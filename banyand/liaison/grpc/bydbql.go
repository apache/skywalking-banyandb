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

package grpc

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	propertyv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/property/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/liaison/pkg/auth"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/pkg/accesslog"
	"github.com/apache/skywalking-banyandb/pkg/bydbql"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query/ql"
	"github.com/apache/skywalking-banyandb/pkg/run"
)

type bydbQLService struct {
	bydbqlv1.UnimplementedBydbQLServiceServer
	queryAccessLog accesslog.Log
	l              *logger.Logger
	metrics        *metrics
	repo           metadata.Repo
	transformer    *bydbql.Transformer
	cache          *preparedCache
	planCache      *compiledPlanCache
	planSource     *entityRepoSchemaSource
	streamSvc      *streamService
	measureSvc     *measureService
	traceSvc       *traceService
	propertyServer *propertyServer
	// dumper tracks and periodically logs the top cache-miss and slow queries; it is
	// nil (its observe methods no-op) unless the periodic top-K log is enabled.
	dumper *topKDumper
	// paramMode decides how much of a slow query's bound parameters reaches the top-K
	// log. Redaction happens at the call site, so the tracker never holds a raw value;
	// see redactParams.
	paramMode     paramMode
	slowThreshold time.Duration
}

const bydbQLQueryFullMethod = "/banyandb.bydbql.v1.BydbQLService/Query"

// bydbQLCall is one BydbQL statement on its way through an RPC. It collects what is recorded when the RPC ends.
type bydbQLCall struct {
	start      time.Time
	req        *bydbqlv1.QueryRequest
	method     string
	fullMethod string
	// cacheResult tags the access-log entry with the prepared-statement cache
	// outcome so operators can find un-cached queries: entries logged under
	// "bydbql-miss" / "bydbql-bypass" are the ones that did not hit the cache.
	// A "reparse" is folded into "miss" here — it is a miss to anyone searching the
	// access log; only the top-K tracker cares about the distinction.
	cacheResult     string
	planCacheResult string
}

func (b *bydbQLService) startCall(req *bydbqlv1.QueryRequest, method, fullMethod string) *bydbQLCall {
	b.metrics.totalStarted.Inc(1, "", "bydbql", method)
	return &bydbQLCall{start: time.Now(), req: req, method: method, fullMethod: fullMethod}
}

// finishCall records the metrics, the slow query and the access log of an RPC that ended with err.
func (b *bydbQLService) finishCall(call *bydbQLCall, err error) {
	duration := time.Since(call.start)
	b.metrics.totalFinished.Inc(1, "", "bydbql", call.method)
	if err != nil {
		b.metrics.totalErr.Inc(1, "", "bydbql", call.method)
	}
	b.metrics.totalLatency.Inc(duration.Seconds(), "", "bydbql", call.method)

	if b.slowThreshold > 0 && duration > b.slowThreshold {
		b.metrics.bydbqlSlowQueryTotal.Inc(1)
		b.dumper.observeSlow(call.req.Query, duration, redactParams(b.paramMode, call.req.Params))
	}

	if b.queryAccessLog != nil {
		service := "bydbql"
		if call.cacheResult != "" {
			tag := call.cacheResult
			if tag == cacheResultReparse {
				tag = "miss"
			}
			service = "bydbql-" + tag
		}
		if call.planCacheResult != "" {
			service += "-plan-" + call.planCacheResult
		}
		if errAccessLog := b.queryAccessLog.WriteQuery(service, call.start, duration, call.req, err); errAccessLog != nil {
			b.l.Error().Err(errAccessLog).Msg("bydbql access log error")
		}
	}
}

func (b *bydbQLService) setLogger(log *logger.Logger) {
	b.l = log
}

func (b *bydbQLService) activeQueryAccessLog(root string, sampled bool) (err error) {
	if b.queryAccessLog, err = accesslog.
		NewFileLog(root, "bydbql-query-%s", 10*time.Minute, b.l, sampled); err != nil {
		return err
	}
	return nil
}

func (b *bydbQLService) Query(ctx context.Context, req *bydbqlv1.QueryRequest) (resp *bydbqlv1.QueryResponse, err error) {
	if hook := bydbQLPlanCacheHooks().Context; hook != nil {
		ctx = hook(ctx)
	}
	call := b.startCall(req, "query", bydbQLQueryFullMethod)
	defer func() { b.finishCall(call, err) }()
	result, rawPlan, planHandle, err := b.prepareCall(ctx, call)
	defer planHandle.Release()
	if err != nil {
		return nil, err
	}
	return b.executeNative(ctx, result, rawPlan)
}

// prepareCall prepares the statement (parsed once, cached), binds its parameters, transforms it to the native request
// and authorizes every group of that request. The caller releases the handle, also after an error.
func (b *bydbQLService) prepareCall(ctx context.Context, call *bydbQLCall) (*bydbql.TransformResult, *ql.RawPlan, *compiledPlanHandle, error) {
	req := call.req
	snapshot, _ := SnapshotFromContext(ctx)
	decisionSlot, hasDecisionSlot := postTransformDecisionFromContext(ctx)
	decisionObserved := false
	if !hasDecisionSlot {
		defer func() {
			if !decisionObserved {
				b.observeTransformedDecision(snapshot, call.fullMethod, DecisionAllow, DecisionReasonGranted)
			}
		}()
	}
	parseStart := time.Now()
	stmt, cacheResult, err := b.cache.getOrPrepare(req.Query)
	call.cacheResult = cacheResult
	if err != nil {
		return nil, nil, nil, status.Errorf(codes.InvalidArgument, "failed to parse query: %v", err)
	}
	// Track only re-parses, not first-ever compiles. Every template pays one unavoidable
	// cold-start compile; feeding those to the tracker both buries the real signal and,
	// once the distinct-template count passes bydbqlTopKSize, inflates every count through
	// Space-Saving's inheritance. The cache decides (it alone can), the caller acts.
	if cacheResult == cacheResultReparse {
		b.dumper.observeReparse(req.Query)
	}
	bound, err := stmt.Bind(req.Params)
	if err != nil {
		return nil, nil, nil, status.Errorf(codes.InvalidArgument, "failed to bind parameters: %v", err)
	}
	result, rawPlan, planHandle, planCacheResult, err := b.planQueryWithCache(ctx, stmt, bound)
	call.planCacheResult = planCacheResult
	if err != nil {
		return nil, nil, planHandle, planQueryStatus(err)
	}
	principal, _ := PrincipalFromContext(ctx)
	decision, reason := AuthorizeTransformedRequest(snapshot, principal, result.QueryRequest)
	if hasDecisionSlot {
		decisionSlot.decision = decision
		decisionSlot.reason = reason
	} else {
		decisionObserved = true
		b.observeTransformedDecision(snapshot, call.fullMethod, decision, reason)
	}
	if decision != DecisionAllow {
		return nil, nil, planHandle, decisionError(decision)
	}
	parseDuration := time.Since(parseStart)
	if dl := b.l.Debug(); dl.Enabled() {
		requestJSON, marshalErr := protojson.Marshal(result.QueryRequest)
		if marshalErr != nil {
			dl.Err(marshalErr).Msg("failed to marshal the request to json")
		} else {
			dl.Str("ql", req.Query).Str("plan_cache", planCacheResult).Stringer("type", result.Type).
				Str("to_request", string(requestJSON)).Stringer("duration", parseDuration).Msg("bydbql query")
		}
	}
	return result, rawPlan, planHandle, nil
}

// executeNative runs the native request of a transformed statement.
func (b *bydbQLService) executeNative(ctx context.Context, result *bydbql.TransformResult, rawPlan *ql.RawPlan) (*bydbqlv1.QueryResponse, error) {
	// A statement that asks for no row (LIMIT 0) is answered without running its request, which a native backend would read as
	// the default limit.
	if result.Empty {
		return emptyQueryResponse(result.Type), nil
	}

	// execute native request
	resp := &bydbqlv1.QueryResponse{}
	switch result.Type {
	case bydbql.QueryTypeStream:
		streamResponse, err := b.streamSvc.Query(ctx, result.QueryRequest.(*streamv1.QueryRequest))
		if err != nil {
			return nil, err
		}
		resp.Result = &bydbqlv1.QueryResponse_StreamResult{StreamResult: streamResponse}
	case bydbql.QueryTypeMeasure:
		measureResponse, err := b.queryQLMeasure(ctx, result.QueryRequest.(*measurev1.QueryRequest), rawPlan)
		if err != nil {
			return nil, err
		}
		resp.Result = &bydbqlv1.QueryResponse_MeasureResult{MeasureResult: measureResponse}
	case bydbql.QueryTypeTrace:
		traceResponse, err := b.traceSvc.Query(ctx, result.QueryRequest.(*tracev1.QueryRequest))
		if err != nil {
			return nil, err
		}
		resp.Result = &bydbqlv1.QueryResponse_TraceResult{TraceResult: traceResponse}
	case bydbql.QueryTypeTopN:
		topNResponse, err := b.measureSvc.TopN(ctx, result.QueryRequest.(*measurev1.TopNRequest))
		if err != nil {
			return nil, err
		}
		resp.Result = &bydbqlv1.QueryResponse_TopnResult{TopnResult: topNResponse}
	case bydbql.QueryTypeProperty:
		propertyResponse, err := b.queryQLProperty(ctx, result)
		if err != nil {
			return nil, err
		}
		resp.Result = &bydbqlv1.QueryResponse_PropertyResult{PropertyResult: propertyResponse}
	default:
		return nil, fmt.Errorf("unknown query type: %v", result.Type)
	}
	return resp, nil
}

// queryQLProperty runs a property query. A property request has no offset: the query asked for offset+limit rows, and the
// offset is skipped here.
func (b *bydbQLService) queryQLProperty(ctx context.Context, result *bydbql.TransformResult) (*propertyv1.QueryResponse, error) {
	response, err := b.propertyServer.Query(ctx, result.QueryRequest.(*propertyv1.QueryRequest))
	if err != nil {
		return nil, err
	}
	response.Properties = skipProperties(response.Properties, result.Offset)
	return response, nil
}

// skipProperties drops the first skip properties, or all of them when there are fewer.
func skipProperties(properties []*propertyv1.Property, skip uint32) []*propertyv1.Property {
	if skip == 0 {
		return properties
	}
	return properties[min(uint64(skip), uint64(len(properties))):]
}

// emptyQueryResponse is the response of a query of the type that selects no row, or nil for a type that never sets TransformResult.Empty.
func emptyQueryResponse(queryType bydbql.QueryType) *bydbqlv1.QueryResponse {
	switch queryType {
	case bydbql.QueryTypeStream:
		return &bydbqlv1.QueryResponse{Result: &bydbqlv1.QueryResponse_StreamResult{StreamResult: &streamv1.QueryResponse{}}}
	case bydbql.QueryTypeMeasure:
		return &bydbqlv1.QueryResponse{Result: &bydbqlv1.QueryResponse_MeasureResult{MeasureResult: &measurev1.QueryResponse{}}}
	case bydbql.QueryTypeTrace:
		return &bydbqlv1.QueryResponse{Result: &bydbqlv1.QueryResponse_TraceResult{TraceResult: &tracev1.QueryResponse{}}}
	case bydbql.QueryTypeProperty:
		return &bydbqlv1.QueryResponse{Result: &bydbqlv1.QueryResponse_PropertyResult{PropertyResult: &propertyv1.QueryResponse{}}}
	case bydbql.QueryTypeTopN:
		return nil
	}
	return nil
}

func (b *bydbQLService) planQuery(ctx context.Context, statement *bydbql.PreparedStatement,
	bound *bydbql.BoundQuery,
) (*bydbql.TransformResult, *ql.RawPlan, error) {
	template, err := b.transformer.CompileMeasure(ctx, statement)
	if err != nil {
		return nil, nil, err
	}
	if template == nil {
		result, transformErr := b.transformer.TransformBound(ctx, bound)
		return result, nil, transformErr
	}
	execution, err := b.transformer.BindMeasure(template, bound, ql.ExecutionNow())
	if err != nil {
		return nil, nil, err
	}
	return &bydbql.TransformResult{Type: bydbql.QueryTypeMeasure, QueryRequest: execution.Request}, execution.Plan, nil
}

func (b *bydbQLService) observeTransformedDecision(snapshot auth.Snapshot, fullMethod string, decision Decision, reason DecisionReason) {
	observer, observed := any(b.metrics).(DecisionObserver)
	if !observed {
		return
	}
	observeDecision(observer, snapshot, MethodPolicy{
		FullMethod: fullMethod,
		Permission: auth.PermissionDataRead,
		Access:     MethodAccessPermission,
		Scope:      ScopePostTransform,
	}, decision, reason)
}

// topKDumper tracks the top re-parsed and slow queries and, on a supervised goroutine,
// periodically logs the top-K, having first dropped whatever each tracker has not seen
// within its TTL. Entries expire by inactivity only: a query that keeps recurring keeps its
// accumulated count and peak. All methods are nil-safe, so the call sites need no guards
// when the top-K log is disabled (the dumper is nil).
type topKDumper struct {
	// reparse holds only templates the cache had already compiled once and had to
	// compile again. First-ever compiles are excluded at the call site, which is what
	// keeps this tracker near-empty on a healthy cluster — and therefore keeps its
	// counts exact, since Space-Saving only distorts them once it saturates.
	reparse *topK
	slow    *topK
	l       *logger.Logger
	cancel  context.CancelFunc
}

// newTopKDumper starts the trackers and the dump goroutine; a non-positive interval
// disables the feature and returns nil. Each tracker expires entries on its own TTL:
// a template nobody has re-parsed, or a query nobody has run slowly, for that long stops
// being reported. A non-positive TTL keeps that tracker's entries for the process lifetime.
func newTopKDumper(interval, reparseTTL, slowTTL time.Duration, l *logger.Logger) *topKDumper {
	if interval <= 0 {
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	d := &topKDumper{
		reparse: newTopK(bydbqlTopKSize, reparseTTL, nil),
		slow:    newTopK(bydbqlTopKSize, slowTTL, nil),
		l:       l, cancel: cancel,
	}
	run.Go(ctx, "liaison.grpc.bydbql.topk-dump", l, func(ctx context.Context) {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				d.dump()
			}
		}
	})
	return d
}

func (d *topKDumper) observeReparse(query string) {
	if d != nil {
		d.reparse.observe(query, 0, "")
	}
}

// observeSlow records a slow occurrence of query. params must already be redacted by the
// caller, which is what keeps raw parameter values out of the tracker's memory.
func (d *topKDumper) observeSlow(query string, dur time.Duration, params string) {
	if d != nil {
		d.slow.observe(query, dur, params)
	}
}

func (d *topKDumper) close() {
	if d != nil && d.cancel != nil {
		d.cancel()
	}
}

func (d *topKDumper) dump() {
	// No count threshold, same as the slow dump: the tracker is fed only re-parses, so
	// every entry already means the cache compiled a template it had compiled before.
	//
	// A threshold of 2 used to stand here as the ONLY thing separating thrashing from
	// cold starts, and it could not do that job. Cold-start misses were fed to the
	// tracker, and once the distinct-template count passed bydbqlTopKSize, Space-Saving's
	// "new key inherits the evicted minimum's count + 1" ratcheted every count to N/k.
	// Measured against SkyWalking OAP (2495 distinct templates, zero evictions, so every
	// true count was 1): 2495/128 = 19.5, all 128 slots reported 19-20, and every one of
	// them cleared the threshold. Excluding cold starts at the source fixes that at the
	// root; keeping the threshold on top of it would only re-hide the real re-parses the
	// exclusion just made visible.
	d.logTopK(d.reparse.snapshot(), 1, "top bydbql cache-miss queries", func(s topKSlot) string {
		return fmt.Sprintf("%q count=%d last_seen=%s", s.key, s.count, formatTopKTime(s.lastSeen))
	})
	// max_latency is a running peak, so it can outlive the condition that caused it by
	// as long as the TTL allows. max_latency_at dates it, and last_seen says when the
	// query last ran at all, which together separate a live problem from a stale peak.
	d.logTopK(d.slow.snapshotByLatency(), 1, "top bydbql slow queries", formatSlowTopKLine)
}

// formatSlowTopKLine renders one slow-query entry. The parameter field is named
// last_params, not params, because it is the sample of the most recent occurrence and not
// necessarily the one that produced max_latency. It is omitted entirely when empty, so a
// mode=none deployment shows no vestigial field.
func formatSlowTopKLine(s topKSlot) string {
	line := fmt.Sprintf("%q count=%d max_latency=%s max_latency_at=%s last_seen=%s",
		s.key, s.count, s.maxDur, formatTopKTime(s.maxDurAt), formatTopKTime(s.lastSeen))
	if s.params != "" {
		line += fmt.Sprintf(" last_params=[%s]", s.params)
	}
	return line
}

// formatTopKTime renders a tracker timestamp in the same layout the surrounding logs use.
func formatTopKTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}

// logTopK logs the entries with at least minCount occurrences, formatted by line.
func (d *topKDumper) logTopK(entries []topKSlot, minCount uint64, msg string, line func(topKSlot) string) {
	lines := formatTopK(entries, minCount, line)
	if len(lines) == 0 {
		return
	}
	d.l.Error().Strs("top", lines).Msg(msg)
}

// formatTopK renders the entries with at least minCount occurrences into log lines.
func formatTopK(entries []topKSlot, minCount uint64, line func(topKSlot) string) []string {
	lines := make([]string, 0, len(entries))
	for _, s := range entries {
		if s.count < minCount {
			continue
		}
		lines = append(lines, line(s))
	}
	return lines
}

func (b *bydbQLService) closeQueryAccessLog() {
	closeAccessLog(b.queryAccessLog)
}
