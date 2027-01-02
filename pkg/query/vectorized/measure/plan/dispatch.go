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

package plan

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sync/atomic"

	"github.com/pkg/errors"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/logical"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	measure "github.com/apache/skywalking-banyandb/pkg/query/vectorized/measure"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// Process-wide observability counter for parity testing. Tests assert
// HandledCount > 0 to prove dispatch fires.
//
// The counter is best-effort: under concurrent queries the deltas are
// accurate, but a test reading it across a workload may observe updates
// from unrelated queries. Snapshot via Load() before the test workload
// and compute the delta.
var handledCount atomic.Int64

// HandledCount returns the cumulative number of vec dispatch successes
// observed by this process.
func HandledCount() int64 { return handledCount.Load() }

// Dispatch is the G8d top-level entry into the vec measure subsystem.
//
// Called from banyand/query/processor.go before the row-path Analyze runs.
// When the request is eligible for the vec subsystem, Dispatch:
//
//  1. Analyzes the request into a VecPlan via plan.Analyze (G8b)
//  2. Resolves the remaining criteria + entity table the storage layer
//     needs: extractSeriesMatchers (non-index-mode) or the raw request
//     criteria (index mode) plus a measureFieldResolver, which the series
//     index evaluates via pkg/index/native/criteria.Filter -- no legacy-engine
//     query is built (NIDX-03 §5)
//  3. Calls ec.Query(ctx, opts) to obtain the MeasureQueryResult
//  4. Wraps the result as a vec PullOperator (BatchSourceFromBatchResult
//     fast path when available; BatchScan fallback otherwise) and installs
//     it on the leaf Scan node
//  5. Executes the plan via plan.Execute (G8c) to return an MIterator
//
// Dispatch is contract-bound to either return an iterator or surface a
// hard error — there is no fall-through.
//
// Eligibility gate (v1):
//   - request may carry GroupBy and/or Agg in any combination (group+agg,
//     scalar reduce, raw GroupBy); plan.Analyze auto-extends the
//     projection so the keys / agg field always resolve
//   - request may carry Top: the analyzer emits Scan → Top → Limit
//     (or Scan → GroupByAgg → Top → Limit) and BatchTop reproduces the
//     row path's top-N (G9a)
//   - a nil request.TimeRange is accepted: Dispatch normalises it to an
//     epoch→epoch window for row-path parity (G9c), so callers do not
//     need to pre-populate one
//   - hidden criteria tags (criteria tags absent from the projection)
//     are projected for storage-side filtering, then stripped at egress
//     by hiddenTagsMIterator so the wire format is byte-identical
//   - measureSchema and logicalSchema must be non-nil
func Dispatch(
	ctx context.Context,
	req *measurev1.QueryRequest,
	metadata *commonv1.Metadata,
	measureSchema *databasev1.Measure,
	logicalSchema logical.Schema,
	ec executor.MeasureExecutionContext,
	cfg measure.VectorizedConfig,
	emitPartial bool,
	skipProjectionValidation bool,
) (iter executor.MIterator, planStr string, err error) {
	result, planStr, err := DispatchBatches(ctx, req, metadata, measureSchema, logicalSchema, ec, cfg, emitPartial, skipProjectionValidation)
	if err != nil {
		return nil, planStr, err
	}
	iter, err = result.NativeIterator(ctx)
	return iter, planStr, err
}

// DispatchSeriesBatches executes a complete raw input for a QL plan that permits series ordering.
func DispatchSeriesBatches(ctx context.Context, req *measurev1.QueryRequest, metadata *commonv1.Metadata,
	measureSchema *databasev1.Measure, logicalSchema logical.Schema, ec executor.MeasureExecutionContext,
	cfg measure.VectorizedConfig, emitPartial, skipProjectionValidation bool, patterns ...native.TermSetRequest,
) (*BatchResult, string, error) {
	if req == nil || len(req.Groups) != 1 || req.OrderBy != nil || req.GroupBy != nil || req.Agg != nil || req.Top != nil ||
		req.Offset != 0 || req.Limit != math.MaxUint32 || emitPartial || measureSchema.GetIndexMode() {
		return nil, "", fmt.Errorf("vec dispatch: series order requires a complete local raw input")
	}
	return dispatchBatches(ctx, req, metadata, measureSchema, logicalSchema, ec, cfg, false, skipProjectionValidation, true, patterns...)
}

// DispatchBatches executes the native scan and reduction path without materializing DataPoints.
func DispatchBatches(ctx context.Context, req *measurev1.QueryRequest, metadata *commonv1.Metadata,
	measureSchema *databasev1.Measure, logicalSchema logical.Schema, ec executor.MeasureExecutionContext,
	cfg measure.VectorizedConfig, emitPartial, skipProjectionValidation bool, patterns ...native.TermSetRequest,
) (resultBatch *BatchResult, planStr string, err error) {
	return dispatchBatches(ctx, req, metadata, measureSchema, logicalSchema, ec, cfg, emitPartial, skipProjectionValidation, false, patterns...)
}

func dispatchBatches(ctx context.Context, req *measurev1.QueryRequest, metadata *commonv1.Metadata,
	measureSchema *databasev1.Measure, logicalSchema logical.Schema, ec executor.MeasureExecutionContext,
	cfg measure.VectorizedConfig, emitPartial, skipProjectionValidation, seriesOrder bool, patterns ...native.TermSetRequest,
) (resultBatch *BatchResult, planStr string, err error) {
	// emitPartial selects the BatchAggregation strategy when GroupBy/Agg is
	// in the plan: false → AggModeAll (single-node final reduce); true →
	// AggModeMap (G9f.2 distributed Map phase emitting typed-column
	// partials). The caller in banyand/query/processor.go sets emitPartial
	// from internalRequest.AggReturnPartial on the distributed path.
	ctx = vectorized.WithQueryMemoryTracker(ctx, int64(cfg.QueryMemoryMiB)*1024*1024)
	if emitPartial && skipProjectionValidation && req.GetAgg() != nil && len(req.GetGroups()) > 1 {
		// A group of a multi-group aggregation reduced across groups.
		req = partialAggRequest(req, measureSchema)
	}
	defer func() {
		if err == nil {
			handledCount.Add(1)
		}
	}()
	prepared, prepareErr := prepareBatchDispatch(req, metadata, measureSchema, logicalSchema, ec, emitPartial, skipProjectionValidation)
	if prepareErr != nil {
		return nil, "", prepareErr
	}
	p, scan, opts, hidden := prepared.plan, prepared.scan, prepared.options, prepared.hidden
	if seriesOrder {
		opts.Order = &index.OrderBy{Type: index.OrderByTypeSeries, Sort: modelv1.Sort_SORT_ASC}
	}
	// Without refunds a block is charged for good, so its order saves nothing.
	if agg := locateGroupByAgg(p); agg != nil && vectorized.QueryMemoryTracker(ctx, 0).Refunds() && aggregatesInAnyOrder(req, measureSchema, scan.BatchSchema) {
		opts.Order = &index.OrderBy{Type: index.OrderByTypeSeries, Sort: modelv1.Sort_SORT_ASC}
		agg.RankByTime = true
	}
	scan.Params.PatternRequests = patterns
	opts.PatternRequests = patterns
	// An empty entity set is an impossible selector, not a storage request
	// without its required series. Index-mode queries do not use entity sets.
	if !measureSchema.GetIndexMode() && len(opts.Entities) == 0 {
		empty := &batchSliceSource{schema: p.Schema()}
		resultBatch, err = NewBatchResult(ctx, empty, p.Schema(), cfg.BatchSize)
		return resultBatch, p.String(), err
	}
	allocationTracker := vectorized.QueryMemoryTracker(ctx, int64(cfg.QueryMemoryMiB)*1024*1024)
	ctx, allocationScope := query.WithAllocationScope(ctx, allocationTracker.Reserve, allocationTracker.Release)
	measure.RecordNativeLeafCall()
	result, queryErr := ec.Query(ctx, opts)
	if queryErr != nil {
		_ = allocationScope.Close()
		return nil, "", fmt.Errorf("vec dispatch: query measure: %w", queryErr)
	}
	if result == nil {
		_ = allocationScope.Close()
		// G9c #13: a typed-nil result is the row path's canonical empty
		// response. The row iterator (resultMIterator{result: nil}) reports
		// Next()==false immediately and Close()==nil, so the client
		// observes an empty []*measurev1.InternalDataPoint. Emit the same
		// empty MIterator directly. Hidden-tag egress strip (below) is
		// intentionally skipped here: an empty result has no DataPoints,
		// so there is nothing to strip.
		empty := &batchSliceSource{schema: p.Schema()}
		resultBatch, err = NewBatchResult(ctx, empty, p.Schema(), cfg.BatchSize)
		return resultBatch, p.String(), err
	}

	pool := vectorized.NewBatchPool(scan.BatchSchema, cfg.BatchSize)
	var source vectorized.PullOperator
	if br, ok := result.(model.MeasureBatchResult); ok {
		source = measure.NewBatchSourceFromBatchResult(br, scan.BatchSchema, pool, cfg.BatchSize)
	} else {
		source = measure.NewBatchScan(result, scan.BatchSchema, pool, cfg.BatchSize)
	}
	scan.Source = newAllocationScopeSource(&countedBatchSource{PullOperator: source}, allocationScope)

	iter, execErr := ExecuteBatches(ctx, p, cfg)
	if execErr != nil {
		_ = scan.Source.Close()
		// Execute closes the pipeline on Build/Init failure, which
		// closes the source, which releases result. No extra Release
		// here.
		return nil, "", fmt.Errorf("vec dispatch: execute: %w", execErr)
	}
	if !hidden.IsEmpty() {
		// Strip the projected-for-filtering hidden tags before
		// serialization so the wire bytes match a query without them.
		projected := newHiddenBatchProjection(iter, hidden)
		iter, execErr = NewBatchResult(ctx, projected, projected.OutputSchema(), cfg.BatchSize)
		if execErr != nil {
			return nil, "", execErr
		}
	}
	return iter, p.String(), nil
}

// dispatchPreparation is the storage-ready plan, without preparation scratch.
type dispatchPreparation struct {
	plan    VecPlan
	scan    *Scan
	hidden  logical.HiddenTagSet
	options model.MeasureQueryOptions
}

// prepareBatchDispatch returns before storage traversal, so request analysis and
// entity-resolution scratch do not enlarge the dispatch frame on that hot path.
func prepareBatchDispatch(req *measurev1.QueryRequest, metadata *commonv1.Metadata,
	measureSchema *databasev1.Measure, logicalSchema logical.Schema, ec executor.MeasureExecutionContext,
	emitPartial, skipProjectionValidation bool,
) (dispatchPreparation, error) {
	mode := measure.AggModeAll
	if emitPartial {
		mode = measure.AggModeMap
	}
	if req == nil {
		return dispatchPreparation{}, fmt.Errorf("vec dispatch: nil request")
	}
	// Top is handled by the vec subsystem: plan.Analyze emits
	// Scan → Top → Limit (or Scan → GroupByAgg → Top → Limit) and
	// BatchTop reproduces the row path's top-N (G9a).
	// GroupBy and Agg are handled by the vec subsystem in all three
	// shapes — group+agg, scalar reduce (Agg only), raw GroupBy (GroupBy
	// only). plan.Analyze auto-extends the projection so the GroupBy keys
	// and Agg field always materialize a column, so there is no
	// projection-coverage gate here anymore (G9b).
	// G9c #9: a nil TimeRange is NOT a fall-through. The row path does not
	// reject it — parseFields feeds criteria.GetTimeRange().GetBegin().AsTime()
	// into the index scan, and a nil *timestamppb.Timestamp resolves to the
	// Unix epoch (1970-01-01T00:00:00Z). The query then runs over the
	// degenerate [epoch, epoch] window and yields an empty result. The
	// scan.Params.TimeRange construction below mirrors that exactly
	// (req.GetTimeRange().GetBegin().AsTime() == epoch when TimeRange is
	// nil), so dispatch produces the row path's canonical empty response
	// directly instead of borrowing it.

	// Missing runtime context is a programming error — the caller
	// (banyand/query/processor.go::buildMeasureContext) must populate all
	// four. Surface it loudly.
	if measureSchema == nil || logicalSchema == nil || ec == nil || metadata == nil {
		return dispatchPreparation{}, fmt.Errorf("vec dispatch: missing runtime context (measureSchema/logicalSchema/ec/metadata)")
	}

	// G9c #11: projection validation. Unknown projection names surface a
	// descriptive error (test fixtures with WantErr=true assert it).
	//
	// skipProjectionValidation is set by the multi-measure caller after
	// it pre-validates against the UNION of all groups' schemas via
	// ValidateMultiGroupProjection — a tag/field present in any group's
	// schema is valid for the whole query, matching the row path's
	// mergeSchema(ss) semantics in measure_analyzer.Analyze. Running the
	// per-group validation here under multi-measure would reject the
	// schema-evolution case where one group has a tag the others lack
	// (the `multi_group_new_tag_field` integration fixture pins this).
	if !skipProjectionValidation {
		if projErr := validateProjectionParity(req, logicalSchema, measureSchema); projErr != nil {
			return dispatchPreparation{}, projErr
		}
	}

	// Hidden-tag detection: criteria may reference tags that are NOT in
	// the projection (they're needed only as filter inputs). Such tags
	// are projected so storage can evaluate the criteria, then stripped
	// at egress by hiddenTagsMIterator so the wire bytes stay identical
	// to a query without hidden criteria tags (the row path does the
	// same in unresolvedIndexScan.Analyze + resultMIterator).
	projectedTagNames := projectedNames(req.GetTagProjection())
	entityList := logicalSchema.EntityList()
	entityMap := make(map[string]int, len(entityList))
	entity := make([]*modelv1.TagValue, len(entityList))
	for idx, e := range entityList {
		entityMap[e] = idx
		entity[idx] = pbv1.AnyTagValue
	}
	familyNames := make([]string, 0, len(measureSchema.GetTagFamilies()))
	for _, tf := range measureSchema.GetTagFamilies() {
		familyNames = append(familyNames, tf.GetName())
	}
	hidden, hiddenExtras := logical.CollectHiddenCriteriaTags(
		req.GetCriteria(), projectedTagNames, entityMap, logicalSchema,
		func() []string { return familyNames },
	)
	// analyzeReq carries the hidden tags in its TagProjection so the Scan
	// materializes them for storage-side filtering; req itself is left
	// unchanged for the index.Query / opts wiring below.
	analyzeReq := augmentRequestWithHiddenTags(req, hiddenExtras)

	indexOrder, orderErr := resolveOrderBy(req.GetOrderBy(), logicalSchema)
	if orderErr != nil {
		return dispatchPreparation{}, orderErr
	}

	// Resolve the remaining criteria + entities the same way the row path's
	// inverted.BuildQuery did, before the native cutover: index mode passes
	// the request criteria through unchanged (entity tags stay as ordinary
	// _im_entity_tag_<tag> filter conditions); normal mode splits entity-tag
	// conditions into series matchers via extractSeriesMatchers, leaving only
	// the remaining filter for the resolver below.
	var criteria *modelv1.Criteria
	var entities [][]*modelv1.TagValue
	var extractErr error
	if measureSchema.GetIndexMode() {
		// Index mode does not extract entity conditions into series
		// matchers (an index-mode entity tag stays an ordinary
		// _im_entity_tag_<tag> filter condition), so the previous release's
		// BuildIndexModeQuery/buildIndexModeCriteria validation -- a
		// condition's tag must be either index-rule-backed or an entity
		// tag, and MATCH requires an index rule -- is not covered by
		// extractSeriesMatchers' checks below and must be run explicitly
		// here (NIDX-03 §5). criteria.Filter's FieldResolver-miss path is
		// deliberately permissive (ok=false reads as "no hits"/"unchanged
		// universe"), so without this the same conditions would silently
		// under- or un-filter instead of erroring.
		if validateErr := validateIndexModeCriteria(req.GetCriteria(), logicalSchema, entityMap); validateErr != nil {
			return dispatchPreparation{}, fmt.Errorf("vec dispatch: build query: %w", validateErr)
		}
		criteria = req.GetCriteria()
	} else {
		criteria, entities, _, extractErr = extractSeriesMatchers(req.GetCriteria(), logicalSchema, entityMap, entity)
	}
	if extractErr != nil {
		return dispatchPreparation{}, fmt.Errorf("vec dispatch: build query: %w", extractErr)
	}
	resolver := measureFieldResolver{schema: logicalSchema}

	// Build the structural plan tree from analyzeReq so the Scan's
	// BatchSchema + opts.TagProjection carry the hidden criteria tags.
	p, analyzeErr := Analyze(analyzeReq, measureSchema, mode, logicalSchema)
	if analyzeErr != nil {
		return dispatchPreparation{}, fmt.Errorf("vec dispatch: analyze: %w", analyzeErr)
	}
	scan := locateScan(p)
	if scan == nil {
		return dispatchPreparation{}, fmt.Errorf("vec dispatch: plan missing Scan node")
	}
	tr := timestamp.NewInclusiveTimeRange(
		req.GetTimeRange().GetBegin().AsTime(),
		req.GetTimeRange().GetEnd().AsTime(),
	)
	scan.Params.TimeRange = &tr
	scan.Params.Criteria = criteria
	scan.Params.Fields = resolver
	scan.Params.Entities = entities

	// Execute the storage query. The vec source is constructed from the
	// returned MeasureQueryResult and threaded into the Scan node.
	//
	// GroupBy/Agg must be threaded into opts so banyand/measure/query.go
	// rebuilds result.batchSchema with the same native typed columns the
	// analyzer baked into scan.BatchSchema. Mismatched halves (one side
	// native, the other passthrough) surface as a type-assert panic in
	// BatchAggregation.fold or a TypedColumn[T] mismatch in
	// BatchSourceFromBatchResult.AppendColumnRange.
	opts := model.MeasureQueryOptions{
		Name:            metadata.GetName(),
		TimeRange:       scan.Params.TimeRange,
		Entities:        entities,
		Criteria:        criteria,
		Fields:          resolver,
		Order:           indexOrder,
		GroupBy:         scan.Params.GroupBy,
		Agg:             scan.Params.Agg,
		TagProjection:   scan.Params.TagProjection,
		FieldProjection: scan.Params.FieldProjection,
		Limit:           scanLimit(req, measureSchema, indexOrder, scan),
	}
	return dispatchPreparation{plan: p, scan: scan, options: opts, hidden: hidden}, nil
}

// aggregatesInAnyOrder reports whether an aggregation can scan one series after the other. A time-ordered scan holds a
// block of every series whose time ranges overlap. A projected tag that is not a group key takes its value from the
// first row, so it needs the time order.
func aggregatesInAnyOrder(req *measurev1.QueryRequest, measureSchema *databasev1.Measure, input *vectorized.BatchSchema) bool {
	if req.GetAgg() == nil || req.GetOrderBy() != nil || req.GetGroupBy().GetTimeBucket() != nil || measureSchema.GetIndexMode() {
		return false
	}
	// The sum of decimals depends on the order they are added in, and the mean of a tag is one.
	if req.GetAgg().GetTagName() != "" && req.GetAgg().GetFunction() == modelv1.AggregationFunction_AGGREGATION_FUNCTION_MEAN {
		return false
	}
	for _, col := range input.Columns {
		// Different arrays share a group, which shows the first one.
		if col.Type == vectorized.ColumnTypeFloat64 || !measure.KeyComponentSupported(col.Type) {
			return false
		}
	}
	keyFamily, keys := distributedGroupByTagKey(req.GetGroupBy())
	for _, family := range req.GetTagProjection().GetTagFamilies() {
		for _, tag := range family.GetTags() {
			if family.GetName() != keyFamily || !slices.Contains(keys, tag) {
				return false
			}
		}
	}
	return true
}

// scanLimit returns how many rows the plan can use from the scan, offset plus limit, when only the Limit operator follows
// the scan and the order lets the storage stop early: a single group and no group-by, aggregation or top-N that could need
// rows beyond the limit. An index-mode scan qualifies with any order or none: any rows serve a limit, and storage picks
// the ones it reads cheapest instead of reading every matching document. A normal-mode scan qualifies only with an order
// by an index rule, whose series order the series index computes (storage then reads the limit as a number of data
// points); its time order does not use the index. It returns 0, meaning every row, for any other plan.
func scanLimit(req *measurev1.QueryRequest, measureSchema *databasev1.Measure, order *index.OrderBy, scan *Scan) int {
	normalWithoutIndexOrder := !measureSchema.GetIndexMode() && (order == nil || order.Type != index.OrderByTypeIndex)
	if len(req.GetGroups()) != 1 || normalWithoutIndexOrder ||
		scan.Params.GroupBy != nil || scan.Params.Agg != nil || req.GetTop() != nil {
		return 0
	}
	limit := req.GetLimit()
	if limit == 0 {
		limit = defaultLimit
	}
	if limit == math.MaxUint32 {
		return 0
	}
	total := uint64(req.GetOffset()) + uint64(limit)
	if total > math.MaxInt32 {
		return 0
	}
	return int(total)
}

// resolveOrderBy mirrors the row path's PushDownOrder optimizer rule.
// Empty index rule + UNSPECIFIED sort yields (nil, nil) so dispatch
// leaves opts.Order unset, matching the row path's no-order default.
// ParseOrderBy errors on an unknown index rule or one with NoSort=true —
// surface that error.
func resolveOrderBy(reqOrder *modelv1.QueryOrder, schema logical.Schema) (*index.OrderBy, error) {
	if reqOrder == nil {
		return nil, nil
	}
	parsed, err := logical.ParseOrderBy(schema, reqOrder.GetIndexRuleName(), reqOrder.GetSort())
	if err != nil {
		return nil, fmt.Errorf("vec dispatch: parse order_by: %w", err)
	}
	if parsed == nil {
		return nil, nil
	}
	out := &index.OrderBy{Sort: parsed.Sort, Index: parsed.Index, Type: index.OrderByTypeIndex}
	if parsed.Index == nil {
		out.Type = index.OrderByTypeTime
	}
	return out, nil
}

// locateScan walks a vec plan tree to find the leaf Scan node. Today there
// is exactly one Scan per plan (multi-measure merge is a G8 follow-up).
func locateScan(p VecPlan) *Scan {
	if s, ok := p.(*Scan); ok {
		return s
	}
	for _, c := range p.Children() {
		if s := locateScan(c); s != nil {
			return s
		}
	}
	return nil
}

func locateGroupByAgg(p VecPlan) *GroupByAgg {
	if g, ok := p.(*GroupByAgg); ok {
		return g
	}
	for _, c := range p.Children() {
		if g := locateGroupByAgg(c); g != nil {
			return g
		}
	}
	return nil
}

// projectedNames flattens a TagProjection into the {tagName -> struct{}}
// set used by logical.CollectHiddenCriteriaTags.
func projectedNames(tp *modelv1.TagProjection) map[string]struct{} {
	out := make(map[string]struct{})
	if tp == nil {
		return out
	}
	for _, tf := range tp.GetTagFamilies() {
		for _, t := range tf.GetTags() {
			out[t] = struct{}{}
		}
	}
	return out
}

// ValidateMultiGroupProjection is the multi-measure counterpart of the
// single-group validation Dispatch runs inline. A projected tag/field is
// accepted if it resolves in ANY group's schema/measure — mirroring the
// row path's measure_analyzer.Analyze, which calls mergeSchema(ss) to
// union the per-group schemas before validating the projection. Without
// this, a multi-measure query that projects a tag/field added to one
// group but not another (the classic schema-evolution case the
// `multi_group_new_tag_field` integration test pins) would be rejected
// per-group inside Dispatch even though the row path accepts it. Returns
// the same byte-identical error message ("<tag>: tag is not defined" /
// "field <name> not found in schema") as the single-group path so test
// fixtures and operator-facing errors match across the two routes.
func ValidateMultiGroupProjection(req *measurev1.QueryRequest, schemas []logical.Schema, measures []*databasev1.Measure) error {
	if tp := req.GetTagProjection(); tp != nil {
		for _, reqFamily := range tp.GetTagFamilies() {
			for _, name := range reqFamily.GetTags() {
				found := false
				for _, s := range schemas {
					if s != nil && s.FindTagSpecByName(name) != nil {
						found = true
						break
					}
				}
				if !found {
					return errors.Wrap(logical.ErrTagNotDefined, name)
				}
			}
		}
	}
	if fp := req.GetFieldProjection(); fp != nil && len(fp.GetNames()) > 0 {
		known := make(map[string]struct{})
		for _, m := range measures {
			for _, fs := range m.GetFields() {
				known[fs.GetName()] = struct{}{}
			}
		}
		for _, name := range fp.GetNames() {
			if _, ok := known[name]; !ok {
				return errors.Errorf("field %s not found in schema", name)
			}
		}
	}
	return nil
}

// validateProjectionParity raises the canonical WantErr=true projection
// errors the query fixtures assert:
//
//   - Tags are validated before fields.
//   - Tag projection is checked only when non-empty; each projected tag
//     (families in order, tags in order) is looked up schema-wide via the
//     TagSpec registry. The first miss returns errors.Wrap(
//     ErrTagNotDefined, tagName): "<tagName>: tag is not defined".
//   - Field projection is checked only when non-empty; the first name
//     absent from the Measure schema's fields returns errors.Errorf(
//     "field %s not found in schema", field).
//
// A nil error means every projected name resolves, so dispatch proceeds.
func validateProjectionParity(req *measurev1.QueryRequest, logicalSchema logical.Schema, m *databasev1.Measure) error {
	if tp := req.GetTagProjection(); tp != nil {
		for _, reqFamily := range tp.GetTagFamilies() {
			for _, name := range reqFamily.GetTags() {
				if logicalSchema.FindTagSpecByName(name) == nil {
					return errors.Wrap(logical.ErrTagNotDefined, name)
				}
			}
		}
	}
	if fp := req.GetFieldProjection(); fp != nil && len(fp.GetNames()) > 0 {
		// BuildSchema builds its field map from md.GetFields(), so the
		// Measure schema's field set is the authoritative lookup.
		known := make(map[string]struct{}, len(m.GetFields()))
		for _, fs := range m.GetFields() {
			known[fs.GetName()] = struct{}{}
		}
		for _, name := range fp.GetNames() {
			if _, ok := known[name]; !ok {
				return errors.Errorf("field %s not found in schema", name)
			}
		}
	}
	return nil
}

// countedBatchSource observes native leaf batches before reduction and pagination.
type countedBatchSource struct{ vectorized.PullOperator }

func (s *countedBatchSource) NextBatch(ctx context.Context) (*vectorized.RecordBatch, error) {
	batch, err := s.PullOperator.NextBatch(ctx)
	if batch != nil {
		measure.RecordNativeInputRows(uint64(batch.ActiveLen()))
	}
	return batch, err
}

// allocationScopeSource pins selected index allocations for every output view.
// Copies retain the same owner, so a multigroup merge cannot release residency
// merely by closing its already-drained group source.
type allocationScopeSource struct {
	vectorized.PullOperator
	owner  *allocationScopeOwner
	closed bool
}

func newAllocationScopeSource(source vectorized.PullOperator, scope *query.AllocationScope) *allocationScopeSource {
	owner := &allocationScopeOwner{scope: scope}
	owner.refs.Store(1)
	return &allocationScopeSource{PullOperator: source, owner: owner}
}

func (s *allocationScopeSource) NextBatch(ctx context.Context) (*vectorized.RecordBatch, error) {
	ctx = query.WithExistingAllocationScope(ctx, s.owner.scope)
	batch, err := s.PullOperator.NextBatch(ctx)
	if batch != nil {
		batch.Owners.Pin(s.owner)
	}
	return batch, err
}

func (s *allocationScopeSource) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	err := s.PullOperator.Close()
	s.owner.Release()
	return err
}

type allocationScopeOwner struct {
	scope *query.AllocationScope
	refs  atomic.Int64
}

func (o *allocationScopeOwner) Retain() { o.refs.Add(1) }
func (o *allocationScopeOwner) Release() {
	if o.refs.Add(-1) == 0 {
		_ = o.scope.Close()
	}
}
