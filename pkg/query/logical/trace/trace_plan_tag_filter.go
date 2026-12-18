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

package trace

import (
	"context"
	"fmt"
	"math"
	"time"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/iter"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/logical"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

var _ logical.UnresolvedPlan = (*unresolvedTraceTagFilter)(nil)

type unresolvedTraceTagFilter struct {
	startTime        time.Time
	endTime          time.Time
	ec               executor.TraceExecutionContext
	metadata         *commonv1.Metadata
	criteria         *modelv1.Criteria
	traceIDTagName   string
	spanIDTagName    string
	orderByTag       string
	indexRuleName    string
	timestampTagName string
	projectionTags   [][]*logical.Tag
	groupIndex       int
	excludeSpan      bool
}

func (uis *unresolvedTraceTagFilter) Analyze(s logical.Schema) (logical.Plan, error) {
	ctx := newTraceAnalyzerContext(s)
	entityList := s.EntityList()
	if ok, selectedRule := s.IndexRuleDefined(uis.indexRuleName); ok && len(selectedRule.GetTags()) > 0 {
		entityList = selectedRule.GetTags()[:len(selectedRule.GetTags())-1]
	}
	entityDict := make(map[string]int)
	entity := make([]*modelv1.TagValue, len(entityList))
	for idx, e := range entityList {
		entityDict[e] = idx
		// fill AnyEntry by default
		entity[idx] = pbv1.AnyTagValue
	}
	var err error
	var conditionTagNames []string
	var traceIDs []string
	var entities [][]*modelv1.TagValue
	var minVal, maxVal int64
	// For trace, we use skipping filter and capture entities for query optimization
	ctx.skippingFilter, entities, conditionTagNames, traceIDs, minVal, maxVal, err = buildTraceFilter(
		uis.criteria, s, entityDict, entity, uis.traceIDTagName, uis.spanIDTagName, uis.orderByTag)
	if err != nil {
		return nil, err
	}
	if uis.orderByTag == "" || uis.orderByTag == uis.timestampTagName {
		minVal = uis.startTime.UnixNano()
		maxVal = uis.endTime.UnixNano()
	}
	ctx.entities = entities

	// Initialize projectionTags even if no explicit projection tags are provided
	ctx.projectionTags = &model.TagProjection{
		Family: "", // Empty family name for trace
		Names:  make([]string, 0),
	}

	// Add explicitly requested projection tags
	if len(uis.projectionTags) > 0 {
		for i := range uis.projectionTags {
			for _, tag := range uis.projectionTags[i] {
				if tag.GetTagName() == uis.traceIDTagName || tag.GetTagName() == uis.spanIDTagName {
					continue
				}
				ctx.projectionTags.Names = append(ctx.projectionTags.Names, tag.GetTagName())
			}
		}
	}

	// Add entity tags to projection for row-level filtering
	// Entity tags are not in SIDX blocks (handled by series routing) but need to be
	// projected so they can be validated at the row level during span filtering
	ctx.projectionTags.Names = append(ctx.projectionTags.Names, entityList...)

	// Add tag names from filter conditions to projection
	var conditionSchema logical.Schema
	if len(conditionTagNames) > 0 {
		ctx.projectionTags.Names = append(ctx.projectionTags.Names, conditionTagNames...)
		tags := make([]*logical.Tag, len(conditionTagNames))
		for i, tagName := range conditionTagNames {
			tags[i] = logical.NewTag("", tagName)
		}
		var conditionTagRefs [][]*logical.TagRef
		conditionTagRefs, err = s.CreateTagRef(tags)
		if err != nil {
			return nil, err
		}
		conditionSchema = s.ProjTags(conditionTagRefs...)
	}

	// Deduplicate tag names and leave identity tags to response construction.
	ctx.projectionTags.Names = omitIdentityProjectionTagNames(deduplicateStrings(ctx.projectionTags.Names), uis.traceIDTagName, uis.spanIDTagName)

	// Create tag references if we have any projection tags
	if len(ctx.projectionTags.Names) > 0 {
		tags := make([]*logical.Tag, len(ctx.projectionTags.Names))
		for i := range ctx.projectionTags.Names {
			tags[i] = logical.NewTag("", ctx.projectionTags.Names[i])
		}
		var errProject error
		ctx.projTagsRefs, errProject = s.CreateTagRef(tags)
		if errProject != nil {
			return nil, errProject
		}
	}
	// Build tag filter and create matcher for SIDX
	var tagFilterMatcher model.TagFilterMatcher
	var tagFilter logical.TagFilter
	if uis.criteria != nil {
		var orderByTags []string
		if ok, indexRule := s.IndexRuleDefined(uis.indexRuleName); ok {
			orderByTags = indexRule.Tags
		}
		skippedTagNames := make([]string, 0, len(orderByTags)+2)
		skippedTagNames = append(skippedTagNames, uis.traceIDTagName, uis.spanIDTagName)
		skippedTagNames = append(skippedTagNames, orderByTags...)
		tagFilter, err = logical.BuildTagFilter(uis.criteria, entityDict, s, s, len(traceIDs) > 0, skippedTagNames...)
		if err != nil {
			return nil, err
		}
		// Get the decoder from the execution context (trace module)
		decoder := uis.ec.(model.TagValueDecoderProvider).GetTagValueDecoder()
		// Create tag filter matcher for SIDX
		tagFilterMatcher = logical.NewTagFilterMatcher(tagFilter, conditionSchema, decoder)
	}

	scan := uis.selectTraceScanner(ctx, uis.ec, traceIDs, minVal, maxVal, tagFilterMatcher)
	var plan logical.Plan = scan
	if uis.criteria != nil {
		spanIDFilter := buildSpanIDFilter(uis.criteria, uis.spanIDTagName)
		if len(traceIDs) > 0 || tagFilter != logical.DummyFilter || spanIDFilter != nil {
			// SIDX cannot evaluate span IDs, and applies tag filters only for ordered queries
			// without explicit trace IDs. Record both so Limit does not truncate before the post-filter.
			scan.hasSpanIDFilter = spanIDFilter != nil
			scan.hasTagFilter = tagFilter != logical.DummyFilter
			// create filter with a projected view
			plan = newTraceTagFilter(s.ProjTags(ctx.projTagsRefs...), plan, tagFilter, spanIDFilter)
		}
	}
	return plan, err
}

func (uis *unresolvedTraceTagFilter) selectTraceScanner(ctx *traceAnalyzeContext,
	ec executor.TraceExecutionContext, traceIDs []string, minVal, maxVal int64, tagFilterMatcher model.TagFilterMatcher,
) *localScan {
	return &localScan{
		timeRange:         timestamp.NewInclusiveTimeRange(uis.startTime, uis.endTime),
		schema:            ctx.s,
		projectionTagRefs: ctx.projTagsRefs,
		projectionTags:    ctx.projectionTags,
		metadata:          uis.metadata,
		skippingFilter:    ctx.skippingFilter,
		tagFilterMatcher:  tagFilterMatcher,
		entities:          ctx.entities,
		l:                 logger.GetLogger("query", "trace", "local-scan"),
		ec:                ec,
		traceIDs:          traceIDs,
		minVal:            minVal,
		maxVal:            maxVal,
		groupIndex:        uis.groupIndex,
		excludeSpan:       uis.excludeSpan,
	}
}

type traceAnalyzeContext struct {
	s              logical.Schema
	skippingFilter index.Filter
	projectionTags *model.TagProjection
	projTagsRefs   [][]*logical.TagRef
	entities       [][]*modelv1.TagValue
}

func newTraceAnalyzerContext(s logical.Schema) *traceAnalyzeContext {
	return &traceAnalyzeContext{
		s: s,
	}
}

// deduplicateStrings removes duplicate strings from a slice while preserving order.
func deduplicateStrings(strings []string) []string {
	seen := make(map[string]bool)
	var result []string
	for _, str := range strings {
		if !seen[str] {
			seen[str] = true
			result = append(result, str)
		}
	}
	return result
}

func omitIdentityProjectionTagNames(tagNames []string, traceIDTagName, spanIDTagName string) []string {
	result := make([]string, 0, len(tagNames))
	for _, tagName := range tagNames {
		if tagName == traceIDTagName || tagName == spanIDTagName {
			continue
		}
		result = append(result, tagName)
	}
	return result
}

// buildTraceFilter builds a filter for trace queries and returns both the filter and collected tag names.
// Unlike stream, trace only needs skipping filter.
// Returns min/max int64 values for the orderByTag if provided, otherwise returns math.MaxInt64, math.MinInt64.
func buildTraceFilter(criteria *modelv1.Criteria, s logical.Schema, entityDict map[string]int,
	entity []*modelv1.TagValue, traceIDTagName, spanIDTagName string, orderByTag string,
) (index.Filter, [][]*modelv1.TagValue, []string, []string, int64, int64, error) {
	if criteria == nil {
		return nil, [][]*modelv1.TagValue{entity}, nil, nil, math.MinInt64, math.MaxInt64, nil
	}
	// Create a map of valid tag names from the schema
	tagNames := make(map[string]bool)
	// For trace schema, tags are stored directly (no tag families)
	for tagName := range s.(*schema).common.TagSpecMap {
		tagNames[tagName] = true
	}

	filter, entities, collectedTagNames, traceIDs, minVal, maxVal, err := buildFilter(criteria, s, tagNames, entityDict, entity, traceIDTagName, spanIDTagName, orderByTag)
	return filter, entities, collectedTagNames, traceIDs, minVal, maxVal, err
}

var (
	_ logical.Plan             = (*traceTagFilterPlan)(nil)
	_ executor.TraceExecutable = (*traceTagFilterPlan)(nil)
)

type traceTagFilterPlan struct {
	s            logical.Schema
	parent       logical.Plan
	tagFilter    logical.TagFilter
	spanIDFilter *spanIDFilter
}

func (t *traceTagFilterPlan) Close() {
	t.parent.(executor.TraceExecutable).Close()
}

func newTraceTagFilter(s logical.Schema, parent logical.Plan, tagFilter logical.TagFilter, spanIDFilter *spanIDFilter) logical.Plan {
	return &traceTagFilterPlan{
		s:            s,
		parent:       parent,
		tagFilter:    tagFilter,
		spanIDFilter: spanIDFilter,
	}
}

func (t *traceTagFilterPlan) Execute(ctx context.Context) (iter.Iterator[model.TraceResult], error) {
	resultIterator, err := t.parent.(executor.TraceExecutable).Execute(ctx)
	if err != nil {
		return iter.Empty[model.TraceResult](), err
	}

	// Return a lazy filtering iterator that processes results on demand
	return &traceTagFilterIterator{
		sourceIterator: resultIterator,
		tagFilter:      t.tagFilter,
		schema:         t.s,
		spanIDFilter:   t.spanIDFilter,
	}, nil
}

// traceTagFilterIterator implements iter.Iterator[model.TraceResult] by lazily
// filtering results from the source iterator using the tag filter and spanID filter.
type traceTagFilterIterator struct {
	sourceIterator iter.Iterator[model.TraceResult]
	tagFilter      logical.TagFilter
	schema         logical.Schema
	spanIDFilter   *spanIDFilter
	err            error
}

func (tfti *traceTagFilterIterator) Next() (model.TraceResult, bool) {
	if tfti.err != nil {
		return model.TraceResult{Error: tfti.err}, false
	}

	for {
		result, hasNext := tfti.sourceIterator.Next()
		if result.Error != nil {
			// A failed read must not look like the end of the traces.
			tfti.err = result.Error
			return model.TraceResult{Error: tfti.err}, false
		}
		if !hasNext {
			return model.TraceResult{}, false
		}

		// If there are no spans, skip this result. Rows are counted by span ID: the span bytes may be excluded.
		if len(result.SpanIDs) == 0 {
			result.Charge.Release()
			continue
		}

		maxRows := len(result.SpanIDs)
		matched := false

		// Check each row to see if any matches the filter
		for rowIdx := 0; rowIdx < maxRows; rowIdx++ {
			// Skip this row if spanID filter exists and doesn't match
			if tfti.spanIDFilter != nil && !tfti.spanIDFilter.matchSpanID(result.SpanIDs[rowIdx]) {
				continue
			}

			// Create TagFamilies for this specific row
			family := &modelv1.TagFamily{
				Name: "",
				Tags: make([]*modelv1.Tag, 0, len(result.Tags)),
			}

			// Build the row by taking the value at rowIdx from each tag (if it exists)
			for _, tag := range result.Tags {
				if rowIdx < len(tag.Values) {
					family.Tags = append(family.Tags, &modelv1.Tag{
						Key:   tag.Name,
						Value: tag.Values[rowIdx],
					})
				}
			}

			tagFamilies := []*modelv1.TagFamily{family}
			ok, err := tfti.tagFilter.Match(logical.TagFamilies(tagFamilies), tfti.schema)
			if err != nil {
				tfti.err = err
				result.Charge.Release()
				return model.TraceResult{Error: err}, false
			}

			// If both spanID and tag filters match, return this result
			if ok {
				matched = true
				break
			}
		}

		if matched {
			return result, true
		}
		result.Charge.Release()

		// If no match, continue to the next result
	}
}

func (t *traceTagFilterPlan) String() string {
	return fmt.Sprintf("%s trace-tag-filter:%s", t.parent, t.tagFilter.String())
}

func (t *traceTagFilterPlan) Children() []logical.Plan {
	return []logical.Plan{t.parent}
}

func (t *traceTagFilterPlan) Schema() logical.Schema {
	return t.s
}

type spanIDFilter struct {
	targetSpanIDs []string
}

func newSpanIDFilter(spanIDs []string) *spanIDFilter {
	return &spanIDFilter{
		targetSpanIDs: spanIDs,
	}
}

func (sf *spanIDFilter) matchSpanID(spanID string) bool {
	for _, targetSpanID := range sf.targetSpanIDs {
		if spanID == targetSpanID {
			return true
		}
	}
	return false
}

func buildSpanIDFilter(criteria *modelv1.Criteria, spanIDTagName string) *spanIDFilter {
	if criteria == nil || spanIDTagName == "" {
		return nil
	}

	var hasSpanIDCondition bool
	var extractSpanIDs func(*modelv1.Criteria) []string
	extractSpanIDs = func(c *modelv1.Criteria) []string {
		if c == nil {
			return nil
		}

		switch c.GetExp().(type) {
		case *modelv1.Criteria_Condition:
			cond := c.GetCondition()
			if cond.Name == spanIDTagName && (cond.Op == modelv1.Condition_BINARY_OP_EQ || cond.Op == modelv1.Condition_BINARY_OP_IN) {
				hasSpanIDCondition = true
				return extractIDsFromCondition(cond)
			}
		case *modelv1.Criteria_Le:
			le := c.GetLe()
			var spanIDs []string
			if le.Left != nil {
				spanIDs = append(spanIDs, extractSpanIDs(le.Left)...)
			}
			if le.Right != nil {
				spanIDs = append(spanIDs, extractSpanIDs(le.Right)...)
			}
			return spanIDs
		}
		return nil
	}

	spanIDs := extractSpanIDs(criteria)
	if hasSpanIDCondition {
		return newSpanIDFilter(spanIDs)
	}
	return nil
}
