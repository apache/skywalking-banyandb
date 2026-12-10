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

var (
	_ logical.Plan             = (*localScan)(nil)
	_ logical.Sorter           = (*localScan)(nil)
	_ logical.VolumeLimiter    = (*localScan)(nil)
	_ executor.TraceExecutable = (*localScan)(nil)
)

type localScan struct {
	schema            logical.Schema
	skippingFilter    index.Filter
	tagFilterMatcher  model.TagFilterMatcher
	result            model.TraceQueryResult
	ec                executor.TraceExecutionContext
	order             *logical.OrderBy
	metadata          *commonv1.Metadata
	l                 *logger.Logger
	projectionTags    *model.TagProjection
	timeRange         timestamp.TimeRange
	projectionTagRefs [][]*logical.TagRef
	entities          [][]*modelv1.TagValue
	traceIDs          []string
	maxTraceSize      int
	minVal            int64
	maxVal            int64
	groupIndex        int
	hasSpanIDFilter   bool
	hasTagFilter      bool
	excludeSpan       bool
}

func (i *localScan) Close() {
	if i.result != nil {
		i.result.Release()
	}
}

// Limit caps the scan at maxVal traces unless a post-filter could reject candidates.
// It relies on Sort being pushed down first: SIDX applies the tag filter only with an order and no explicit trace IDs.
func (i *localScan) Limit(maxVal int) {
	if !i.hasSpanIDFilter && (!i.hasTagFilter || (len(i.traceIDs) == 0 && i.order != nil)) {
		i.maxTraceSize = maxVal
	}
}

func (i *localScan) Sort(order *logical.OrderBy) {
	i.order = order
}

func (i *localScan) Execute(ctx context.Context) (iter.Iterator[model.TraceResult], error) {
	select {
	case <-ctx.Done():
		return iter.Empty[model.TraceResult](), ctx.Err()
	default:
	}

	// If we don't have a result yet, execute the query
	if i.result == nil {
		var orderBy *index.OrderBy
		if i.order != nil {
			orderBy = &index.OrderBy{
				Index: i.order.Index,
				Sort:  i.order.Sort,
			}
		}
		var err error
		if i.result, err = i.ec.Query(ctx, model.TraceQueryOptions{
			Name:           i.metadata.GetName(),
			TimeRange:      &i.timeRange,
			SkippingFilter: i.skippingFilter,
			TagFilter:      i.tagFilterMatcher,
			Order:          orderBy,
			TagProjection:  i.projectionTags,
			Entities:       i.entities,
			MaxTraceSize:   i.maxTraceSize,
			TraceIDs:       i.traceIDs,
			MinVal:         i.minVal,
			MaxVal:         i.maxVal,
			ExcludeSpan:    i.excludeSpan,
		}); err != nil {
			return iter.Empty[model.TraceResult](), err
		}
		if i.result == nil {
			return iter.Empty[model.TraceResult](), nil
		}
	}

	// Return a custom iterator that continuously pulls from i.result
	var projectionTagNames []string
	if i.projectionTags != nil {
		projectionTagNames = i.projectionTags.Names
	}
	return &traceResultIterator{result: i.result, groupIndex: i.groupIndex, projectionTags: projectionTagNames}, nil
}

// traceResultIterator implements iter.Iterator[model.TraceResult] by continuously
// calling Pull() on the TraceQueryResult until it returns nil or encounters an error.
type traceResultIterator struct {
	result         model.TraceQueryResult
	err            error
	projectionTags []string
	groupIndex     int
}

func (tri *traceResultIterator) Next() (model.TraceResult, bool) {
	if tri.err != nil || tri.result == nil {
		return model.TraceResult{}, false
	}

	traceResult := tri.result.Pull()
	if traceResult == nil {
		return model.TraceResult{}, false
	}

	// Check if the result contains an error
	if traceResult.Error != nil {
		tri.err = traceResult.Error
		return *traceResult, false
	}

	// Set the group index
	traceResult.GroupIndex = tri.groupIndex

	// Ensure all projection tags are present with null values for missing tags
	if len(tri.projectionTags) > 0 {
		traceResult.Tags = tri.fillMissingTags(traceResult.Tags)
	}

	return *traceResult, true
}

func (i *localScan) String() string {
	return fmt.Sprintf("TraceScan: startTime=%d,endTime=%d,Metadata{group=%s,name=%s},conditions=%s; projection=%s; orderBy=%s; limit=%d",
		i.timeRange.Start.Unix(), i.timeRange.End.Unix(), i.metadata.GetGroup(), i.metadata.GetName(),
		i.skippingFilter, logical.FormatTagRefs(", ", i.projectionTagRefs...), i.order, i.maxTraceSize)
}

func (i *localScan) Children() []logical.Plan {
	return []logical.Plan{}
}

func (i *localScan) Schema() logical.Schema {
	if len(i.projectionTagRefs) == 0 {
		return i.schema
	}
	return i.schema.ProjTags(i.projectionTagRefs...)
}

func (tri *traceResultIterator) fillMissingTags(resultTags []model.Tag) []model.Tag {
	if len(tri.projectionTags) == 0 {
		return resultTags
	}

	existingTags := make(map[string]int)
	for idx, tag := range resultTags {
		existingTags[tag.Name] = idx
	}

	numSpans := 0
	if len(resultTags) > 0 {
		numSpans = len(resultTags[0].Values)
	}

	filledTags := make([]model.Tag, 0, len(tri.projectionTags))
	for _, projTagName := range tri.projectionTags {
		if idx, exists := existingTags[projTagName]; exists {
			filledTags = append(filledTags, resultTags[idx])
		} else {
			nullValues := make([]*modelv1.TagValue, numSpans)
			for i := range nullValues {
				nullValues[i] = pbv1.NullTagValue
			}
			filledTags = append(filledTags, model.Tag{
				Name:   projTagName,
				Values: nullValues,
			})
		}
	}

	return filledTags
}
