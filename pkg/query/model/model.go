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

// Package model defines the structures and interfaces for query options and results.
package model

import (
	"github.com/apache/skywalking-banyandb/api/common"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// Tag is a tag name and its values.
type Tag struct {
	Name   string
	Values []*modelv1.TagValue
}

// TagFamily is a tag family name and its tags.
type TagFamily struct {
	Name string
	Tags []Tag
}

// Field is a field name and its values.
type Field struct {
	Name   string
	Values []*modelv1.FieldValue
}

// TagProjection is the projection of a tag family and its tags.
type TagProjection struct {
	Family string
	Names  []string
}

// MeasureGroupBy describes a GroupBy clause for a measure query. v1 supports
// a single tag family; each entry in TagNames is a key column. An empty
// TagNames slice means the query carries no tag GroupBy clause — the query
// may still bucket by time alone (TimeBucket set, TagNames empty).
//
// TimeBucket carries the request's resolved time_bucket clause (design §5.3);
// a nil TimeBucket means no bucketing.
type MeasureGroupBy struct {
	TimeBucket *MeasureTimeBucket
	TagFamily  string
	TagNames   []string
	// AllTagsIndexResolved is true when every tag in TagNames resolves from
	// the series index — an entity tag or a tag carrying an IndexRule —
	// rather than the part's tag columns, computed once at analyze time
	// from static schema facts (design §7.7, stage 8a run-folding). Left
	// false (the zero value) when TagNames is empty; consumers treat an
	// empty key list as vacuously safe on their own, so this field is only
	// consulted when TagNames is non-empty.
	AllTagsIndexResolved bool
}

// MeasureTimeBucket describes a resolved GroupBy.time_bucket clause (design
// §5.3). Width is the raw requested/resolved duration string, kept for
// diagnostics; WidthNanos is its parsed value in nanoseconds and is what
// execution actually uses — always > 0 once translateGroupBy has resolved it
// (a zero or negative width is rejected at analyze time, never carried this
// far). UseIndexModeMap is set when measureSchema.GetIndexMode() is true: an
// index-mode measure's scan has no ascending-timestamp guarantee, so
// execution must take the non-streaming map path (design §7.2) instead of
// the streaming operator, decided once here rather than guessed at runtime.
type MeasureTimeBucket struct {
	Width           string
	WidthNanos      int64
	UseIndexModeMap bool
}

// MeasureAgg describes a single aggregation for a measure query. v1 supports
// one aggregation per query — matches the singular QueryRequest.agg proto
// field. Exactly one of FieldName / TagName is set: FieldName must reference
// a field in MeasureQueryOptions.FieldProjection; TagName + TagFamily
// reference a tag instead (design §5.1, §7.1). HideTag is set when the
// analyzer injected TagName into the tag projection because the caller
// didn't request it — the injected copy is then stripped from the output
// (design §5.2).
type MeasureAgg struct {
	FieldName string
	TagName   string
	TagFamily string
	Func      modelv1.AggregationFunction
	HideTag   bool
	// TargetIndexResolved is true when TagName resolves from the series
	// index (an entity tag or an IndexRule-indexed tag), so its value is
	// guaranteed constant and non-null across every row of one series
	// (design §7.7, stage 8a run-folding). Always false for a field target.
	TargetIndexResolved bool
}

// FieldResolver mirrors pkg/index/native/criteria.FieldResolver's single
// method without importing that package: pkg/index/native/criteria depends
// on pkg/query/logical, which this package's tag_filter_adapter.go already
// imports, so importing criteria here would cycle back. Any
// criteria.FieldResolver value satisfies this interface structurally (same
// method, same signature), so callers pass one through directly.
type FieldResolver interface {
	// Field returns the engine field (and, for MATCH, the analyzer) a
	// Criteria condition's tag name resolves to, or ok false when the tag is
	// not indexed for this caller.
	Field(tagName string) (field string, analyzer string, ok bool)
}

// MeasureQueryOptions is the options of a measure query.
type MeasureQueryOptions struct {
	// PatternRequests intersect whole-value indexed patterns before row reads.
	PatternRequests []native.TermSetRequest
	// Criteria is the filter the series index evaluates after series
	// matchers/IndexModeSubject narrow the universe (NIDX-03 §5/§6.2); it
	// never builds an engine query itself. A nil Criteria matches every
	// candidate the universe already selected.
	Criteria *modelv1.Criteria
	// Fields resolves a Criteria condition's tag name to its engine field.
	// Required whenever Criteria is non-nil.
	Fields          FieldResolver
	TimeRange       *timestamp.TimeRange
	Order           *index.OrderBy
	GroupBy         *MeasureGroupBy
	Agg             *MeasureAgg
	Name            string
	Entities        [][]*modelv1.TagValue
	TagProjection   []TagProjection
	FieldProjection []string
	Sort            modelv1.Sort
	// Limit, when positive, is how many rows the query can use from the scan: its offset plus limit. A normal-mode scan
	// reads it only for an order by an index rule, as a count of data points.
	// The plan sets it only when nothing between the scan and the limit can drop or reorder rows.
	Limit         int
	Number        int32
	TopNFieldType databasev1.FieldType
}

// MeasureResult is the result of a query.
type MeasureResult struct {
	Error       error
	Timestamps  []int64
	Versions    []int64
	ShardIDs    []common.ShardID
	TagFamilies []TagFamily
	Fields      []Field
	SID         common.SeriesID
}

// MeasureQueryResult is the result of a measure query.
type MeasureQueryResult interface {
	Pull() *MeasureResult
	Release()
}

// StreamQueryOptions is the options of a stream query.
type StreamQueryOptions struct {
	Name           string
	TimeRange      *timestamp.TimeRange
	Entities       [][]*modelv1.TagValue
	InvertedFilter index.Filter
	SkippingFilter index.Filter
	Order          *index.OrderBy
	TagProjection  []TagProjection
	MaxElementSize int
}

// Reset resets the StreamQueryOptions.
func (s *StreamQueryOptions) Reset() {
	s.Name = ""
	s.TimeRange = nil
	s.Entities = nil
	s.InvertedFilter = nil
	s.SkippingFilter = nil
	s.Order = nil
	s.TagProjection = nil
	s.MaxElementSize = 0
}

// CopyFrom copies the StreamQueryOptions from other to s.
func (s *StreamQueryOptions) CopyFrom(other *StreamQueryOptions) {
	s.Name = other.Name
	s.TimeRange = other.TimeRange

	// Deep copy for Entities if it's a slice
	if other.Entities != nil {
		s.Entities = make([][]*modelv1.TagValue, len(other.Entities))
		copy(s.Entities, other.Entities)
	} else {
		s.Entities = nil
	}

	s.InvertedFilter = other.InvertedFilter
	s.SkippingFilter = other.SkippingFilter
	s.Order = other.Order

	// Deep copy if TagProjection is a slice
	if other.TagProjection != nil {
		s.TagProjection = make([]TagProjection, len(other.TagProjection))
		copy(s.TagProjection, other.TagProjection)
	} else {
		s.TagProjection = nil
	}

	s.MaxElementSize = other.MaxElementSize
}

// TraceQueryOptions is the options of a trace query.
type TraceQueryOptions struct {
	SkippingFilter index.Filter
	TagFilter      TagFilterMatcher
	TimeRange      *timestamp.TimeRange
	Order          *index.OrderBy
	TagProjection  *TagProjection
	Name           string
	Entities       [][]*modelv1.TagValue
	TraceIDs       []string
	MaxTraceSize   int
	MinVal         int64
	MaxVal         int64
	// ExcludeSpan leaves the raw span bytes out of the results. Span IDs and projected tags are still returned,
	// and each result keeps one nil span per span ID.
	ExcludeSpan bool
}

// Reset resets the TraceQueryOptions.
func (t *TraceQueryOptions) Reset() {
	t.Name = ""
	t.TimeRange = nil
	t.SkippingFilter = nil
	t.TagFilter = nil
	t.Order = nil
	t.TagProjection = nil
	t.Entities = nil
	t.TraceIDs = nil
	t.MaxTraceSize = 0
	t.ExcludeSpan = false
}

// CopyFrom copies the TraceQueryOptions from other to t.
func (t *TraceQueryOptions) CopyFrom(other *TraceQueryOptions) {
	t.Name = other.Name
	t.TimeRange = other.TimeRange
	t.SkippingFilter = other.SkippingFilter
	t.TagFilter = other.TagFilter
	t.Order = other.Order
	t.TagProjection = other.TagProjection
	t.Entities = other.Entities
	t.MaxTraceSize = other.MaxTraceSize
	t.ExcludeSpan = other.ExcludeSpan
}

// TraceResult is the result of a query.
type TraceResult struct {
	Error error
	// Charge is the query memory a streamed result holds. It is nil for other results.
	Charge     *query.HeldCharge
	TID        string
	Spans      [][]byte
	SpanIDs    []string
	Tags       []Tag
	Key        int64
	GroupIndex int
}

// TraceQueryResult is the result of a trace query.
type TraceQueryResult interface {
	Pull() *TraceResult
	Release()
}
