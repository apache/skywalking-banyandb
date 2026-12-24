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

// Package executor defines the specifications accessing underlying data repositories.
package executor

import (
	"context"

	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/iter"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
)

// StreamExecutionContext allows retrieving data through the stream module.
//
// QueryVectorized and VectorizedConfig are the vec-path additions: the former
// yields a pull-based columnar scan source (the M3 vecScanSource), the latter
// surfaces the engine-side --stream-vectorized-* configuration so the vec
// dispatch can decide whether the flag is on.
type StreamExecutionContext interface {
	QueryVectorized(ctx context.Context, opts model.StreamQueryOptions) (StreamVecScanSource, error)
	VectorizedConfig() vstream.VectorizedConfig
}

// StreamVecScanSource is the pull contract the vec scan source exposes: one
// columnar batch per NextBatch, (nil, nil) at exhaustion, Release to free
// resources. It mirrors banyand/stream's vecScanSource without importing it, so
// the executor package stays free of a data-node dependency cycle.
type StreamVecScanSource interface {
	NextBatch(ctx context.Context) (*vectorized.RecordBatch, error)
	// Schema returns the batch schema the source stamps on every batch it emits.
	// The M4 SortedMerge validates batch.Schema by pointer identity, so the merge
	// pipeline MUST be built with this exact schema, not a freshly-built one.
	Schema() *vectorized.BatchSchema
	Release()
}

// OrderedStreamVecScanSource is optionally implemented by a StreamVecScanSource
// whose output batches already arrive in the query's global sort order, allowing
// OpenVectorized to stream through Distinct and Limit without a SortedMerge breaker.
type OrderedStreamVecScanSource interface {
	Ordered() bool
}

// StreamCloser releases the resources a stream plan node holds. It is separate
// from StreamExecutable so a plan tree can be released without asserting the row
// Execute capability.
type StreamCloser interface {
	Close()
}

// StreamExecutable allows querying in the stream schema.
type StreamExecutable interface {
	Execute(context.Context) ([]*streamv1.Element, error)
	StreamCloser
}

// BatchIterator yields the output batches of a vectorized plan one at a time.
type BatchIterator interface {
	// NextBatch returns the next batch with at least one active row, or nil at the end.
	// A returned batch stays valid after later calls and after Close.
	NextBatch(ctx context.Context) (*vectorized.RecordBatch, error)
	// Close releases the pipeline and the scan source. It is safe to call more than once.
	Close() error
}

// StreamVecExecutable is the capability a stream plan node exposes when it can be
// executed through the native columnar (vectorized) path. The data-node processor
// type-asserts the analyzed plan to this interface; since the row path was removed
// in 0.12.0 a failed assertion is a hard error, not a fallback.
//
// ExecuteVectorized returns the fully merged/deduped/limited columnar batches
// (the M4 pipeline already applied) plus the batch schema, so both the
// standalone egress and the data-node frame emit consume a single columnar
// result.
type StreamVecExecutable interface {
	ExecuteVectorized(ctx context.Context) ([]*vectorized.RecordBatch, *vectorized.BatchSchema, error)
	// OpenVectorized starts the same execution as ExecuteVectorized and returns the
	// merged, deduplicated and limited batches one at a time, so a caller can send
	// each before the next is produced. The merge is still a breaker: it consumes
	// its whole input before the first batch is returned. The returned schema is nil
	// when the scan found no source, and the iterator is then empty. The caller must
	// Close the iterator, which releases the pipeline and the scan source.
	OpenVectorized(ctx context.Context) (BatchIterator, *vectorized.BatchSchema, error)
	// OpenVectorizedNoDedup opens the same execution without Distinct, Limit, or
	// SortedMerge cap pruning so outer streaming window deduplication sees every candidate.
	OpenVectorizedNoDedup(ctx context.Context) (BatchIterator, *vectorized.BatchSchema, error)
	// ProjectionTags returns the projected tag families/names in projection order,
	// so the egress builds the same tag families/tags the row path would.
	ProjectionTags() []model.TagProjection
	// HiddenOrderTag returns the ordered tag the scan requests but ProjectionTags()
	// omits, or "" when the client projection already carries it. The columnar frame
	// egress rebuilds the projection from the batch schema, so it drops that column
	// by name; a bool cannot carry the name, and the egress has no other way to
	// learn it.
	HiddenOrderTag() string
}

// MeasureExecutionContext allows retrieving data through the measure module.
type MeasureExecutionContext interface {
	Query(ctx context.Context, opts model.MeasureQueryOptions) (model.MeasureQueryResult, error)
}

// MIterator allows iterating in a measure data set.
type MIterator interface {
	Next() bool

	Current() []*measurev1.InternalDataPoint

	Close() error
}

// MeasureExecutable allows querying in the measure schema.
type MeasureExecutable interface {
	Execute(context.Context) (MIterator, error)
}

// DistributedExecutionContext allows retrieving data through the distributed module.
type DistributedExecutionContext interface {
	bus.Broadcaster
	bus.Scatterer
	TimeRange() *modelv1.TimeRange
	NodeSelectors() map[string][]string
}

// DistributedExecutionContextKey is the key of distributed execution context in context.Context.
type DistributedExecutionContextKey struct{}

var distributedExecutionContextKeyInstance = DistributedExecutionContextKey{}

// WithDistributedExecutionContext returns a new context with distributed execution context.
func WithDistributedExecutionContext(ctx context.Context, ec DistributedExecutionContext) context.Context {
	return context.WithValue(ctx, distributedExecutionContextKeyInstance, ec)
}

// FromDistributedExecutionContext returns the distributed execution context from context.Context.
func FromDistributedExecutionContext(ctx context.Context) DistributedExecutionContext {
	return ctx.Value(distributedExecutionContextKeyInstance).(DistributedExecutionContext)
}

// TraceExecutionContext allows retrieving data through the trace module.
type TraceExecutionContext interface {
	Query(ctx context.Context, opts model.TraceQueryOptions) (model.TraceQueryResult, error)
}

// TraceExecutable allows querying in the trace schema.
type TraceExecutable interface {
	Execute(context.Context) (iter.Iterator[model.TraceResult], error)
	Close()
}

// TraceStreamExecutable is a trace plan that can hand over its results one by one.
type TraceStreamExecutable interface {
	// ExecuteStream calls emit for every result in order and returns when the result is complete or
	// after the first error, including one from emit. It owns every scan it starts and has released
	// them all when it returns. The memory charged for a result is refunded once emit returns, unless
	// emit moved the result's Charge to a new owner.
	ExecuteStream(ctx context.Context, emit func(model.TraceResult) error) error
}

// StreamElementResult carries a batch of streamed elements and their shared held memory charge.
type StreamElementResult struct {
	Charge   *query.HeldCharge
	Elements []*streamv1.Element
}

// StreamStreamExecutable streams merged stream elements lazily.
type StreamStreamExecutable interface {
	ExecuteStream(ctx context.Context, dedupWindow *modelv1.StreamDeduplicationWindow, emit func(StreamElementResult) error) error
}
