// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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
	"runtime/debug"
	"slices"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/logical"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

const (
	// spanIDLookupBytes prices an entry of the span-ID lookup table: its string header and the room a map keeps spare.
	spanIDLookupBytes = 48
	// predicateTagBytes prices what a predicate tag takes while a candidate is matched, apart from its value: its entries in
	// the projection and in the decoded block, its column, its modelv1.Tag and its slot in the matcher.
	predicateTagBytes = 384
)

// traceQualifier proves the predicate of an ordered query for the candidates of its source, one trace at a time. A trace
// qualifies when the view of the source has a span of it that satisfies the predicate. Without a span-ID condition the index
// has proven that for the tags, and only the block metadata of the trace is read. With one, the span IDs and the tags of the
// condition are decoded, a block at a time, until one span has a requested ID and matches the tag filter of the query.
//
// The index reads and loads only the tags of the condition, since the qualifier yields none.
//
// It borrows the view of its source. Between two calls it holds only the lookup table of the span IDs, which it gives up once
// it yields no more traces or the source is released. It is not safe for concurrent use.
type traceQualifier struct {
	source *orderedTraceSource
	// lookup holds spanIDs. It is built by the first call that has a candidate.
	lookup map[string]struct{}
	// held is the charge of the lookup table and of what matching the tags takes.
	held *query.HeldCharge
	// spanIDs are the span IDs of the condition. It is nil when the query has no span-ID condition.
	spanIDs []string
	// tags are the tags the tag filter reads.
	tags []string
	// prepared is set while what prepare built is held.
	prepared bool
}

// traceVerdict is what the blocks of a candidate tell about it.
type traceVerdict struct {
	// timestamps bounds the spans of all the blocks.
	timestamps timestampsMetadata
	// stored is set when the view has a block of the trace.
	stored  bool
	matched bool
}

func (v *traceVerdict) addBlock(block timestampsMetadata) {
	if !v.stored {
		v.timestamps, v.stored = block, true
		return
	}
	v.timestamps.min = min(v.timestamps.min, block.min)
	v.timestamps.max = max(v.timestamps.max, block.max)
	v.timestamps.known = v.timestamps.known && block.known
}

// qualifiedTraces returns a function that pulls the next candidate that qualifies, in the order of the candidates, and
// reports false once there is none. It reads the index no further than that takes, and the limit of the query does not apply
// to it. A source has one such function.
//
// spanIDs is nil when the query has no span-ID condition, and empty when no span can satisfy the condition. A span matches
// when its ID is any of them. tags names every tag the tag filter of the query reads. Both must not change while the function
// is used.
//
// A failure is final: the candidates release what they hold and report it from then on. The caller still releases the source.
// The function has to be asked for before a candidate is read, so that a failure of the tag filter on an index row is reported.
func (s *orderedTraceSource) qualifiedTraces(spanIDs, tags []string) func(context.Context) (selectedTrace, bool, error) {
	// The index leaves out the rows the filter fails on, which would pass for traces that do not match. A row of a part that
	// was written without a tag of the filter fails too, and so does a row with no value for a tag that is matched by its
	// text; the query leaves such rows out, and so does the qualification.
	s.cursor.ReportFilterErrors(logical.ErrTagNotDefined, logical.ErrUnsupportedConditionValue)
	s.cursor.ReserveLoadScratch()
	s.qualifier = &traceQualifier{source: s, spanIDs: spanIDs, tags: tags}
	return s.qualifier.next
}

func (q *traceQualifier) next(ctx context.Context) (selected selectedTrace, found bool, err error) {
	// A failed pull released its lookup. Do not reserve it again and risk masking the terminal error.
	if q.source.err != nil {
		return selectedTrace{}, false, q.source.err
	}
	var traceID string
	defer func() {
		if r := recover(); r != nil {
			// A block that cannot be read or matched panics, in the index as in the storage.
			logger.GetLogger("trace-qualify").Error().Interface("panic", r).Str("stack", string(debug.Stack())).Msg("panic")
			selected, found = selectedTrace{}, false
			err = q.source.fail(ctx, fmt.Errorf("qualify trace %q: %v", traceID, r))
		}
		if !found {
			q.close()
		}
	}()
	// No span has an ID of an empty set, so there is nothing to read.
	if q.spanIDs != nil && len(q.spanIDs) == 0 {
		q.source.seen.release(ctx)
		return selectedTrace{}, false, nil
	}
	if prepareErr := q.prepare(ctx); prepareErr != nil {
		return selectedTrace{}, false, q.source.fail(ctx, prepareErr)
	}
	for {
		candidates, peekErr := q.source.peek(ctx, 1)
		if peekErr != nil {
			return selectedTrace{}, false, peekErr
		}
		if len(candidates) == 0 {
			// No row is read any more, so no trace has to be remembered.
			q.source.seen.release(ctx)
			return selectedTrace{}, false, nil
		}
		candidate := candidates[0]
		traceID = candidate.id
		verdict, qualifyErr := q.qualify(ctx, traceID)
		if qualifyErr == nil {
			// The last match may have taken long.
			qualifyErr = ctx.Err()
		}
		if qualifyErr != nil {
			return selectedTrace{}, false, q.source.fail(ctx, fmt.Errorf("qualify trace %s: %w", traceID, qualifyErr))
		}
		q.source.consume(ctx, 1)
		if verdict.stored {
			q.source.settle([]*blockCursor{{bm: blockMetadata{traceID: traceID, timestamps: verdict.timestamps}}})
		}
		if verdict.matched {
			return candidate, true, nil
		}
	}
}

// wants reports whether one of the span IDs of a block is requested.
func (q *traceQualifier) wants(spanIDs []string) bool {
	return slices.ContainsFunc(spanIDs, func(spanID string) bool {
		_, requested := q.lookup[spanID]
		return requested
	})
}

// prepare reserves what the qualification holds from one candidate to the next before it is built: the tags the index loads
// and what matching them takes, and the lookup table of the span IDs. It comes before the index is read.
func (q *traceQualifier) prepare(ctx context.Context) error {
	if q.prepared {
		return nil
	}
	size := uint64(len(q.spanIDs))*spanIDLookupBytes + uint64(len(q.tags))*predicateTagBytes
	if err := query.Charge(ctx, size); err != nil {
		return fmt.Errorf("reserve the lookup of %d span IDs and %d tags: %w", len(q.spanIDs), len(q.tags), err)
	}
	q.held, q.prepared = query.HoldCharge(ctx, size), true
	q.source.cursor.LoadOnly(q.tags)
	if len(q.spanIDs) > 0 {
		q.lookup = make(map[string]struct{}, len(q.spanIDs))
		for _, spanID := range q.spanIDs {
			q.lookup[spanID] = struct{}{}
		}
	}
	return nil
}

// close gives up the lookup table and the charge. It can be called more than once.
func (q *traceQualifier) close() {
	q.lookup, q.prepared = nil, false
	q.held.Release()
	q.held = nil
}

// qualify walks all the blocks of a trace, which tell when its last index row passes, and decodes them only as far as the
// predicate needs.
func (q *traceQualifier) qualify(ctx context.Context, traceID string) (verdict traceVerdict, err error) {
	stream := &spanStream{
		ctx:       ctx,
		opts:      model.TraceSpanQueryOptions{TraceID: traceID, Tags: q.tags, ExcludeSpan: true},
		snapshots: q.source.snapshots,
		wants:     q.wants,
	}
	defer func() {
		// The snapshots belong to the source, so the stream must not release them.
		stream.snapshots = nil
		stream.Close()
	}()
	if err = stream.start(q.source.t); err != nil || stream.tstIter == nil {
		return verdict, err
	}
	for {
		// Advancing reads the metadata that follows, which a canceled query must not start.
		if err = ctx.Err(); err != nil {
			return verdict, err
		}
		if !stream.tstIter.nextBlock() {
			break
		}
		pi := stream.tstIter.piPool[stream.tstIter.idx]
		// A block without rows stores no span.
		if pi.curBlock.count == 0 {
			continue
		}
		verdict.addBlock(pi.curBlock.timestamps)
		if verdict.matched || len(q.spanIDs) == 0 {
			continue
		}
		if err = stream.openBlock(pi); err != nil {
			return verdict, err
		}
		// The decode may have taken long.
		if err = ctx.Err(); err != nil {
			return verdict, err
		}
		if verdict.matched, err = q.matchBlock(ctx, stream); err != nil {
			return verdict, err
		}
		stream.finishBlock()
	}
	if err = stream.tstIter.Error(); err != nil {
		return verdict, fmt.Errorf("walk the blocks: %w", err)
	}
	if q.spanIDs == nil {
		verdict.matched = verdict.stored
	}
	return verdict, nil
}

// matchBlock reports whether a span of the decoded block has a requested ID and matches the tag filter.
func (q *traceQualifier) matchBlock(ctx context.Context, stream *spanStream) (bool, error) {
	matcher := q.source.qo.TagFilter
	columns := stream.columnTags()
	for row, spanID := range stream.decoded.spanIDs {
		if _, requested := q.lookup[spanID]; !requested {
			continue
		}
		if matcher == nil {
			return true, nil
		}
		// A match can take long, and the query may have been canceled during the one before.
		if err := ctx.Err(); err != nil {
			return false, err
		}
		matched, err := q.matchRow(ctx, matcher, stream, columns, row)
		if err != nil || matched {
			return matched, err
		}
	}
	return false, nil
}

// scratchSizer is a tag filter matcher that can tell what matching takes beyond the tags it is given.
type scratchSizer interface {
	ScratchBytes(tags []*modelv1.Tag) uint64
}

// matchRow matches the tags of one span. Their converted values, and what the filter builds from them, are charged while the
// filter reads them.
func (q *traceQualifier) matchRow(ctx context.Context, matcher model.TagFilterMatcher, stream *spanStream, columns []*tag, row int) (bool, error) {
	size := stream.rowBytes(row, columns)
	if err := query.Charge(ctx, size); err != nil {
		return false, err
	}
	defer query.Refund(ctx, size)
	tags := make([]*modelv1.Tag, len(q.tags))
	for i, name := range q.tags {
		value := pbv1.NullTagValue
		if column := columns[i]; column != nil && row < len(column.values) {
			value = mustDecodeTagValue(column.valueType, column.values[row])
		}
		tags[i] = &modelv1.Tag{Key: name, Value: value}
	}
	if sizer, ok := matcher.(scratchSizer); ok {
		scratch := sizer.ScratchBytes(tags)
		if err := query.Charge(ctx, scratch); err != nil {
			return false, fmt.Errorf("reserve %d bytes to match a span: %w", scratch, err)
		}
		defer query.Refund(ctx, scratch)
	}
	return matcher.Match(tags)
}
