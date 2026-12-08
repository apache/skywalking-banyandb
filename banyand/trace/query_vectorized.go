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
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"sort"
	"time"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	itersort "github.com/apache/skywalking-banyandb/pkg/iter/sort"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vtrace "github.com/apache/skywalking-banyandb/pkg/query/vectorized/trace"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// errVectorizedTraceQueryMemoryBudgetExceeded wraps vectorized.ErrMemoryBudgetExceeded, so the query reports
// RESOURCE_EXHAUSTED rather than an internal error when the trace query memory cap is hit.
var errVectorizedTraceQueryMemoryBudgetExceeded = fmt.Errorf("vectorized trace query memory budget exceeded: %w", vectorized.ErrMemoryBudgetExceeded)

type vectorizedTraceQueryResult struct {
	ctx              context.Context
	cancel           context.CancelFunc
	finishResultSpan func(int, error)
	recordResult     func(*model.TraceResult)
	err              error
	loader           *traceGroupLoader
	results          []*model.TraceResult
	segments         []storage.Segment[*tsTable, option]
	idx              int
	released         bool
}

func newVectorizedTraceQueryResult(
	ctx context.Context,
	batch *scanBatch,
	qo queryOptions,
	segments []storage.Segment[*tsTable, option],
	cancel context.CancelFunc,
	finishResultSpan func(int, error),
	recordResult func(*model.TraceResult),
) (*vectorizedTraceQueryResult, error) {
	if batch != nil && batch.err != nil {
		releaseVectorizedScanBatch(batch)
		return nil, batch.err
	}
	loader := newTraceGroupLoader(batch, qo)
	// The first group loads now, so a query that cannot be answered fails here, before it returns a result.
	results, loadErr := loader.load(ctx)
	if loadErr != nil {
		loader.release(ctx)
		return nil, loadErr
	}
	return &vectorizedTraceQueryResult{
		ctx:              ctx,
		cancel:           cancel,
		finishResultSpan: finishResultSpan,
		recordResult:     recordResult,
		loader:           loader,
		results:          results,
		segments:         segments,
	}, nil
}

func (r *vectorizedTraceQueryResult) Pull() *model.TraceResult {
	select {
	case <-r.ctx.Done():
		r.err = r.ctx.Err()
		return &model.TraceResult{Error: r.err}
	default:
	}
	if r.err != nil {
		return &model.TraceResult{Error: r.err}
	}
	for r.idx >= len(r.results) {
		if r.loader == nil || r.loader.exhausted() {
			return nil
		}
		// The group in hand is fully handed out: load the next one, which returns the budget of this one first.
		group, loadErr := r.loader.load(r.ctx)
		if loadErr != nil {
			r.err = loadErr
			return &model.TraceResult{Error: r.err}
		}
		r.results, r.idx = group, 0
	}
	result := r.results[r.idx]
	r.idx++
	if r.recordResult != nil {
		r.recordResult(result)
	}
	return result
}

func (r *vectorizedTraceQueryResult) Release() {
	if r.released {
		return
	}
	r.released = true
	traceQueryResultTracker.Release(r)
	if r.loader != nil {
		r.loader.release(r.ctx)
		r.loader = nil
	}
	if r.cancel != nil {
		r.cancel()
	}
	for i := range r.segments {
		r.segments[i].DecRef()
	}
	r.segments = nil
	if r.finishResultSpan != nil {
		r.finishResultSpan(r.idx, r.err)
		r.finishResultSpan = nil
	}
}

// traceResultBucket accumulates the decoded spans, span IDs, and per-projected-tag
// values for a single traceID across all of its blocks. tid and key are constant
// across every span in the bucket. tagVals holds one slice per projected tag
// column (aligned with the tagCols order).
type traceResultBucket struct {
	tid     string
	spans   [][]byte
	spanIDs []string
	tagVals [][]*modelv1.TagValue
	key     int64
}

// materializeVectorizedTraceResults assembles []*model.TraceResult directly from
// the scanned (but not data-loaded) on-disk blocks, reproducing the exact
// semantics the former Phase-2 operator pipeline had (decode → group-by-traceID →
// per-trace emission) without any RecordBatch or operator overhead.
//
// budgetBytes is a span-loading threshold capping the cumulative uncompressed
// span bytes decoded across cursors. Pass QueryMemoryMiB<=0 (budgetBytes 0) to
// disable the cap. A query that cannot be completed inside the threshold fails;
// it must never turn the threshold into a successful partial response. The first
// cursor is still allowed to exceed the threshold because rejecting it before
// decode would make every oversized single-block trace unqueryable.
func materializeVectorizedTraceResults(ctx context.Context, batch *scanBatch, qo queryOptions) ([]*model.TraceResult, error) {
	if batch == nil {
		return nil, nil
	}
	if batch.err != nil {
		return nil, batch.err
	}

	var budgetBytes int64
	if qo.QueryMemoryMiB > 0 {
		budgetBytes = int64(qo.QueryMemoryMiB) * 1024 * 1024
	}
	if len(batch.cursors) == 0 {
		return nil, nil
	}

	var tagCols []string
	if qo.TagProjection != nil && len(qo.TagProjection.Names) > 0 {
		tagCols = append([]string(nil), qo.TagProjection.Names...)
	}
	results, _, err := assembleVectorizedTraceResultsCharged(ctx, batch, tagCols, qo.schemaTagTypes, budgetBytes, qo.ExcludeSpan)
	return results, err
}

// assembleVectorizedTraceResults performs the direct block-to-TraceResult
// assembly with an explicit byte budget. It owns batch.cursors and releases each
// after use. Callers must have validated that batch has at least one cursor.
func assembleVectorizedTraceResults(
	ctx context.Context,
	batch *scanBatch,
	tagCols []string,
	schemaTagTypes map[string]pbv1.ValueType,
	budgetBytes int64,
) ([]*model.TraceResult, error) {
	results, _, err := assembleVectorizedTraceResultsCharged(ctx, batch, tagCols, schemaTagTypes, budgetBytes, false)
	return results, err
}

// assembleVectorizedTraceResultsCharged is assembleVectorizedTraceResults that also returns the bytes it charged to the
// query lease, so a caller that gives the results up can refund them, on failure too.
//
// With excludeSpan set, only the span IDs are decoded and every result keeps one nil span per span ID. The budget and the
// lease are then charged for the decoded span-ID and projected-tag bytes, because the span bodies are never held.
func assembleVectorizedTraceResultsCharged(
	ctx context.Context,
	batch *scanBatch,
	tagCols []string,
	schemaTagTypes map[string]pbv1.ValueType,
	budgetBytes int64,
	excludeSpan bool,
) ([]*model.TraceResult, uint64, error) {
	var charged uint64
	known := make(map[string]struct{}, len(batch.traceIDsOrder))
	for _, tid := range batch.traceIDsOrder {
		known[tid] = struct{}{}
	}
	buckets := make(map[string]*traceResultBucket)

	tmpBlock := generateBlock()
	defer releaseBlock(tmpBlock)

	var usedBytes int64
	for i := 0; i < len(batch.cursors); i++ {
		cursor := batch.cursors[i]
		if ctxErr := ctx.Err(); ctxErr != nil {
			releaseRemainingBlockCursors(batch, i)
			return nil, charged, fmt.Errorf("interrupt while loading trace data: %w", ctxErr)
		}
		if budgetBytes > 0 {
			if usedBytes >= budgetBytes {
				releaseRemainingBlockCursors(batch, i)
				return nil, charged, fmt.Errorf("%w: used %d bytes, budget %d bytes", errVectorizedTraceQueryMemoryBudgetExceeded, usedBytes, budgetBytes)
			}
			remainingBytes := budgetBytes - usedBytes
			// The metadata estimate measures the span bodies, which a span-excluded read does not hold.
			if !excludeSpan && usedBytes > 0 && cursor.bm.uncompressedSpanSizeBytes > uint64(remainingBytes) {
				releaseRemainingBlockCursors(batch, i)
				return nil, charged, fmt.Errorf(
					"%w: used %d bytes, next block estimates %d bytes, budget %d bytes",
					errVectorizedTraceQueryMemoryBudgetExceeded, usedBytes, cursor.bm.uncompressedSpanSizeBytes, budgetBytes,
				)
			}
		}

		cursor.resolveTagProjection()
		tmpBlock.reset()
		if !excludeSpan {
			if chargeErr := query.Charge(ctx, cursor.bm.uncompressedSpanSizeBytes); chargeErr != nil {
				releaseRemainingBlockCursors(batch, i)
				return nil, charged, chargeErr
			}
			charged += cursor.bm.uncompressedSpanSizeBytes
		}
		tmpBlock.mustReadFromExcludeSpan(&cursor.tagValuesDecoder, cursor.p, cursor.bm, excludeSpan)
		if len(tmpBlock.spanIDs) == 0 {
			releaseBlockCursor(cursor)
			continue
		}

		// Account for the decoded bytes before applying the known-trace drop
		// so the budget progression matches the former blockBatchSource, which
		// counted bytes for every non-empty decoded block (GroupByTraceID dropped
		// unknown rows afterward without affecting usedBytes).
		decodedBytes, rowCharged, accountErr := accountDecodedBlock(ctx, tmpBlock, excludeSpan, usedBytes, budgetBytes)
		charged += rowCharged
		if accountErr != nil {
			releaseRemainingBlockCursors(batch, i)
			return nil, charged, accountErr
		}
		usedBytes += decodedBytes

		tid := cursor.bm.traceID
		if _, ok := known[tid]; !ok {
			releaseBlockCursor(cursor)
			continue
		}

		bucket, exists := buckets[tid]
		if !exists {
			bucket = &traceResultBucket{
				tid:     tid,
				key:     batch.keys[tid],
				tagVals: make([][]*modelv1.TagValue, len(tagCols)),
			}
			buckets[tid] = bucket
		}

		// Tag-column block matches are loop-invariant across spans; resolve once.
		blockTags := make([]*tag, len(tagCols))
		for tagIdx, tagName := range tagCols {
			blockTags[tagIdx] = findBlockTag(tmpBlock.tags, tagName, schemaTagTypes)
		}

		for spanIdx := range tmpBlock.spans {
			var span []byte
			if !excludeSpan {
				// tmpBlock is reused across blocks; the span bytes must be cloned.
				span = bytes.Clone(tmpBlock.spans[spanIdx])
			}
			bucket.spans = append(bucket.spans, span)
			spanID := ""
			if spanIdx < len(tmpBlock.spanIDs) {
				spanID = tmpBlock.spanIDs[spanIdx]
			}
			bucket.spanIDs = append(bucket.spanIDs, spanID)
			for tagIdx := range tagCols {
				tv := pbv1.NullTagValue
				if blockTag := blockTags[tagIdx]; blockTag != nil && spanIdx < len(blockTag.values) {
					tv = mustDecodeTagValue(blockTag.valueType, blockTag.values[spanIdx])
				}
				bucket.tagVals[tagIdx] = append(bucket.tagVals[tagIdx], tv)
			}
		}
		releaseBlockCursor(cursor)
	}
	batch.cursors = nil

	results := make([]*model.TraceResult, 0, len(batch.traceIDsOrder))
	for _, tid := range batch.traceIDsOrder {
		bucket, ok := buckets[tid]
		if !ok || len(bucket.spanIDs) == 0 {
			continue
		}
		// Delete the bucket before emitting so a duplicate entry in traceIDsOrder
		// is skipped on the second encounter, matching GroupByTraceID.
		delete(buckets, tid)
		result := &model.TraceResult{
			TID:     tid,
			Key:     bucket.key,
			Spans:   bucket.spans,
			SpanIDs: bucket.spanIDs,
		}
		if len(tagCols) > 0 {
			result.Tags = make([]model.Tag, len(tagCols))
			for tagIdx := range tagCols {
				result.Tags[tagIdx] = model.Tag{Name: tagCols[tagIdx], Values: bucket.tagVals[tagIdx]}
			}
		}
		results = append(results, result)
	}
	return results, charged, nil
}

// accountDecodedBlock returns the bytes a decoded block adds to the threshold and the bytes it charged to the query lease.
// A full read counts its span bodies, which were charged before the read by their metadata estimate. A span-excluded read
// charges its span IDs and projected tags, whose size is only known once they are decoded, so the threshold is checked
// here; as with span bodies, only the first block may exceed it.
func accountDecodedBlock(ctx context.Context, b *block, excludeSpan bool, usedBytes, budgetBytes int64) (int64, uint64, error) {
	if !excludeSpan {
		var spanBytes int64
		for spanIdx := range b.spans {
			spanBytes += int64(len(b.spans[spanIdx]))
		}
		return spanBytes, 0, nil
	}
	rowBytes := spanIDAndTagBytes(b)
	if chargeErr := query.Charge(ctx, rowBytes); chargeErr != nil {
		return 0, 0, chargeErr
	}
	if total := usedBytes + int64(rowBytes); budgetBytes > 0 && usedBytes > 0 && total > budgetBytes {
		return 0, rowBytes, fmt.Errorf("%w: used %d bytes, budget %d bytes", errVectorizedTraceQueryMemoryBudgetExceeded, total, budgetBytes)
	}
	return int64(rowBytes), rowBytes, nil
}

// spanIDAndTagBytes is the size of the decoded span IDs and projected tag values of b.
func spanIDAndTagBytes(b *block) uint64 {
	var n int
	for _, spanID := range b.spanIDs {
		n += len(spanID)
	}
	for tagIdx := range b.tags {
		for _, value := range b.tags[tagIdx].values {
			n += len(value)
		}
	}
	return uint64(n)
}

func releaseRemainingBlockCursors(batch *scanBatch, start int) {
	for cursorIdx := start; cursorIdx < len(batch.cursors); cursorIdx++ {
		releaseBlockCursor(batch.cursors[cursorIdx])
	}
	batch.cursors = nil
}

// findBlockTag returns the tag whose decoded name and value type match the schema
// expectation, or nil when no such tag exists. A name match with a mismatched type
// keeps scanning so a correctly-typed variant still wins. It matches a projected
// tag name+type against a decoded block's []tag (here tmpBlock.tags).
func findBlockTag(tags []tag, tagName string, schemaTagTypes map[string]pbv1.ValueType) *tag {
	schemaType, hasSchemaType := schemaTagTypes[tagName]
	if !hasSchemaType {
		return nil
	}
	for tagIdx := range tags {
		blockTag := &tags[tagIdx]
		if decodeTypedTag(blockTag.name) != tagName || blockTag.valueType != schemaType {
			continue
		}
		return blockTag
	}
	return nil
}

func releaseVectorizedScanBatch(batch *scanBatch) {
	if batch == nil {
		return
	}
	for _, cursor := range batch.cursors {
		if cursor != nil {
			releaseBlockCursor(cursor)
		}
	}
	batch.cursors = nil
	for _, snapshot := range batch.snapshots {
		snapshot.decRef()
	}
	batch.snapshots = nil
}

func sidxInstancesToVectorizedIterators(
	ctx context.Context,
	instances []sidx.SIDX,
	req sidx.QueryRequest,
) ([]itersort.Iterator[*vtrace.MergeItem], error) {
	iters := make([]itersort.Iterator[*vtrace.MergeItem], 0, len(instances))
	for instanceIdx, instance := range instances {
		responses, queryErr := instance.QuerySync(ctx, req)
		if queryErr != nil {
			return nil, fmt.Errorf("query sidx instance %d synchronously: %w", instanceIdx, queryErr)
		}
		batches, convertErr := sidxResponsesToVectorizedBatches(responses)
		if convertErr != nil {
			return nil, fmt.Errorf("convert sidx instance %d response: %w", instanceIdx, convertErr)
		}
		iters = append(iters, vtrace.NewSidxResponseIterator(batches))
	}
	return iters, nil
}

func (t *trace) buildVectorizedPhase1TraceBatch(
	ctx context.Context,
	qo queryOptions,
	sidxInstances []sidx.SIDX,
	req sidx.QueryRequest,
	useSIDX bool,
	maxTraceSize int,
) (traceBatch, error) {
	batchSize := t.vectorized.BatchSize
	maxRows := uint32(0)
	if maxTraceSize > 0 {
		maxRows = uint32(maxTraceSize)
	}
	switch {
	case len(qo.traceIDs) > 0:
		// The whole list goes to Phase 1, not its first maxTraceSize entries: the limit counts the traces that exist, and
		// nothing here knows which IDs those are. A list is sorted, so cutting it first drops the IDs that sort last whether
		// or not they exist, and an ID that is missing or repeated inside the window leaves fewer traces than the limit asks
		// for; on a cluster every data node would cut a list it holds only some of. Phase 1 deduplicates the IDs, and the
		// limit is applied to the traces that come back, so the work is bounded by the list the caller sent.
		plan, buildErr := vtrace.BuildStaticPhase1(qo.traceIDs, nil, 0, batchSize)
		if buildErr != nil {
			return traceBatch{}, fmt.Errorf("build static vectorized trace phase1: %w", buildErr)
		}
		return drainVectorizedPhase1(ctx, plan, 0)
	case useSIDX:
		iters, iterErr := sidxInstancesToVectorizedIterators(ctx, sidxInstances, req)
		if iterErr != nil {
			return traceBatch{}, iterErr
		}
		// Ordered SIDX path: cap Phase-1 at maxRows (= offset+limit) so only the top-N
		// distinct trace IDs in sorted-merge order are carried forward and materialized.
		// The merge is globally sorted, so the first maxRows traces are exactly the window
		// the outer traceLimit keeps; carrying the full match set (maxRows=0) wastes span
		// decode on traces the limit discards. maxRows=0 (no limit set) stays uncapped.
		plan, buildErr := vtrace.BuildMergePhase1(iters, sidxRequestDesc(req), maxRows, batchSize)
		if buildErr != nil {
			return traceBatch{}, fmt.Errorf("build ordered vectorized trace phase1: %w", buildErr)
		}
		return drainVectorizedPhase1(ctx, plan, 0)
	default:
		return traceBatch{}, fmt.Errorf("invalid query options: either traceIDs or order must be specified")
	}
}

// traceCompletionWindow bounds how far outside a trace query's time range
// Phase 2 (fetching all spans of an already-selected trace ID) looks for the
// remaining spans of that trace. Segments are per-day (local time) and each
// span is written to the segment matching its own timestamp (see
// write_standalone.go), so a trace whose spans straddle a segment boundary
// can have some spans fall just outside the segments Phase 1 selected.
// Widening Phase 2's segment selection by this window on both sides recovers
// those spans while keeping the extra segment lookup bounded; it never
// changes which trace IDs are selected, only which segments are read to
// complete the ones Phase 1 already picked.
const traceCompletionWindow = time.Hour

// buildConsistentVectorizedScanBatch keeps ordered SIDX selection and core
// snapshot acquisition inside the same publication view. Once the core
// snapshots have been acquired, their references keep the selected parts alive
// and the publication fence can be released before data is decoded.
//
// When Phase 1 selects at least one trace ID, Phase 2 widens the tables it
// scans to every segment overlapping the query range extended by
// traceCompletionWindow on both sides (see widenTablesForTraceCompletion), so
// a trace whose spans straddle a segment boundary is returned complete. The
// widened lookup is skipped when the segments already selected (selected)
// cover the widened range with no gap, since it could not add a table. tsdb
// may be nil (e.g. in tests that do not exercise widening), in which case
// Phase 2 scans exactly the tables it was given. The returned segments are
// newly acquired references the caller owns and must release exactly once;
// they are nil whenever no widening occurred.
func (t *trace) buildConsistentVectorizedScanBatch(
	ctx context.Context,
	tables []*tsTable,
	qo queryOptions,
	sidxInstances []sidx.SIDX,
	req sidx.QueryRequest,
	useSIDX bool,
	maxTraceSize int,
	tsdb storage.TSDB[*tsTable, option],
	selected []storage.Segment[*tsTable, option],
	timeRange timestamp.TimeRange,
) (*scanBatch, []storage.Segment[*tsTable, option], error) {
	var releasePublicationView func()
	if useSIDX {
		releasePublicationView = acquireSnapshotPublicationView(tables)
		defer releasePublicationView()
	}

	phase1Batch, phase1Err := t.buildVectorizedPhase1TraceBatch(ctx, qo, sidxInstances, req, useSIDX, maxTraceSize)
	if phase1Err != nil {
		return nil, nil, phase1Err
	}

	scanTables := tables
	var extraSegments []storage.Segment[*tsTable, option]
	if tsdb != nil && len(phase1Batch.traceIDsOrder) > 0 && !segmentsCover(selected, traceCompletionRange(timeRange)) {
		var widenErr error
		scanTables, extraSegments, widenErr = widenTablesForTraceCompletion(tsdb, timeRange, tables)
		if widenErr != nil {
			return nil, nil, widenErr
		}
	}

	batch, scanErr := t.buildVectorizedScanBatch(ctx, scanTables, qo, phase1Batch)
	if scanErr != nil {
		releaseTraceCompletionSegments(extraSegments)
		return nil, nil, scanErr
	}
	return batch, extraSegments, nil
}

// traceCompletionRange returns timeRange extended by traceCompletionWindow on
// both sides, inclusive at both ends.
func traceCompletionRange(timeRange timestamp.TimeRange) timestamp.TimeRange {
	return timestamp.NewInclusiveTimeRange(
		timeRange.Start.Add(-traceCompletionWindow),
		timeRange.End.Add(traceCompletionWindow),
	)
}

// segmentsCover reports whether the segments' time ranges cover target with
// no gap. A query usually selects a single segment, which is checked without
// allocating.
func segmentsCover(segments []storage.Segment[*tsTable, option], target timestamp.TimeRange) bool {
	switch len(segments) {
	case 0:
		return false
	case 1:
		segmentRange := segments[0].GetTimeRange()
		return !segmentRange.Start.After(target.Start) && segmentRange.End.After(target.End)
	}
	ranges := make([]timestamp.TimeRange, 0, len(segments))
	for _, segment := range segments {
		ranges = append(ranges, segment.GetTimeRange())
	}
	return rangesCover(ranges, target)
}

// rangesCover reports whether ranges, taken together, cover target with no
// gap. Segment ranges are [Start, End); target is inclusive at both ends, so
// coverage must reach past target.End. ranges is sorted in place.
func rangesCover(ranges []timestamp.TimeRange, target timestamp.TimeRange) bool {
	slices.SortFunc(ranges, func(a, b timestamp.TimeRange) int { return a.Start.Compare(b.Start) })
	covered := target.Start
	for _, segmentRange := range ranges {
		if segmentRange.Start.After(covered) {
			return false
		}
		if segmentRange.End.After(covered) {
			covered = segmentRange.End
		}
		if covered.After(target.End) {
			return true
		}
	}
	return false
}

// widenTablesForTraceCompletion selects the segments overlapping
// [timeRange.Start-traceCompletionWindow, timeRange.End+traceCompletionWindow]
// that contribute tables not already present in tables (compared by pointer
// identity, since SelectSegments returns the same *segment reopened rather
// than a copy), appends those tables to the returned slice, and returns the
// newly-acquired segment references the caller must release exactly once. A
// candidate segment whose tables are all already known (typically the
// already-selected segment itself, re-returned by the widened lookup) is
// released immediately since it contributes nothing new. TTL-expired segments
// are excluded the same way the original SelectSegments call excludes them.
func widenTablesForTraceCompletion(
	tsdb storage.TSDB[*tsTable, option],
	timeRange timestamp.TimeRange,
	tables []*tsTable,
) ([]*tsTable, []storage.Segment[*tsTable, option], error) {
	candidateSegments, err := tsdb.SelectSegments(traceCompletionRange(timeRange), true)
	if err != nil {
		return tables, nil, err
	}
	if len(candidateSegments) == 0 {
		return tables, nil, nil
	}

	known := make(map[*tsTable]struct{}, len(tables))
	for _, table := range tables {
		known[table] = struct{}{}
	}

	combined := tables
	extraSegments := make([]storage.Segment[*tsTable, option], 0, len(candidateSegments))
	for _, segment := range candidateSegments {
		newTables, _ := segment.Tables()
		added := false
		for _, table := range newTables {
			if _, exists := known[table]; exists {
				continue
			}
			known[table] = struct{}{}
			combined = append(combined, table)
			added = true
		}
		if added {
			extraSegments = append(extraSegments, segment)
			continue
		}
		// Every table this segment owns is already covered by the original
		// selection (typically because the widened range re-selected the same
		// segment): this reference is redundant, so release it now rather
		// than threading a no-op segment through the rest of the query.
		segment.DecRef()
	}
	return combined, extraSegments, nil
}

// releaseTraceCompletionSegments releases every segment widenTablesForTraceCompletion
// acquired. Used on Phase 2 scan failure, where the caller never gets a chance
// to fold these segments into the result's own release path.
func releaseTraceCompletionSegments(segments []storage.Segment[*tsTable, option]) {
	for i := range segments {
		segments[i].DecRef()
	}
}

func acquireSnapshotPublicationView(tables []*tsTable) func() {
	locked := make([]*tsTable, 0, len(tables))
	seen := make(map[*tsTable]struct{}, len(tables))
	for _, table := range tables {
		if table == nil {
			continue
		}
		if _, exists := seen[table]; exists {
			continue
		}
		seen[table] = struct{}{}
		table.snapshotPublicationMu.RLock()
		locked = append(locked, table)
	}
	return func() {
		for tableIdx := len(locked) - 1; tableIdx >= 0; tableIdx-- {
			locked[tableIdx].snapshotPublicationMu.RUnlock()
		}
	}
}

func (t *trace) buildVectorizedScanBatch(ctx context.Context, tables []*tsTable, qo queryOptions, batch traceBatch) (*scanBatch, error) {
	if batch.err != nil {
		return &scanBatch{traceBatch: batch, err: batch.err}, nil
	}
	snapshots := make([]*snapshot, 0, len(tables))
	for _, table := range tables {
		s := table.currentSnapshot()
		if s == nil {
			continue
		}
		snapshots = append(snapshots, s)
	}
	if len(snapshots) == 0 {
		return &scanBatch{traceBatch: batch}, nil
	}

	cursors, scanErr := t.scanVectorizedTraceIDs(ctx, snapshots, qo, batch)
	if scanErr != nil {
		for _, s := range snapshots {
			s.decRef()
		}
		return nil, scanErr
	}
	return &scanBatch{
		traceBatch: batch,
		cursors:    cursors,
		snapshots:  snapshots,
	}, nil
}

// scanVectorizedTraceIDs scans the parts of the snapshots for the traces of the batch and returns a cursor for each block it
// finds. A query by trace ID that has a cap does not scan every ID: the IDs are scanned in windows of as many IDs as traces
// are still wanted, and the scan stops once the traces found reach the cap. An ID that is missing, or the second of two
// that name one trace, only costs the next window, and the work stays proportional to the traces wanted instead of to the
// list the caller sent.
func (t *trace) scanVectorizedTraceIDs(ctx context.Context, snapshots []*snapshot, qo queryOptions, batch traceBatch) ([]*blockCursor, error) {
	scanWindow := func(window traceBatch) ([]*blockCursor, error) {
		partSelectionCtx, finishPartSelection := startPartSelectionSpan(ctx, &window, snapshots)
		parts, groupedIDs, metrics := selectVectorizedTraceParts(window, snapshots)
		if finishPartSelection != nil {
			finishPartSelection(metrics, len(parts))
		}
		return t.scanPartsInlineSync(partSelectionCtx, parts, groupedIDs, qo)
	}
	if len(qo.traceIDs) == 0 || qo.maxTraces <= 0 || len(batch.traceIDsOrder) <= qo.maxTraces {
		return scanWindow(batch)
	}
	var cursors []*blockCursor
	found := make(map[string]struct{}, qo.maxTraces)
	ids := batch.traceIDsOrder
	for start := 0; start < len(ids) && len(found) < qo.maxTraces; {
		end := min(start+qo.maxTraces-len(found), len(ids))
		window := traceBatch{
			seq:           batch.seq,
			traceIDs:      map[uint64][]string{0: ids[start:end]},
			traceIDsOrder: ids[start:end],
			keys:          make(map[string]int64, end-start),
		}
		for _, id := range ids[start:end] {
			window.keys[id] = batch.keys[id]
		}
		windowCursors, err := scanWindow(window)
		if err != nil {
			for _, cursor := range cursors {
				releaseBlockCursor(cursor)
			}
			return nil, err
		}
		for _, cursor := range windowCursors {
			found[cursor.bm.traceID] = struct{}{}
		}
		cursors = append(cursors, windowCursors...)
		start = end
	}
	return cursors, nil
}

func selectVectorizedTraceParts(batch traceBatch, snapshots []*snapshot) ([]*part, [][]string, *partSelectionMetrics) {
	parts := make([]*part, 0)
	groupedIDs := make([][]string, 0)
	allTraceIDs := make([]string, 0)
	for _, ids := range batch.traceIDs {
		allTraceIDs = append(allTraceIDs, ids...)
	}
	sort.Strings(allTraceIDs)

	bloomFilteredPartIDs := make([]uint64, 0)
	totalGroupedIDs := 0
	for _, s := range snapshots {
		for _, pw := range s.parts {
			p := pw.p
			partID := p.partMetadata.ID

			sidxSet := make(map[string]struct{})
			if traceIDsFromSIDX, exists := batch.traceIDs[partID]; exists {
				for _, id := range traceIDsFromSIDX {
					sidxSet[id] = struct{}{}
				}
			}
			var idsForPart []string
			for _, traceID := range allTraceIDs {
				if _, inSIDX := sidxSet[traceID]; inSIDX || p.traceIDFilter.filter.MightContain(convert.StringToBytes(traceID)) {
					idsForPart = append(idsForPart, traceID)
				}
			}
			if len(idsForPart) > 0 {
				parts = append(parts, p)
				groupedIDs = append(groupedIDs, idsForPart)
				totalGroupedIDs += len(idsForPart)
				continue
			}
			bloomFilteredPartIDs = append(bloomFilteredPartIDs, partID)
		}
	}
	return parts, groupedIDs, &partSelectionMetrics{
		bloomFilteredPartIDs: bloomFilteredPartIDs,
		totalGroupedIDs:      totalGroupedIDs,
	}
}

func sidxRequestDesc(req sidx.QueryRequest) bool {
	return req.Order != nil && req.Order.Sort == modelv1.Sort_SORT_DESC
}

func sidxResponseToVectorizedBatch(resp *sidx.QueryResponse) (*vtrace.SidxRowBatch, error) {
	if resp == nil {
		return nil, nil
	}
	if validateErr := resp.Validate(); validateErr != nil {
		return nil, fmt.Errorf("invalid sidx query response: %w", validateErr)
	}
	out := &vtrace.SidxRowBatch{
		Error:   resp.Error,
		Keys:    append([]int64(nil), resp.Keys...),
		Data:    make([][]byte, len(resp.Data)),
		SIDs:    make([]int64, len(resp.SIDs)),
		PartIDs: make([]int64, len(resp.PartIDs)),
	}
	for rowIdx, data := range resp.Data {
		out.Data[rowIdx] = append([]byte(nil), data...)
	}
	for rowIdx, seriesID := range resp.SIDs {
		out.SIDs[rowIdx] = int64(seriesID)
	}
	for rowIdx, partID := range resp.PartIDs {
		out.PartIDs[rowIdx] = int64(partID)
	}
	return out, nil
}

func sidxResponsesToVectorizedBatches(responses []*sidx.QueryResponse) ([]*vtrace.SidxRowBatch, error) {
	out := make([]*vtrace.SidxRowBatch, 0, len(responses))
	for _, resp := range responses {
		batch, convertErr := sidxResponseToVectorizedBatch(resp)
		if convertErr != nil {
			return nil, convertErr
		}
		if batch != nil {
			out = append(out, batch)
		}
	}
	return out, nil
}

func drainVectorizedPhase1(ctx context.Context, plan *vtrace.Phase1Plan, seq int) (traceBatch, error) {
	if plan == nil || plan.Pipeline == nil || plan.Carry == nil {
		return traceBatch{}, fmt.Errorf("vectorized trace phase1 plan is nil")
	}
	if initErr := plan.Pipeline.Init(ctx); initErr != nil {
		return traceBatch{}, fmt.Errorf("initialize vectorized trace phase1: %w", initErr)
	}
	defer plan.Pipeline.Close() //nolint:errcheck // best-effort cleanup; query result path reports pull errors.
	for {
		batch, nextErr := plan.Pipeline.Next(ctx)
		if nextErr != nil {
			return traceBatch{}, fmt.Errorf("pull vectorized trace phase1: %w", nextErr)
		}
		if batch == nil {
			break
		}
	}
	carry := plan.Carry
	return traceBatch{
		seq:           seq,
		traceIDs:      cloneTraceIDsByPart(carry.TraceIDsByPart()),
		traceIDsOrder: append([]string(nil), carry.Order()...),
		keys:          maps.Clone(carry.Keys()),
	}, nil
}

func cloneTraceIDsByPart(in map[int64][]string) map[uint64][]string {
	out := make(map[uint64][]string, len(in))
	for partID, traceIDs := range in {
		out[uint64(partID)] = slices.Clone(traceIDs)
	}
	return out
}
