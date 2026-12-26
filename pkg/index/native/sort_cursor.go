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

package native

import (
	"bytes"
	"container/heap"
	"context"
	"errors"
	"fmt"
	"sort"
	"sync/atomic"

	roaringpkg "github.com/RoaringBitmap/roaring"

	"github.com/apache/skywalking-banyandb/pkg/index/internal/nativeice"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

// SortSegmentHook observes lazy segment activation in SortCursor.
type SortSegmentHook func(ctx context.Context, segmentOrder int, segmentID uint64, retainedBytes uint64) error

type sortSegmentHookHolder struct {
	fn SortSegmentHook
}

var sortSegmentHook atomic.Pointer[sortSegmentHookHolder]

// SetSortSegmentHookForTest installs a process-wide callback invoked before
// SortCursor lazily activates each segment. Tests must serialize overrides and
// call the returned restore function.
func SetSortSegmentHookForTest(fn SortSegmentHook) func() {
	var next *sortSegmentHookHolder
	if fn != nil {
		next = &sortSegmentHookHolder{fn: fn}
	}
	prev := sortSegmentHook.Swap(next)
	return func() { sortSegmentHook.Store(prev) }
}

// SortKey is a complete keyset cursor position. Segment and document
// coordinates make equal repeated values and duplicate identifiers stable.
// Callers should treat the byte slices as immutable and owned by the cursor.
//
//nolint:govet // key fields are grouped for the public cursor contract.
type SortKey struct {
	Value          []byte
	Missing        bool
	Identifier     []byte
	Segment        uint64
	DocumentNumber uint64
}

// SortCursorRequest describes one pinned-view candidate selection and one
// bounded ordered page. Selection terms are exact encoded bytes; analyzer and
// numeric conversion remain caller responsibilities.
//
//nolint:govet // request fields remain grouped by the public cursor contract.
type SortCursorRequest struct {
	Selection TermSetRequest
	Range     *RangeRequest
	// IndexedSortValues guarantees that every sort doc value is also an exact indexed term.
	// It enables incremental dictionary traversal; raw/analyzed-only sort values retain the compatibility scan.
	IndexedSortValues bool
	// SortValuePrefix restricts ordered terms to the exact sort-value encoding, excluding numeric trie approximations.
	SortValuePrefix []byte
	// Filter narrows candidates at posting level per segment before decoding
	// any document, avoiding upfront cross-segment matching-ID materialization.
	Filter    *PostingFilter
	SortField string
	Desc      bool
	PageSize  int
}

// SortedHit is a candidate-only projection with the selected sort value.
// Repeated values use the smallest encoded value and missing values sort last
// in both directions.
//
//nolint:govet // projection fields are grouped for the public cursor contract.
type SortedHit struct {
	QueryHit
	SortValue []byte
	Missing   bool
}

//nolint:govet // segment state is grouped by immutable view ownership.
type sortCursorSegment struct {
	segment    *memorySegment
	segmentID  uint64
	candidates *roaringpkg.Bitmap
	timeClass  timeClass
	all        bool
	loaded     bool
	exhausted  bool
	// timeExact records that every candidate here is already known to be in
	// the query's time range, because the range contains the segment's bounds
	// or the _timestamp trie selected exactly the in-range documents. It lets
	// project skip the per-document range comparison while still requiring a
	// timestamp.
	timeExact bool
}

// SortCursor traverses exact indexed sort values with bounded posting readers,
// dictionary cursors and one equal-key run per active segment. Raw-only sort
// values retain the compatibility candidate-bitmap and page-frontier path.
// Equal-key runs (including missing values) require memory proportional to their
// width. The caller keeps the ReadView pinned until Close and must not close
// the view concurrently with cursor operations.
//
//nolint:govet // cursor state is grouped by pinned view and continuation.
type SortCursor struct {
	view           *ReadView
	ctx            context.Context
	request        SortCursorRequest
	patterns       compiledTermPatterns
	filter         *compiledPostingFilter
	sortField      string
	desc           bool
	pageSize       int
	timeRange      *TimeRange
	after          *SortKey
	afterTimestamp int64
	segments       []sortCursorSegment
	segIndexByID   map[uint64]int
	ordered        *orderedSortCursor
	lazy           bool
	closed         bool
}

func validateSortCursorSelection(request SortCursorRequest) error {
	switch {
	case request.Range != nil:
		if len(request.Selection.Terms) != 0 || request.Selection.Field != "" {
			return fmt.Errorf("sort cursor cannot combine range and exact selection: %w", ErrInvalidQuery)
		}
		return nil
	case len(request.Selection.Terms) == 0 && len(request.Selection.Prefix) == 0 && len(request.Selection.Wildcard) == 0 && len(request.Selection.WildcardPatterns) == 0:
		if request.Selection.Field != "" {
			return fmt.Errorf("sort cursor empty selection requires no field: %w", ErrQueryLimit)
		}
		return nil
	default:
		return validateTermSetRequest(request.Selection)
	}
}

// sortCursorCandidates computes one segment's starting candidate set for a
// sort cursor request, before time-range narrowing: a Range selection, an
// empty selection (every ordinal, or a series' postings when scoped), or an
// exact term-set selection. all reports the "every ordinal" representation
// the empty, unscoped selection uses instead of a bitmap.
func sortCursorCandidates(
	ctx context.Context, segment *memorySegment, request SortCursorRequest, patterns compiledTermPatterns,
) (candidates *roaringpkg.Bitmap, all bool, err error) {
	switch {
	case request.Range != nil:
		rangeRequest := *request.Range
		if rangeRequest.Scope.SeriesField == "" {
			rangeRequest.Scope = request.Selection.Scope
		}
		candidates, err = rangeCandidates(ctx, segment, rangeRequest)
		return candidates, false, err
	case len(request.Selection.Terms) == 0 && len(request.Selection.Prefix) == 0 && len(request.Selection.Wildcard) == 0 && len(request.Selection.WildcardPatterns) == 0:
		if request.Selection.Scope.SeriesField == "" {
			return nil, true, nil
		}
		candidates, err = seriesCandidates(ctx, segment, request.Selection.Scope)
		return candidates, false, err
	default:
		// MaxCandidates is deferred to the cross-segment total check NewSortCursor
		// makes after time narrowing, like the original per-term selection already did.
		selection := request.Selection
		selection.MaxCandidates = 0
		candidates, err = exactCandidates(ctx, segment, selection, patterns)
		return candidates, false, err
	}
}

// NewSortCursor creates a keyset-paginated ordered cursor over one pinned
// root. A positive MaxCandidates is enforced globally across segments.
//
//nolint:contextcheck // nativeice posting access has no context-capable variant yet.
func (v *ReadView) NewSortCursor(ctx context.Context, request SortCursorRequest) (*SortCursor, error) {
	if err := v.check(ctx); err != nil {
		return nil, err
	}
	if request.SortField == "" || request.PageSize <= 0 {
		return nil, fmt.Errorf("sort cursor requires field and positive page size: %w", ErrQueryLimit)
	}
	if request.Range != nil && len(request.Selection.WildcardPatterns) != 0 {
		return nil, fmt.Errorf("sort cursor cannot combine range and wildcard pattern selection: %w", ErrInvalidQuery)
	}
	if err := validateSortCursorSelection(request); err != nil {
		return nil, err
	}
	compiledFilter, filterErr := compilePostingFilter(ctx, request.Filter)
	if filterErr != nil {
		return nil, filterErr
	}

	hasMaxCandidates := request.Selection.MaxCandidates != 0 || (request.Range != nil && request.Range.MaxCandidates != 0)
	cursor := &SortCursor{
		view:      v,
		ctx:       ctx,
		request:   request,
		filter:    compiledFilter,
		sortField: request.SortField,
		desc:      request.Desc,
		pageSize:  request.PageSize,
		timeRange: request.Selection.Scope.TimeRange,
		lazy:      !hasMaxCandidates,
	}

	if len(v.root.segments) == 0 && len(request.Selection.WildcardPatterns) == 0 {
		return cursor, nil
	}

	selectionPatterns, patternErr := compileTermPatterns(ctx, request.Selection, nil)
	if patternErr != nil {
		return nil, patternErr
	}
	cursor.patterns = selectionPatterns
	if len(v.root.segments) == 0 {
		return cursor, nil
	}

	var order []int
	if request.SortField == timestampField {
		order = v.topTimeSegmentOrder(request.Desc)
	} else {
		order = make([]int, len(v.root.segments))
		for i := range order {
			order[i] = i
		}
	}
	cursor.segIndexByID = make(map[uint64]int, len(order))
	timeRange := request.Selection.Scope.TimeRange
	var total uint64
	for _, index := range order {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		current := v.root.segments[index]
		segment, ok := current.(*memorySegment)
		if !ok {
			return nil, fmt.Errorf("sort cursor segment %d has type %T", index, current)
		}
		// Classify the time footer upfront: disjoint segments never allocate
		// candidate bitmaps or enter the cursor segment list.
		class := classifyTime(segment.handle, timeRange)
		if class == timeDisjoint {
			v.owner.recordTimeClass("disjoint")
			continue
		}
		seg := sortCursorSegment{
			segment:   segment,
			segmentID: uint64(index),
			timeClass: class,
		}
		if hasMaxCandidates {
			if err := cursor.loadSegment(ctx, len(cursor.segments), &seg); err != nil {
				return nil, err
			}
			if seg.candidates != nil {
				total += seg.candidates.GetCardinality()
			}
			if request.Selection.MaxCandidates != 0 && total > request.Selection.MaxCandidates {
				return nil, ErrQueryLimit
			}
			if request.Range != nil && request.Range.MaxCandidates != 0 && total > request.Range.MaxCandidates {
				return nil, ErrQueryLimit
			}
		}
		cursor.segIndexByID[seg.segmentID] = len(cursor.segments)
		cursor.segments = append(cursor.segments, seg)
	}
	if err := cursor.enableOrdered(ctx, hasMaxCandidates); err != nil {
		return nil, err
	}
	return cursor, nil
}

func (c *SortCursor) enableOrdered(ctx context.Context, hasMaxCandidates bool) error {
	if hasMaxCandidates || (!c.request.IndexedSortValues && c.sortField != timestampField) {
		return nil
	}
	// Older or raw native segments may carry sort-only values with no ordered dictionary.
	for _, seg := range c.segments {
		_, frequency, err := seg.segment.handle.reader.FieldStats(c.sortField)
		if err != nil {
			return err
		}
		if frequency == 0 {
			names, nameErr := seg.segment.handle.fieldNames()
			if nameErr != nil {
				return nameErr
			}
			if _, present := names[c.sortField]; present {
				return nil
			}
		}
	}
	if err := query.ReserveAllocation(ctx, uint64(len(c.segments))*8+64); err != nil {
		return err
	}
	c.ordered = newOrderedSortCursor(c)
	return nil
}

// loadSegment evaluates postings, filter, and time narrowing for one segment
// and stores its privately owned, run-optimized candidate bitmap.
func (c *SortCursor) loadSegment(ctx context.Context, segOrder int, seg *sortCursorSegment) error {
	if c.lazy {
		if h := sortSegmentHook.Load(); h != nil && h.fn != nil {
			if err := h.fn(ctx, segOrder, seg.segmentID, c.RetainedBytes()); err != nil {
				return err
			}
		}
	}
	candidates, all, err := sortCursorCandidates(ctx, seg.segment, c.request, c.patterns)
	if err != nil {
		return err
	}
	if c.filter != nil {
		if all {
			candidates = roaringpkg.New()
			candidates.AddRange(0, seg.segment.handle.count)
			all = false
		}
		candidates, err = narrowByFilter(ctx, seg.segment, candidates, c.filter)
		c.filter.clearSegment(seg.segment)
		if err != nil {
			return err
		}
	}
	beforeCardinality := cardinalityOf(seg.segment, candidates)
	timeExact := true
	if seg.timeClass == timeOverlap {
		narrowed, exact, narrowErr := narrowCandidatesToRange(ctx, seg.segment, candidates, seg.timeClass, c.timeRange)
		if narrowErr != nil {
			return narrowErr
		}
		if exact {
			candidates, timeExact = narrowed, true
			all = false
		} else {
			timeExact = false
		}
	}
	recordSegmentTimeClass(c.view.owner, seg.timeClass, timeExact, beforeCardinality, cardinalityOf(seg.segment, candidates))
	if all {
		candidates = roaringpkg.New()
		candidates.AddRange(0, seg.segment.handle.count)
	}
	if candidates != nil && len(seg.segment.deleted) > 0 {
		for number := range seg.segment.deleted {
			candidates.Remove(uint32(number))
		}
	}
	seg.loaded = true
	seg.timeExact = timeExact
	if candidates == nil || candidates.IsEmpty() {
		seg.candidates = nil
		seg.exhausted = true
		return nil
	}
	candidates.RunOptimize()
	seg.candidates = candidates
	return nil
}

// pageCtx pairs the caller's pull context (cancellation/deadline) with the
// cursor's allocation scope when one was attached at creation time.
func (c *SortCursor) pageCtx(ctx context.Context) context.Context {
	if scope, ok := query.AllocationScopeFromContext(c.ctx); ok {
		return query.WithExistingAllocationScope(ctx, scope)
	}
	return ctx
}

// RetainedBytes reports query-owned reader buffers, equal-key runs and cursor
// continuation state, or candidate bitmaps on the compatibility path. Shared
// pinned-index caches and the returned page are accounted by their owners.
func (c *SortCursor) RetainedBytes() uint64 {
	if c == nil || c.closed {
		return 0
	}
	if c.ordered != nil {
		return c.ordered.retainedBytes()
	}
	var total uint64
	for i := range c.segments {
		seg := &c.segments[i]
		if !seg.loaded || seg.exhausted || seg.candidates == nil {
			continue
		}
		total += seg.candidates.GetSizeInBytes() + 64
	}
	if c.after != nil {
		total += uint64(len(c.after.Value)+len(c.after.Identifier)) + 64
	}
	return total
}

// NextPage returns the next ordered page and advances its keyset position.
// Cancellation is checked between candidates and leaves the cursor closeable.
//
//nolint:contextcheck // pageCtx merges pull cancellation with the active allocation scope.
func (c *SortCursor) NextPage(ctx context.Context) ([]SortedHit, error) {
	if c == nil || c.closed {
		return nil, errors.New("native: sort cursor closed")
	}
	if err := c.view.check(ctx); err != nil {
		return nil, err
	}
	if err := c.ctx.Err(); err != nil {
		return nil, err
	}
	pageCtx := c.pageCtx(ctx)
	if c.ordered != nil {
		return c.ordered.nextPage(pageCtx)
	}
	if err := query.ReserveAllocation(pageCtx, uint64(c.pageSize)*128); err != nil {
		return nil, err
	}
	frontier := &sortedFrontier{items: make([]sortableHit, 0, c.pageSize)}
	for i := range c.segments {
		seg := &c.segments[i]
		if seg.exhausted {
			continue
		}
		if c.sortField == timestampField {
			if c.retireTimestampSegment(seg) {
				continue
			}
			// Segments are in topTimeSegmentOrder: once the frontier is full and
			// this segment's time bounds cannot beat its worst item, no later
			// segment can beat it either, so skip loading the remaining segments.
			if len(frontier.items) >= c.pageSize && !frontier.items[0].missing &&
				topTimeSegmentCannotBeat(seg.segment.handle, frontier.items[0].hit.Timestamp, c.desc) {
				break
			}
		}
		if !seg.loaded && !seg.all {
			if err := c.loadSegment(pageCtx, i, seg); err != nil {
				return nil, err
			}
			if seg.exhausted {
				continue
			}
		}
		var (
			handled bool
			err     error
		)
		if c.sortField == timestampField {
			handled, err = c.scanTimestampTriePage(pageCtx, seg, frontier)
		} else {
			handled, err = c.scanLadderPage(pageCtx, seg, frontier)
		}
		if err != nil {
			return nil, err
		}
		if handled {
			continue
		}
		if _, err := c.scanSegment(pageCtx, seg, seg.candidates, frontier); err != nil {
			return nil, err
		}
	}
	ordered := frontier.items
	sortSortableHits(ordered)
	bytes := uint64(len(ordered)) * 128
	for _, item := range ordered {
		bytes += uint64(len(item.value))*2 + uint64(len(item.hit.Identifier))
	}
	if err := query.ReserveAllocation(pageCtx, bytes); err != nil {
		return nil, err
	}
	result := make([]SortedHit, len(ordered))
	for index, item := range ordered {
		result[index] = SortedHit{QueryHit: item.hit, SortValue: append([]byte(nil), item.value...), Missing: item.missing}
	}
	if len(result) > 0 {
		c.recordPageEmitted(result)
	}
	return result, nil
}

// recordPageEmitted removes emitted ordinals from their segments so multi-page
// trie/ladder descents advance past emitted hits and exhausted segments release
// their candidate bitmaps immediately.
func (c *SortCursor) recordPageEmitted(result []SortedHit) {
	for _, hit := range result {
		if segIdx, ok := c.segIndexByID[hit.Segment]; ok {
			seg := &c.segments[segIdx]
			if seg.candidates != nil {
				seg.candidates.Remove(uint32(hit.DocumentNumber))
				if seg.candidates.IsEmpty() {
					seg.candidates = nil
					seg.exhausted = true
				}
			}
		}
	}
	last := result[len(result)-1]
	c.after = &SortKey{
		Value: append([]byte(nil), last.SortValue...), Missing: last.Missing,
		Identifier: append([]byte(nil), last.Identifier...), Segment: last.Segment,
		DocumentNumber: last.DocumentNumber,
	}
	c.afterTimestamp = last.Timestamp
	if c.sortField == timestampField {
		// Retire segments whose time bounds are now strictly behind the
		// cursor so RetainedBytes drops immediately after the final page
		// of a segment rather than waiting for the next NextPage call.
		for i := range c.segments {
			if !c.segments[i].exhausted {
				c.retireTimestampSegment(&c.segments[i])
			}
		}
	}
}

// retireTimestampSegment drops a segment once the cursor's timestamp position
// has passed its bounds and missing-timestamp documents are excluded by timeRange.
func (c *SortCursor) retireTimestampSegment(seg *sortCursorSegment) bool {
	if c.after == nil || c.after.Missing || c.timeRange == nil {
		return false
	}
	minBound, maxBound, known := segmentTimeBounds(seg.segment.handle)
	if !known {
		return false
	}
	if (!c.desc && maxBound < c.afterTimestamp) || (c.desc && minBound > c.afterTimestamp) {
		seg.candidates = nil
		seg.exhausted = true
		return true
	}
	return false
}

// scanTimestampTriePage serves any page of a _timestamp-ordered segment from
// its 16-level _timestamp trie, bounded by the segment footer, cursor position,
// and current frontier worst timestamp.
func (c *SortCursor) scanTimestampTriePage(ctx context.Context, seg *sortCursorSegment, frontier *sortedFrontier) (bool, error) {
	if !seg.timeExact || (c.after != nil && c.after.Missing) || seg.candidates == nil {
		return false, nil
	}
	if seg.candidates.GetCardinality() <= uint64(c.pageSize)*topTimeKeepFactor {
		return false, nil
	}
	minBound, maxBound, known := segmentTimeBounds(seg.segment.handle)
	if !known || !seg.segment.handle.trieUsable() {
		return false, nil
	}
	lower, upper := sortableInt64(minBound), sortableInt64(maxBound)
	if c.after != nil {
		if c.desc {
			upper = min(upper, sortableInt64(c.afterTimestamp))
		} else {
			lower = max(lower, sortableInt64(c.afterTimestamp))
		}
	}
	if len(frontier.items) >= c.pageSize && !frontier.items[0].missing {
		if c.desc {
			lower = max(lower, sortableInt64(frontier.items[0].hit.Timestamp))
		} else {
			upper = min(upper, sortableInt64(frontier.items[0].hit.Timestamp))
		}
	}
	if lower > upper {
		return true, nil
	}
	selected, err := trieDescent(ctx, seg.segment, timestampField, seg.candidates, lower, upper, c.desc, uint64(c.pageSize))
	if err != nil {
		return false, err
	}
	// When no timeRange is set, missing-timestamp documents are valid and not
	// indexed on the trie, so a short selection must fall back to full scan.
	if c.timeRange == nil && selected.GetCardinality() < uint64(c.pageSize) {
		return false, nil
	}
	local := &sortedFrontier{items: make([]sortableHit, 0, c.pageSize)}
	skipped, err := c.scanSegment(ctx, seg, selected, local)
	if err != nil {
		return false, err
	}
	if skipped > 0 {
		return false, nil
	}
	for _, item := range local.items {
		offerFrontier(frontier, item, c.pageSize)
	}
	return true, nil
}

// scanLadderPage serves any page of one segment from the sort field's ladder:
// because emitted ordinals are removed from seg.candidates, each subsequent
// page's descent skips exhausted prefix buckets and decodes only ~pageSize docs.
func (c *SortCursor) scanLadderPage(ctx context.Context, seg *sortCursorSegment, frontier *sortedFrontier) (bool, error) {
	if c.after != nil && c.after.Missing {
		return false, nil
	}
	selected, ok, err := ladderSelection(ctx, seg.segment, c.sortField, seg.candidates, c.desc, uint64(c.pageSize))
	if err != nil || !ok {
		return false, err
	}
	local := &sortedFrontier{items: make([]sortableHit, 0, c.pageSize)}
	skipped, err := c.scanSegment(ctx, seg, selected, local)
	if err != nil {
		return false, err
	}
	// A selected document that the projection skipped (it has no timestamp, or lies outside an unnarrowed time range) may
	// have displaced one that belongs to the page, so only a scan without skips is trusted.
	if skipped > 0 {
		ladderFallbacks.Add(1)
		return false, nil
	}
	for _, item := range local.items {
		offerFrontier(frontier, item, c.pageSize)
	}
	return true, nil
}

// scanSegment projects the given candidates of one segment into the frontier
// and returns how many it skipped.
func (c *SortCursor) scanSegment(
	ctx context.Context, current *sortCursorSegment, candidates *roaringpkg.Bitmap, frontier *sortedFrontier,
) (int, error) {
	var hasDocument func() bool
	var nextDocument func() uint64
	if candidates == nil {
		if !current.all {
			return 0, nil
		}
		var ordinal uint64
		hasDocument = func() bool { return ordinal < current.segment.handle.count }
		nextDocument = func() uint64 {
			value := ordinal
			ordinal++
			return value
		}
	} else {
		if candidates.IsEmpty() {
			return 0, nil
		}
		iterator := candidates.Iterator()
		hasDocument = iterator.HasNext
		nextDocument = func() uint64 { return uint64(iterator.Next()) }
	}
	skipped := 0
	var skippedDocs []uint32
	for hasDocument() {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if err := c.ctx.Err(); err != nil {
			return 0, err
		}
		documentNumber := nextDocument()
		hit, value, missing, err := c.project(ctx, current.segmentID, current.segment, documentNumber, current.timeExact)
		if err != nil {
			if errors.Is(err, errSkipSortCandidate) {
				skipped++
				skippedDocs = append(skippedDocs, uint32(documentNumber))
				continue
			}
			return 0, err
		}
		item := sortableHit{hit: hit, value: value, missing: missing, desc: c.desc}
		if c.after != nil && !sortKeyAfter(c.after, item) {
			continue
		}
		offerFrontier(frontier, item, c.pageSize)
	}
	if len(skippedDocs) > 0 && current.candidates != nil {
		for _, doc := range skippedDocs {
			current.candidates.Remove(doc)
		}
		if current.candidates.IsEmpty() {
			current.candidates = nil
			current.exhausted = true
		}
	}
	return skipped, nil
}

// offerFrontier keeps item when it ranks inside the first size items seen so far.
func offerFrontier(frontier *sortedFrontier, item sortableHit, size int) {
	if len(frontier.items) < size {
		heap.Push(frontier, item)
	} else if item.less(frontier.items[0]) {
		heap.Pop(frontier)
		heap.Push(frontier, item)
	}
}

// Close releases cursor scratch and is idempotent. The caller still owns the
// pinned ReadView and must close it separately.
func (c *SortCursor) Close() error {
	if c == nil || c.closed {
		return nil
	}
	c.closed = true
	if c.ordered != nil {
		_ = c.ordered.close()
		c.ordered = nil
	}
	c.segments = nil
	c.segIndexByID = nil
	c.filter = nil
	c.after = nil
	return nil
}

func (c *SortCursor) project(ctx context.Context, segmentID uint64, segment *memorySegment, documentNumber uint64, timeExact bool) (QueryHit, []byte, bool, error) {
	if _, deleted := segment.deleted[documentNumber]; deleted {
		return QueryHit{}, nil, true, errSkipSortCandidate
	}
	var identifier []byte
	var seriesID []byte
	var timestamp int64
	var timestampErr error
	var hasTimestamp bool
	visitErr := segment.handle.reader.VisitDocumentContext(ctx, documentNumber, func(document nativeice.StoredDocument) error {
		return document.VisitStoredFields(func(name string, value []byte) bool {
			if name == identifierField || name == seriesIDField {
				timestampErr = query.ReserveAllocation(ctx, uint64(len(value)))
				if timestampErr != nil {
					return false
				}
			}
			switch name {
			case identifierField:
				identifier = append([]byte(nil), value...)
			case seriesIDField:
				seriesID = append([]byte(nil), value...)
			case timestampField:
				timestamp, timestampErr = nativeice.DecodePrefixCodedInt64(value)
				if timestampErr == nil {
					hasTimestamp = true
				}
			}
			return timestampErr == nil
		})
	})
	if errors.Is(visitErr, errSkipSortCandidate) {
		return QueryHit{}, nil, true, visitErr
	}
	if visitErr != nil {
		return QueryHit{}, nil, false, visitErr
	}
	if timestampErr != nil {
		return QueryHit{}, nil, false, fmt.Errorf("decode timestamp: %w", timestampErr)
	}
	if identifier == nil {
		return QueryHit{}, nil, false, fmt.Errorf("document %d has no identifier: %w", documentNumber, ErrCorrupt)
	}
	if c.timeRange != nil {
		if !hasTimestamp {
			return QueryHit{}, nil, true, errSkipSortCandidate
		}
		if !timeExact && !c.timeRange.contains(timestamp) {
			return QueryHit{}, nil, true, errSkipSortCandidate
		}
	}
	values, valuesErr := segment.handle.reader.DocumentValuesContext(ctx, c.sortField, documentNumber)
	if valuesErr != nil {
		return QueryHit{}, nil, false, valuesErr
	}
	if err := reserveSortValueCopies(ctx, values); err != nil {
		return QueryHit{}, nil, false, err
	}
	value, missing := smallestDocValue(values)
	return QueryHit{Identifier: identifier, SeriesID: seriesID, Timestamp: timestamp, Segment: segmentID, DocumentNumber: documentNumber}, value, missing, nil
}

var errSkipSortCandidate = errors.New("native: skip sort candidate")

type sortedFrontier struct{ items []sortableHit }

func (h sortedFrontier) Len() int           { return len(h.items) }
func (h sortedFrontier) Less(i, j int) bool { return h.items[j].less(h.items[i]) }
func (h sortedFrontier) Swap(i, j int)      { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *sortedFrontier) Push(value any)    { h.items = append(h.items, value.(sortableHit)) }
func (h *sortedFrontier) Pop() any {
	last := h.items[len(h.items)-1]
	h.items = h.items[:len(h.items)-1]
	return last
}

func sortSortableHits(items []sortableHit) {
	sort.Slice(items, func(i, j int) bool { return items[i].less(items[j]) })
}

func sortKeyAfter(after *SortKey, item sortableHit) bool {
	if after.Missing != item.missing {
		return !after.Missing && item.missing
	}
	if !after.Missing && !bytes.Equal(after.Value, item.value) {
		if item.desc {
			return bytes.Compare(item.value, after.Value) < 0
		}
		return bytes.Compare(item.value, after.Value) > 0
	}
	if !bytes.Equal(after.Identifier, item.hit.Identifier) {
		return bytes.Compare(item.hit.Identifier, after.Identifier) > 0
	}
	if item.hit.Segment != after.Segment {
		return item.hit.Segment > after.Segment
	}
	return item.hit.DocumentNumber > after.DocumentNumber
}
