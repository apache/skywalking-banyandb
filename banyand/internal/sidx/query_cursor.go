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

package sidx

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"

	"github.com/dustin/go-humanize"

	"github.com/apache/skywalking-banyandb/api/common"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

var errReadPanicked = errors.New("reading a block of the query panicked")

const (
	// cursorKeptRowBytes prices what a row of a loaded block takes besides its stored bytes: its key and the header of its
	// payload.
	cursorKeptRowBytes = 8 + 24
	// cursorSeenRowBytes prices the entry of a row in the table of the rows already seen, which lives while its block is loaded.
	cursorSeenRowBytes = 112
	// cursorTagRowBytes prices what a loaded tag takes for a row while its block is loaded: the headers of its value and the
	// value it is converted into.
	cursorTagRowBytes = 64
)

// filterScratchSizer is a tag filter that can tell what matching takes beyond the tags it is given.
type filterScratchSizer interface {
	ScratchBytes(tags []*modelv1.Tag) uint64
}

// QueryRow is one row of a QueryCursor.
type QueryRow struct {
	Data     []byte
	SeriesID common.SeriesID
	PartID   uint64
	Key      int64
}

// QueryCursor returns the rows of a query over the snapshots of one or more SIDX instances in key order. It reads a block
// only when a row of that block may be the next one, so what it has read, and what it holds, follows the rows the caller
// took: the blocks whose key ranges overlap the current key, and the block metadata of the parts that do. A block drops
// the repeated data it holds itself; the caller has to expect the same data in several blocks.
//
// It is not safe for concurrent use.
type QueryCursor struct {
	err        error
	ctxErr     func() error
	pm         protector.Memory
	l          *logger.Logger
	tagsToLoad map[string]struct{}
	it         *iter
	heap       *blockCursorHeap
	span       *query.Span
	scan       *blockScanner
	metrics    *batchMetrics
	snapshots  []*Snapshot
	finishers  []func(error)
	// toleratedFilterErrors are the failures of the tag filter that do not end the cursor.
	toleratedFilterErrors []error
	req                   QueryRequest
	blockBytes            uint64
	exhausted             bool
	// reportFilterErrors is set by ReportFilterErrors, and reserveScratch by ReserveLoadScratch.
	reportFilterErrors bool
	reserveScratch     bool
}

// NewQueryCursor starts a query over snapshots. It takes over the references to them, which Close releases. The request
// must be valid; MaxBatchSize does not limit the rows.
//
// The query is counted in the metrics of every instance whose snapshot it reads, from this call until Close.
func NewQueryCursor(ctx context.Context, req QueryRequest, snapshots []*Snapshot, pm protector.Memory, l *logger.Logger) *QueryCursor {
	finishers := make([]func(error), 0, len(snapshots))
	for _, snap := range snapshots {
		finishers = append(finishers, snap.rec.beginQuery())
	}
	ctxErr := ctx.Err
	c := newQueryCursor(ctx, req, snapshots, pm, l)
	c.finishers, c.ctxErr = finishers, ctxErr
	return c
}

// newQueryCursor starts a query that records no metrics, for a caller that counts it itself.
func newQueryCursor(ctx context.Context, req QueryRequest, snapshots []*Snapshot, pm protector.Memory, l *logger.Logger) *QueryCursor {
	req.omitTags = true
	minKey, maxKey := extractKeyRange(req)
	asc := extractOrdering(req)
	c := &QueryCursor{
		pm:         pm,
		l:          l,
		tagsToLoad: determineTagsToLoad(req),
		it:         generateIter(),
		heap:       generateBlockCursorHeap(asc),
		snapshots:  snapshots,
		req:        req,
	}
	var parts []*part
	for _, snap := range snapshots {
		parts = append(parts, selectPartsForQuery(snap, minKey, maxKey, req.MinTimestamp, req.MaxTimestamp)...)
	}
	seriesIDs := append([]common.SeriesID(nil), req.SeriesIDs...)
	sort.Slice(seriesIDs, func(i, j int) bool { return seriesIDs[i] < seriesIDs[j] })

	// A filter can skip many blocks before the cursor gets one.
	clock := query.ScanClockFrom(ctx)
	skipRecorder := func(string, *blockMetadata) { clock.Progress() }
	ctx, c.span = startStreamingSpan(ctx, req)
	if c.span != nil {
		c.span.Tagf("min_key", "%d", minKey)
		c.span.Tagf("max_key", "%d", maxKey)
		c.span.Tagf("ascending", "%t", asc)
		c.span.Tagf("part_count", "%d", len(parts))
		c.span.Tagf("series_id_count", "%d", len(seriesIDs))
		c.metrics = &batchMetrics{}
		c.scan = &blockScanner{}
		c.scan.span, _ = query.GetTracer(ctx).StartSpan(ctx, "sidx.scan-blocks")
		skipRecorder = func(reason string, bm *blockMetadata) {
			clock.Progress()
			c.scan.recordSkip(reason, bm)
		}
	}
	c.it.init(parts, seriesIDs, minKey, maxKey, req.Filter, asc, skipRecorder)
	c.it.onRead = clock.Progress
	return c
}

// ReportFilterErrors makes a failure of the tag filter on a row end the cursor with that failure. Without it the failure is
// logged, and the rows of the block are left out, which stays so for a failure that is one of tolerated. It applies to the
// blocks that are read from then on.
func (c *QueryCursor) ReportFilterErrors(tolerated ...error) {
	c.reportFilterErrors, c.toleratedFilterErrors = true, tolerated
}

// LoadOnly restricts the tags the cursor reads to those the tag filter reads, which filterTags names. It applies to the
// blocks that are read from then on.
func (c *QueryCursor) LoadOnly(filterTags []string) {
	names := filterTags
	// An empty set of names loads every tag, and the exact time filter of a part needs the timestamp only.
	if len(names) == 0 && c.req.TimeTagName != "" {
		names = []string{c.req.TimeTagName}
	}
	c.req.TagProjection = []model.TagProjection{{Names: names}}
	c.req.FilterTagNames = nil
	c.tagsToLoad = determineTagsToLoad(c.req)
}

// ReserveLoadScratch makes the cursor also reserve, from the query budget, what loading a block takes only for a while: the
// table of the rows already seen and the loaded tags before the block is loaded, and what the tag filter says matching a row
// takes before it matches the row. A filter that cannot tell is not charged for. It applies to the blocks that are read from
// then on.
func (c *QueryCursor) ReserveLoadScratch() {
	c.reserveScratch = true
}

// admitRows returns what is asked before a row of a block is matched against filter: a canceled query matches no more rows,
// and what matching takes is reserved when the cursor was told to.
func (c *QueryCursor) admitRows(ctx context.Context, filter model.TagFilterMatcher) func([]*modelv1.Tag) (func(), error) {
	sizer, sized := filter.(filterScratchSizer)
	sized = sized && c.reserveScratch
	return func(tags []*modelv1.Tag) (func(), error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !sized {
			return func() {}, nil
		}
		scratch := sizer.ScratchBytes(tags)
		if err := query.Charge(ctx, scratch); err != nil {
			return nil, fmt.Errorf("reserve %d bytes to filter a row: %w", scratch, err)
		}
		return func() { query.Refund(ctx, scratch) }, nil
	}
}

// reports says whether the failure of the tag filter ends the cursor.
func (c *QueryCursor) reports(filterErr error) bool {
	return c.reportFilterErrors && filterErr != nil &&
		!slices.ContainsFunc(c.toleratedFilterErrors, func(tolerated error) bool { return errors.Is(filterErr, tolerated) })
}

// Next returns the next row, and false once there is none left. An error ends the cursor.
func (c *QueryCursor) Next(ctx context.Context) (QueryRow, bool, error) {
	for c.err == nil {
		if row, ok := c.takeRow(); ok {
			return row, true, nil
		}
		if c.exhausted {
			return QueryRow{}, false, nil
		}
		// A read that panics leaves this error, so that Close counts the query as failed.
		c.err = errReadPanicked
		c.err = c.readBlock(ctx)
	}
	return QueryRow{}, false, c.err
}

// takeRow returns the first row of the blocks in hand, unless a block that was not read yet may hold a row before it.
func (c *QueryCursor) takeRow() (QueryRow, bool) {
	if c.heap.Len() == 0 {
		return QueryRow{}, false
	}
	top := c.heap.bcc[0]
	key := top.userKeys[top.idx]
	if c.heap.holds(key) {
		return QueryRow{}, false
	}
	row := QueryRow{Data: top.data[top.idx], SeriesID: top.seriesID, PartID: top.p.ID(), Key: key}
	if c.heap.asc {
		top.idx++
	} else {
		top.idx--
	}
	if top.idx < 0 || top.idx >= len(top.userKeys) {
		heap.Pop(c.heap)
	} else {
		heap.Fix(c.heap, 0)
	}
	return row, true
}

func (c *QueryCursor) readBlock(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !c.it.nextBlock() {
		c.exhausted = true
		c.heap.holdFrom(0, false)
		if err := c.it.Error(); err != nil {
			return fmt.Errorf("cannot iterate iter: %w", err)
		}
		return nil
	}
	bm, p := c.it.current()
	size := bm.uncompressedSize
	if quota := c.pm.AvailableBytes(); quota >= 0 && size > uint64(quota) {
		return fmt.Errorf("sidx block scan quota exceeded: block size %s, quota is %s", humanize.Bytes(size), humanize.Bytes(uint64(quota)))
	}
	effectiveReq, tagsToLoad := requestForPart(c.req, c.tagsToLoad, p)
	// The stored bytes of the rows and the row arrays, which are kept with the block, are reserved before it is loaded.
	kept := size + bm.count*cursorKeptRowBytes
	reserved := kept
	if c.reserveScratch {
		var loadedTags uint64
		if !effectiveReq.omitTags || effectiveReq.TagFilter != nil {
			loadedTags = uint64(len(bm.tagsBlocks))
			if len(tagsToLoad) > 0 {
				loadedTags = min(loadedTags, uint64(len(tagsToLoad)))
			}
		}
		reserved += bm.count * (cursorSeenRowBytes + loadedTags*cursorTagRowBytes)
	}
	if err := query.Charge(ctx, reserved); err != nil {
		return err
	}
	bc := generateBlockCursor()
	defer func() {
		// The heap did not take it: the block has no row for the query, or loading it panicked.
		if bc != nil {
			releaseBlockCursor(bc)
		}
	}()
	bc.init(p, bm, effectiveReq)
	bc.holdCharge(ctx, reserved)
	if c.reserveScratch && bc.lease != nil {
		// Array lengths are only known after decoding the stored rows. Keep their expansion
		// charged through filtering. shrinkCharge or releaseBlockCursor refunds it.
		bc.reserveArray = func(size uint64) error {
			if err := query.Charge(ctx, size); err != nil {
				return fmt.Errorf("reserve %d bytes for index array: %w", size, err)
			}
			bc.charged += size
			return nil
		}
	}
	if effectiveReq.TagFilter != nil {
		bc.admit = c.admitRows(ctx, effectiveReq.TagFilter)
	}
	tmpBlock := generateBlock()
	defer releaseBlock(tmpBlock)
	loaded := loadBlockCursor(c.l, bc, tmpBlock, blockScanResult{p: p, bm: *bm}, tagsToLoad, effectiveReq, c.pm, c.metrics)
	// The iterator reuses the metadata.
	bc.bm = nil
	bc.admit, bc.reserveArray = nil, nil
	if bc.stopErr != nil {
		return bc.stopErr
	}
	bc.shrinkCharge(kept)
	if c.reports(bc.filterErr) {
		return fmt.Errorf("cannot filter the rows of a block: %w", bc.filterErr)
	}
	c.blockBytes += size
	query.ScanClockFrom(ctx).Progress()
	if c.metrics != nil {
		c.metrics.totalBlocksScanned++
	}
	if loaded {
		if !c.heap.asc {
			bc.idx = len(bc.userKeys) - 1
		}
		c.heap.pushCursors([]*blockCursor{bc})
		bc = nil
		if c.metrics != nil {
			c.metrics.totalCursorsCreated++
		}
	}
	c.heap.holdFrom(c.it.pendingKey())
	return nil
}

// Close releases the blocks and the snapshots. It can be called more than once.
func (c *QueryCursor) Close() {
	if c.it == nil {
		return
	}
	c.finish()
	releaseIter(c.it)
	releaseBlockCursorHeap(c.heap)
	c.it, c.heap, c.exhausted = nil, &blockCursorHeap{}, true
	for _, snap := range c.snapshots {
		snap.decRef()
	}
	c.snapshots = nil
	if c.span == nil {
		return
	}
	c.scan.span.Tagf("scanned_blocks", "%d", c.metrics.totalBlocksScanned)
	c.scan.span.Tagf("total_block_bytes", "%d", c.blockBytes)
	c.scan.flushSkipSummaryToSpan()
	c.scan.span.Stop()
	c.span.Tagf("total_cursors_created", "%d", c.metrics.totalCursorsCreated)
	c.span.Tagf("block_elements_loaded", "%d", c.metrics.blockElementsLoaded.Load())
	c.span.Tagf("output_elements_emitted", "%d", c.metrics.outputElementsEmitted.Load())
	c.span.Tagf("elements_deduplicated", "%d", c.metrics.elementsDeduplicated.Load())
	c.span.Tagf("blocks_skipped", "%d", c.metrics.blocksSkipped.Load())
	finalizeStreamingSpan(c.span, &c.err)
}

// finish ends the query in the metrics. A caller may stop before the last row, which finishes the query unless the
// caller's context has ended.
func (c *QueryCursor) finish() {
	if len(c.finishers) == 0 {
		return
	}
	err := c.err
	if err == nil && !c.exhausted {
		err = c.ctxErr()
	}
	for _, end := range c.finishers {
		end(err)
	}
	c.finishers = nil
}
