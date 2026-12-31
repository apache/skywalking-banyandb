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
	"sort"

	"github.com/dustin/go-humanize"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

var errReadPanicked = errors.New("reading a block of the query panicked")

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
	req        QueryRequest
	blockBytes uint64
	exhausted  bool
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
	if err := query.Charge(ctx, size); err != nil {
		return err
	}
	effectiveReq, tagsToLoad := requestForPart(c.req, c.tagsToLoad, p)
	bc := generateBlockCursor()
	defer func() {
		// The heap did not take it: the block has no row for the query, or loading it panicked.
		if bc != nil {
			releaseBlockCursor(bc)
		}
	}()
	bc.init(p, bm, effectiveReq)
	bc.holdCharge(ctx, size)
	tmpBlock := generateBlock()
	defer releaseBlock(tmpBlock)
	loaded := loadBlockCursor(c.l, bc, tmpBlock, blockScanResult{p: p, bm: *bm}, tagsToLoad, effectiveReq, c.pm, c.metrics)
	// The iterator reuses the metadata.
	bc.bm = nil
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
