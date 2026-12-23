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

package stream

import (
	"container/heap"
	"context"
	"fmt"
	"sort"

	"github.com/apache/skywalking-banyandb/api/common"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/index/posting"
	"github.com/apache/skywalking-banyandb/pkg/index/posting/roaring"
	itersort "github.com/apache/skywalking-banyandb/pkg/iter/sort"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
)

const (
	// firstIndexWindow bounds the initial index-sort page so a small LIMIT or
	// progressive consumer emits its first chunk before pulling later index pages.
	firstIndexWindow = 256
	// orderedBlockCheckInterval bounds how often block metadata scans poll ctx.Done().
	orderedBlockCheckInterval = 64
)

// Ordered reports that emptyVecScan satisfies any global sort order.
func (emptyVecScan) Ordered() bool { return true }

type orderedPendingBlock struct {
	p  *part
	bm blockMetadata
}

// orderedTSVecScan yields rows in global timestamp order (ASC or DESC) without a
// full-scan sort breaker. Segments and disjoint part groups are visited strictly
// in timestamp order, and within each overlapping part group blocks are decoded
// lazily only when their [min, max] timestamp boundary can precede the heap top.
type orderedTSVecScan struct {
	sm            *stream
	schema        *vectorized.BatchSchema
	tr            *index.RangeOpts
	ts            *blockScanner
	tmpBlock      *block
	mem           *vectorized.MemoryTracker
	lease         query.BudgetLease
	failErr       error
	segments      []storage.Segment[*tsTable, option]
	series        []*pbv1.Series
	pending       []orderedPendingBlock
	active        orderedTSCursorHeap
	qo            queryOptions
	seq           uint64
	pendingIdx    int
	batchSize     int
	asc           bool
	budgetEngaged bool
	closed        bool
}

func (v *orderedTSVecScan) Schema() *vectorized.BatchSchema { return v.schema }

func (v *orderedTSVecScan) Ordered() bool { return true }

func (v *orderedTSVecScan) NextBatch(ctx context.Context) (*vectorized.RecordBatch, error) {
	if v.closed {
		return nil, nil
	}
	if v.failErr != nil {
		return nil, v.failErr
	}
	var (
		batch      *vectorized.RecordBatch
		batchBytes uint64
		maxBytes   uint64
	)
	for batch == nil || batch.Len < v.batchSize {
		if ctxErr := ctx.Err(); ctxErr != nil {
			v.failErr = ctxErr
			return nil, ctxErr
		}
		if len(v.active.cursors) == 0 && v.pendingIdx >= len(v.pending) {
			// Emit whatever this disjoint part group or segment already produced
			// before opening the next segment or part group, so consumers receive
			// the first chunk without touching later storage input.
			if batch != nil && batch.Len > 0 {
				return batch, nil
			}
			ok, advErr := v.advancePartGroup(ctx)
			if advErr != nil {
				v.failErr = advErr
				return nil, advErr
			}
			if !ok {
				return nil, nil
			}
			continue
		}
		if batch != nil && batch.Len > 0 && maxBytes > 0 && batchBytes >= maxBytes {
			return batch, nil
		}
		if admitErr := v.admitPending(ctx); admitErr != nil {
			v.failErr = admitErr
			return nil, admitErr
		}
		if len(v.active.cursors) == 0 {
			continue
		}
		if batch == nil {
			batch = vectorized.NewRecordBatch(v.schema, v.batchSize)
			maxBytes = query.BatchBytes(ctx, query.ScanChunkRowBytes)
		}
		top := &v.active.cursors[0]
		rowBytes := max(top.held.bc.bm.uncompressedSizeBytes/uint64(max(len(top.held.bc.timestamps), 1)), 64)
		if batch.Len > 0 && maxBytes > 0 && batchBytes+rowBytes > maxBytes {
			return batch, nil
		}
		appendBlockCursorRow(batch, v.schema, top.held.bc, top.held.bc.idx)
		batchBytes += rowBytes
		if v.asc {
			top.held.bc.idx++
		} else {
			top.held.bc.idx--
		}
		if top.held.bc.idx < 0 || top.held.bc.idx >= len(top.held.bc.timestamps) {
			popped := heap.Pop(&v.active).(orderedHeldCursor)
			releaseHeldBlock(popped.held, v.lease, v.mem)
		} else {
			heap.Fix(&v.active, 0)
		}
		if maxBytes > 0 && batchBytes >= maxBytes {
			return batch, nil
		}
	}
	return batch, nil
}

func (v *orderedTSVecScan) advancePartGroup(ctx context.Context) (bool, error) {
	for {
		if v.ts != nil {
			if len(v.ts.parts) == 0 {
				v.ts.close()
				v.ts = nil
				continue
			}
			parts := v.ts.parts[0]
			v.ts.parts = v.ts.parts[1:]
			if err := v.loadPendingHeaders(ctx, parts); err != nil {
				return false, err
			}
			if v.pendingIdx < len(v.pending) {
				return true, nil
			}
			continue
		}
		if len(v.segments) == 0 {
			return false, nil
		}
		var segment storage.Segment[*tsTable, option]
		if v.asc {
			segment = v.segments[len(v.segments)-1]
			v.segments = v.segments[:len(v.segments)-1]
		} else {
			segment = v.segments[0]
			v.segments = v.segments[1:]
		}
		qo, err := searchSeries(ctx, v.qo, segment, v.series)
		if err != nil {
			segment.DecRef()
			return false, err
		}
		ts, err := getBlockScanner(ctx, segment, qo, v.sm.l, v.sm.pm, v.tr)
		if err != nil {
			return false, err
		}
		if ts == nil {
			continue
		}
		v.ts = ts
	}
}

func (v *orderedTSVecScan) loadPendingHeaders(ctx context.Context, parts []*part) error {
	bma := generateBlockMetadataArray()
	defer releaseBlockMetadataArray(bma)
	ti := generateTstIter()
	defer releaseTstIter(ti)
	ti.init(bma, parts, v.ts.qo.sortedSids, v.ts.qo.minTimestamp, v.ts.qo.maxTimestamp, v.ts.qo.SkippingFilter)
	if ti.Error() != nil {
		return fmt.Errorf("cannot init tstIter: %w", ti.Error())
	}
	for i := range v.pending {
		v.pending[i].p = nil
		v.pending[i].bm.reset()
	}
	v.pending = v.pending[:0]
	v.pendingIdx = 0
	var scanned int
	for ti.nextBlock() {
		if scanned%orderedBlockCheckInterval == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		scanned++
		p := ti.piHeap[0]
		v.pending = append(v.pending, orderedPendingBlock{p: p.p})
		v.pending[len(v.pending)-1].bm.copyFrom(p.curBlock)
	}
	if ti.Error() != nil {
		return fmt.Errorf("cannot iterate tstIter: %w", ti.Error())
	}
	sort.SliceStable(v.pending, func(i, j int) bool {
		a, b := &v.pending[i].bm, &v.pending[j].bm
		if v.asc {
			if a.timestamps.min != b.timestamps.min {
				return a.timestamps.min < b.timestamps.min
			}
		} else if a.timestamps.max != b.timestamps.max {
			return a.timestamps.max > b.timestamps.max
		}
		return a.seriesID < b.seriesID
	})
	return nil
}

// admitPending decodes only the pending blocks whose timestamp range can precede
// or tie the current heap top, leaving later blocks unread until needed.
func (v *orderedTSVecScan) admitPending(ctx context.Context) error {
	is := v.sm.indexSchema.Load().(indexSchema)
	for v.pendingIdx < len(v.pending) {
		pb := &v.pending[v.pendingIdx]
		if len(v.active.cursors) > 0 {
			topTS := v.active.cursors[0].curTS()
			if v.asc {
				if pb.bm.timestamps.min > topTS {
					return nil
				}
			} else if pb.bm.timestamps.max < topTS {
				return nil
			}
		}
		v.pendingIdx++
		var bs blockScanResult
		bs.p = pb.p
		bs.qo = v.ts.qo
		bs.qo.elementFilter = v.ts.filterIndex[pb.p]
		bs.bm = pb.bm
		if quotaErr := checkProtectorQuota(ctx, v.sm.pm, bs.bm.uncompressedSizeBytes); quotaErr != nil {
			pb.p = nil
			pb.bm.reset()
			return quotaErr
		}
		held, err := loadHeldBlock(ctx, &bs, is, v.tmpBlock, v.lease, v.mem, &v.budgetEngaged, v.asc)
		pb.p = nil
		pb.bm.reset()
		if err != nil {
			return err
		}
		if held.bc != nil {
			v.seq++
			heap.Push(&v.active, orderedHeldCursor{held: held, seq: v.seq})
		}
	}
	return nil
}

func (v *orderedTSVecScan) Release() {
	if v.closed {
		return
	}
	v.closed = true
	for i := range v.active.cursors {
		releaseHeldBlock(v.active.cursors[i].held, v.lease, v.mem)
	}
	v.active.cursors = nil
	for i := range v.pending {
		v.pending[i].p = nil
		v.pending[i].bm.reset()
	}
	v.pending = nil
	v.pendingIdx = 0
	if v.ts != nil {
		v.ts.close()
		v.ts = nil
	}
	if v.tmpBlock != nil {
		releaseBlock(v.tmpBlock)
		v.tmpBlock = nil
	}
	for i := range v.segments {
		v.segments[i].DecRef()
	}
	v.segments = nil
}

type orderedHeldCursor struct {
	held heldCursor
	seq  uint64
}

func (c orderedHeldCursor) curTS() int64 {
	return c.held.bc.timestamps[c.held.bc.idx]
}

type orderedTSCursorHeap struct {
	cursors []orderedHeldCursor
	asc     bool
}

func (h *orderedTSCursorHeap) Len() int { return len(h.cursors) }

func (h *orderedTSCursorHeap) Less(i, j int) bool {
	a, b := h.cursors[i], h.cursors[j]
	ats, bts := a.curTS(), b.curTS()
	if ats != bts {
		if h.asc {
			return ats < bts
		}
		return ats > bts
	}
	if a.held.bc.bm.seriesID != b.held.bc.bm.seriesID {
		return a.held.bc.bm.seriesID < b.held.bc.bm.seriesID
	}
	return a.seq < b.seq
}

func (h *orderedTSCursorHeap) Swap(i, j int) {
	h.cursors[i], h.cursors[j] = h.cursors[j], h.cursors[i]
}

func (h *orderedTSCursorHeap) Push(x any) {
	h.cursors = append(h.cursors, x.(orderedHeldCursor))
}

func (h *orderedTSCursorHeap) Pop() any {
	n := len(h.cursors) - 1
	item := h.cursors[n]
	h.cursors[n] = orderedHeldCursor{}
	h.cursors = h.cursors[:n]
	return item
}

// orderedIndexVecScan streams index-ordered queries using elementIndex.Sort
// cursors merged across tables. It pulls small windows of sorted hits and
// decodes only the data blocks covering each window, so a limited query or
// progressive consumer emits the first chunk without scanning later blocks.
type orderedIndexVecScan struct {
	sm             *stream
	schema         *vectorized.BatchSchema
	sortingIter    itersort.Iterator[*taggedDocResult]
	tmpBlock       *block
	mem            *vectorized.MemoryTracker
	lease          query.BudgetLease
	failErr        error
	orderTagFamily string
	orderTagName   string
	segments       []storage.Segment[*tsTable, option]
	tables         []orderedIndexTable
	docIters       []*filteredIndexDocIter
	batchSize      int
	window         int
	asc            bool
	budgetEngaged  bool
	closed         bool
}

type orderedIndexTable struct {
	snp   *snapshot
	parts []*part
	qo    queryOptions
}

type taggedDocResult struct {
	doc      *index.DocumentResult
	tableIdx int
}

func (r *taggedDocResult) SortedField() []byte {
	return r.doc.SortedValue
}

type filteredIndexDocIter struct {
	iter     index.FieldIterator[*index.DocumentResult]
	filter   posting.List
	cur      *taggedDocResult
	minTS    int64
	maxTS    int64
	tableIdx int
}

func (f *filteredIndexDocIter) Next() bool {
	for f.iter.Next() {
		doc := f.iter.Val()
		if f.filter != nil && !f.filter.Contains(doc.DocID) {
			continue
		}
		if doc.Timestamp < f.minTS || doc.Timestamp > f.maxTS {
			continue
		}
		f.cur = &taggedDocResult{doc: doc, tableIdx: f.tableIdx}
		return true
	}
	f.cur = nil
	return false
}

func (f *filteredIndexDocIter) Val() *taggedDocResult { return f.cur }

func (f *filteredIndexDocIter) Close() error { return f.iter.Close() }

type orderedIndexHit struct {
	tableIdx int
	seriesID common.SeriesID
	ts       int64
	docID    uint64
}

type orderedIndexTableWindow struct {
	elementFilter posting.List
	sidSet        map[common.SeriesID]struct{}
	sids          []common.SeriesID
	minTS         int64
	maxTS         int64
	hasRows       bool
}

func newOrderedIndexVecScan(
	ctx context.Context,
	s *stream,
	segments []storage.Segment[*tsTable, option],
	series []*pbv1.Series,
	qo queryOptions,
	tr *index.RangeOpts,
	schema *vectorized.BatchSchema,
	mem *vectorized.MemoryTracker,
	lease query.BudgetLease,
	batchSize int,
	asc bool,
	orderTagFamily, orderTagName string,
) (vecScanSource, error) {
	pageSize := firstIndexWindow
	if qo.MaxElementSize > 0 && qo.MaxElementSize < pageSize {
		pageSize = qo.MaxElementSize
	}
	fieldKey := index.FieldKey{
		IndexRuleID: qo.Order.Index.GetMetadata().GetId(),
		Analyzer:    qo.Order.Index.GetAnalyzer(),
	}
	scan := &orderedIndexVecScan{
		sm:             s,
		schema:         schema,
		segments:       segments,
		tmpBlock:       generateBlock(),
		mem:            mem,
		lease:          lease,
		orderTagFamily: orderTagFamily,
		orderTagName:   orderTagName,
		batchSize:      batchSize,
		window:         min(firstIndexWindow, batchSize),
		asc:            asc,
	}
	succeeded := false
	defer func() {
		if !succeeded {
			// Ownership of segments remains with the caller on init error.
			scan.segments = nil
			scan.Release()
		}
	}()

	var iters []itersort.Iterator[*taggedDocResult]
	for _, segment := range segments {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		segQO, err := searchSeries(ctx, qo, segment, series)
		if err != nil {
			return nil, err
		}
		if len(segQO.sortedSids) == 0 {
			continue
		}
		tabs, _ := segment.Tables()
		for _, tab := range tabs {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			filter, filterTS, searchErr := search(ctx, segQO, segQO.sortedSids, tab, tr)
			if searchErr != nil {
				return nil, searchErr
			}
			if filter != nil && filter.IsEmpty() {
				continue
			}
			minTS, maxTS := updateTimeRange(filterTS, segQO.minTimestamp, segQO.maxTimestamp)
			snp := tab.currentSnapshot()
			if snp == nil {
				continue
			}
			parts, size := snp.getParts(nil, minTS, maxTS)
			if size == 0 {
				snp.decRef()
				continue
			}
			tabIdx := len(scan.tables)
			tabQO := segQO
			tabQO.minTimestamp = minTS
			tabQO.maxTimestamp = maxTS
			tabQO.elementFilter = filter
			scan.tables = append(scan.tables, orderedIndexTable{
				snp:   snp,
				parts: parts,
				qo:    tabQO,
			})
			sortIter, sortErr := tab.Index().Sort(ctx, segQO.sortedSids, fieldKey, qo.Order.Sort, qo.TimeRange, pageSize)
			if sortErr != nil {
				return nil, sortErr
			}
			wrapped := &filteredIndexDocIter{
				iter:     sortIter,
				filter:   filter,
				minTS:    minTS,
				maxTS:    maxTS,
				tableIdx: tabIdx,
			}
			scan.docIters = append(scan.docIters, wrapped)
			iters = append(iters, wrapped)
		}
	}
	if len(iters) == 0 {
		// Release pinned resources; caller still releases segments if we return emptyVecScan.
		for i := range segments {
			segments[i].DecRef()
		}
		scan.segments = nil
		scan.Release()
		succeeded = true
		return emptyVecScan{schema: schema}, nil
	}
	scan.sortingIter = itersort.NewItemIter(iters, !asc)
	succeeded = true
	return scan, nil
}

func (v *orderedIndexVecScan) Schema() *vectorized.BatchSchema { return v.schema }

func (v *orderedIndexVecScan) Ordered() bool { return true }

func (v *orderedIndexVecScan) NextBatch(ctx context.Context) (*vectorized.RecordBatch, error) {
	if v.closed {
		return nil, nil
	}
	if v.failErr != nil {
		return nil, v.failErr
	}
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			v.failErr = ctxErr
			return nil, ctxErr
		}
		hits, tableWindows := v.pullWindow()
		if len(hits) == 0 {
			if err := v.closeIterError(); err != nil {
				v.failErr = err
				return nil, err
			}
			return nil, nil
		}
		batch, err := v.materializeWindow(ctx, hits, tableWindows)
		if err != nil {
			v.failErr = err
			return nil, err
		}
		if v.window < v.batchSize {
			v.window = min(v.window*2, v.batchSize)
		}
		if batch != nil && batch.Len > 0 {
			return batch, nil
		}
	}
}

func (v *orderedIndexVecScan) pullWindow() ([]orderedIndexHit, map[int]*orderedIndexTableWindow) {
	hits := make([]orderedIndexHit, 0, v.window)
	tableWindows := make(map[int]*orderedIndexTableWindow)
	for len(hits) < v.window && v.sortingIter.Next() {
		item := v.sortingIter.Val()
		doc := item.doc
		hits = append(hits, orderedIndexHit{
			tableIdx: item.tableIdx,
			seriesID: doc.SeriesID,
			ts:       doc.Timestamp,
			docID:    doc.DocID,
		})
		tw := tableWindows[item.tableIdx]
		if tw == nil {
			tw = &orderedIndexTableWindow{
				elementFilter: roaring.NewPostingList(),
				sidSet:        make(map[common.SeriesID]struct{}),
			}
			tableWindows[item.tableIdx] = tw
		}
		tw.elementFilter.Insert(doc.DocID)
		if _, exists := tw.sidSet[doc.SeriesID]; !exists {
			tw.sidSet[doc.SeriesID] = struct{}{}
			tw.sids = append(tw.sids, doc.SeriesID)
		}
		if !tw.hasRows {
			tw.minTS = doc.Timestamp
			tw.maxTS = doc.Timestamp
			tw.hasRows = true
		} else {
			tw.minTS = min(tw.minTS, doc.Timestamp)
			tw.maxTS = max(tw.maxTS, doc.Timestamp)
		}
	}
	return hits, tableWindows
}

func (v *orderedIndexVecScan) materializeWindow(
	ctx context.Context,
	hits []orderedIndexHit,
	tableWindows map[int]*orderedIndexTableWindow,
) (*vectorized.RecordBatch, error) {
	// Stage every matching block row into a temporary batch and index them by
	// (table, series, ts, elementID) so each block is decoded once and released
	// immediately, then emit rows in exact sortingIter order.
	staged := vectorized.NewRecordBatch(v.schema, len(hits))
	rowIndex := make(map[orderedIndexHit][]int, len(hits))
	is := v.sm.indexSchema.Load().(indexSchema)

	for tabIdx, tw := range tableWindows {
		tab := &v.tables[tabIdx]
		sort.Slice(tw.sids, func(i, j int) bool { return tw.sids[i] < tw.sids[j] })
		minTS := max(tab.qo.minTimestamp, tw.minTS)
		maxTS := min(tab.qo.maxTimestamp, tw.maxTS)
		if minTS > maxTS {
			continue
		}
		qo := tab.qo
		qo.sortedSids = tw.sids
		qo.minTimestamp = minTS
		qo.maxTimestamp = maxTS
		qo.elementFilter = tw.elementFilter

		bma := generateBlockMetadataArray()
		ti := generateTstIter()
		// releaseTstIter zeroes ti.parts in place, so pass a fresh slice header/backing
		// array to preserve tab.parts across subsequent index windows.
		partsCopy := append([]*part(nil), tab.parts...)
		ti.init(bma, partsCopy, qo.sortedSids, qo.minTimestamp, qo.maxTimestamp, qo.SkippingFilter)
		if ti.Error() != nil {
			err := fmt.Errorf("cannot init tstIter: %w", ti.Error())
			releaseTstIter(ti)
			releaseBlockMetadataArray(bma)
			return nil, err
		}
		var iterErr error
		for ti.nextBlock() {
			if err := ctx.Err(); err != nil {
				iterErr = err
				break
			}
			p := ti.piHeap[0]
			var bs blockScanResult
			bs.p = p.p
			bs.qo.copyFrom(&qo)
			bs.bm.copyFrom(p.curBlock)
			if quotaErr := checkProtectorQuota(ctx, v.sm.pm, bs.bm.uncompressedSizeBytes); quotaErr != nil {
				iterErr = quotaErr
				break
			}
			held, loadErr := loadHeldBlock(ctx, &bs, is, v.tmpBlock, v.lease, v.mem, &v.budgetEngaged, true)
			if loadErr != nil {
				iterErr = loadErr
				break
			}
			if held.bc == nil {
				continue
			}
			bc := held.bc
			for row := range bc.timestamps {
				key := orderedIndexHit{
					tableIdx: tabIdx,
					seriesID: bc.bm.seriesID,
					ts:       bc.timestamps[row],
					docID:    bc.elementIDs[row],
				}
				stagedRow := staged.Len
				appendBlockCursorRow(staged, v.schema, bc, row)
				rowIndex[key] = append(rowIndex[key], stagedRow)
			}
			releaseHeldBlock(held, v.lease, v.mem)
		}
		if iterErr == nil && ti.Error() != nil {
			iterErr = fmt.Errorf("cannot iterate tstIter: %w", ti.Error())
		}
		releaseTstIter(ti)
		releaseBlockMetadataArray(bma)
		if iterErr != nil {
			return nil, iterErr
		}
	}

	out := vectorized.NewRecordBatch(v.schema, len(hits))
	for _, hit := range hits {
		rows := rowIndex[hit]
		if len(rows) == 0 {
			continue
		}
		delete(rowIndex, hit)
		for _, stagedRow := range rows {
			for colIdx := range staged.Columns {
				if err := vectorized.AppendColumnRange(out.Columns[colIdx], staged.Columns[colIdx], stagedRow, 1); err != nil {
					return nil, err
				}
			}
			out.Len++
		}
	}
	if err := fillOrderKeyColumn(out, v.schema, v.orderTagFamily, v.orderTagName); err != nil {
		return nil, err
	}
	return out, nil
}

func (v *orderedIndexVecScan) closeIterError() error {
	if v.sortingIter == nil {
		return nil
	}
	err := v.sortingIter.Close()
	v.sortingIter = nil
	v.docIters = nil
	return err
}

func (v *orderedIndexVecScan) Release() {
	if v.closed {
		return
	}
	v.closed = true
	if v.sortingIter != nil {
		_ = v.sortingIter.Close()
		v.sortingIter = nil
	} else {
		for _, it := range v.docIters {
			_ = it.Close()
		}
	}
	v.docIters = nil
	for i := range v.tables {
		if v.tables[i].snp != nil {
			v.tables[i].snp.decRef()
			v.tables[i].snp = nil
		}
	}
	v.tables = nil
	if v.tmpBlock != nil {
		releaseBlock(v.tmpBlock)
		v.tmpBlock = nil
	}
	for i := range v.segments {
		v.segments[i].DecRef()
	}
	v.segments = nil
}

func checkProtectorQuota(ctx context.Context, pm protector.Memory, bytes uint64) error {
	if pm == nil || bytes == 0 {
		return nil
	}
	quota := pm.AvailableBytes()
	if quota >= 0 && bytes > uint64(quota) {
		return fmt.Errorf("block scan quota exceeded: used %d bytes, quota is %d bytes", bytes, quota)
	}
	if err := pm.AcquireResource(ctx, bytes); err != nil {
		return fmt.Errorf("cannot acquire resource: %w", err)
	}
	return nil
}

func releaseHeldBlock(held heldCursor, lease query.BudgetLease, mem *vectorized.MemoryTracker) {
	if held.bc != nil {
		releaseBlockCursor(held.bc)
	}
	if held.memBytes > 0 && mem != nil {
		mem.Release(held.memBytes)
	}
	if held.leaseBytes > 0 && lease != nil {
		lease.Refund(held.leaseBytes)
	}
}

func loadHeldBlock(
	ctx context.Context,
	bs *blockScanResult,
	is indexSchema,
	tmpBlock *block,
	lease query.BudgetLease,
	mem *vectorized.MemoryTracker,
	budgetEngaged *bool,
	asc bool,
) (heldCursor, error) {
	held := heldCursor{leaseBytes: bs.bm.uncompressedSizeBytes}
	if lease != nil && held.leaseBytes > 0 {
		if err := ctx.Err(); err != nil {
			return heldCursor{}, err
		}
		if err := lease.Charge(held.leaseBytes); err != nil {
			return heldCursor{}, err
		}
	} else {
		held.leaseBytes = 0
	}
	if mem != nil {
		blockBytes := int64(bs.bm.uncompressedSizeBytes)
		if *budgetEngaged {
			if reserveErr := mem.Reserve(blockBytes); reserveErr != nil {
				releaseHeldBlock(held, lease, mem)
				return heldCursor{}, fmt.Errorf("%w: %w", ErrQueryMemoryBudgetExceeded, reserveErr)
			}
			held.memBytes = blockBytes
		} else {
			if mem.Reserve(blockBytes) == nil {
				held.memBytes = blockBytes
			}
			*budgetEngaged = true
		}
	}
	bc := generateBlockCursor()
	bc.init(bs.p, &bs.bm, bs.qo)
	if !loadBlockCursor(bc, tmpBlock, bs.qo, is) {
		releaseHeldBlock(held, lease, mem)
		return heldCursor{}, nil
	}
	if !asc {
		bc.idx = len(bc.timestamps) - 1
	} else {
		bc.idx = 0
	}
	held.bc = bc
	return held, nil
}

func appendBlockCursorRow(batch *vectorized.RecordBatch, schema *vectorized.BatchSchema, bc *blockCursor, row int) {
	tsCol := batch.Columns[schema.TimestampIndex()].(*vectorized.TypedColumn[int64])
	elemCol := batch.Columns[schema.ElementIDIndex()].(*vectorized.TypedColumn[int64])
	seriesCol := batch.Columns[schema.SeriesIDIndex()].(*vectorized.TypedColumn[int64])

	tsCol.Append(bc.timestamps[row])
	elemCol.Append(vstream.ElementIDToColumn(bc.elementIDs[row]))
	seriesCol.Append(vstream.SeriesIDToColumn(uint64(bc.bm.seriesID)))

	for _, cf := range bc.tagFamilies {
		for _, c := range cf.tags {
			colIdx, ok := schema.TagIndex(cf.name, c.name)
			if !ok {
				continue
			}
			tagCol := batch.Columns[colIdx].(*vectorized.TypedColumn[*modelv1.TagValue])
			schemaType, hasSchemaType := bc.schemaTagTypes[c.name]
			if len(c.values) > row && hasSchemaType && c.valueType == schemaType {
				tagCol.Append(mustDecodeTagValue(c.valueType, c.values[row]))
			} else {
				tagCol.Append(pbv1.NullTagValue)
			}
		}
	}

	targetLen := batch.Len + 1
	for _, def := range schema.Columns {
		if def.Role != vectorized.RoleTag {
			continue
		}
		colIdx, _ := schema.TagIndex(def.TagFamily, def.Name)
		col := batch.Columns[colIdx].(*vectorized.TypedColumn[*modelv1.TagValue])
		if col.Len() < targetLen {
			col.Append(pbv1.NullTagValue)
		}
	}
	if okIdx := schema.OrderKeyIndex(); okIdx >= 0 {
		orderCol := batch.Columns[okIdx].(*vectorized.TypedColumn[[]byte])
		if orderCol.Len() < targetLen {
			orderCol.Append(nil)
		}
	}
	batch.Len = targetLen
}

func fillOrderKeyColumn(batch *vectorized.RecordBatch, schema *vectorized.BatchSchema, orderTagFamily, orderTagName string) error {
	okIdx := schema.OrderKeyIndex()
	if okIdx < 0 || batch.Len == 0 {
		return nil
	}
	orderCol := batch.Columns[okIdx].(*vectorized.TypedColumn[[]byte])
	orderColIdx, hasOrderCol := schema.TagIndex(orderTagFamily, orderTagName)
	if !hasOrderCol {
		return nil
	}
	orderTagCol := batch.Columns[orderColIdx].(*vectorized.TypedColumn[*modelv1.TagValue])
	orderData := orderCol.Data()
	for row := range batch.Len {
		b, mErr := pbv1.MarshalTagValue(orderTagCol.Data()[row])
		if mErr != nil {
			return fmt.Errorf("stream vec scan: marshal order key for tag %s.%s: %w",
				orderTagFamily, orderTagName, mErr)
		}
		orderData[row] = b
	}
	return nil
}
