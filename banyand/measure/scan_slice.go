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

package measure

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"unsafe"

	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

// Time-sliced merge.
//
// A time-ordered scan merges every series whose blocks overlap in time. A block cannot be
// decoded in part, so a merge over blocks that are much wider than the query window (the
// blocks of a merged part span hours) opens every series at once and keeps the in-range rows
// of all of them live. When that leaves too little of the query's budget, the merge unit is cut into
// consecutive time slices. Each slice merges the rows of its own time range from fresh
// cursors, releases them, then the next slice starts. A block that spans several slices is
// decoded once per slice, which is the price of not keeping its rows.
//
// The slice width is derived from block metadata and the budget, not configured: it is the
// widest slice for which the cursors it opens fit the slice budget. When even maxMergeSlices
// slices miss that budget but fit the whole allowance, a unit that does not fit whole is cut into
// maxMergeSlices slices. A unit that fits is sliced only when that pays (slicingPays), and one that
// fits with room to spare, which is every narrow query, is not sliced.

const (
	// maxMergeSlices bounds the repeated decoding of one block.
	maxMergeSlices = 64
	// sliceBudgetShare is the part of the query's allowance a slice is sized for, the rest
	// being left to the output pages, the prefetch and the operators above the scan.
	sliceBudgetShare = 2
	// sliceSpareShare is the part of the allowance a whole merge leaves free, as the rest of the query shares it.
	sliceSpareShare = 8
	// sliceCloneShare is the most of the allowance the cursors of one slice may take when the merge also fits whole.
	sliceCloneShare = 4
)

// fitsWithSpare tells whether a merge of that cost is small enough to never be sliced.
func fitsWithSpare(cost uint64, need int64) bool {
	return cost <= uint64(need-need/sliceSpareShare)
}

// scanSliceBudget derives, from the query's allowances, what a merge unit is measured against (need)
// and what its slices are sized for once it is cut (target). Both are 0 when
// there is no allowance to derive them from. Slicing costs repeated decodes, so a merge that
// fits with room to spare is not sliced.
func scanSliceBudget(ctx context.Context, tracker *vectorized.MemoryTracker, workspace int64) (need, target int64) {
	limit := tracker.Limit()
	if lease, ok := query.BudgetLeaseFromContext(ctx); ok && lease.Limit() > 0 && int64(lease.Limit()) < limit {
		limit = int64(lease.Limit())
	}
	if limit <= workspace {
		return 0, 0
	}
	return limit - workspace, (limit - workspace) / sliceBudgetShare
}

// mergeCosts estimates what time slices of a merge need.
type mergeCosts struct {
	byStart, byEnd []*blockCursor
	perRow         uint64
	// transient is the decode expansion of the largest block, which a cursor's reservation holds (sharedBlockBytes) until
	// its decode is trued up while the cursors decoded before it keep what they hold.
	transient uint64
}

func newMergeCosts(cursors []*blockCursor, perRow uint64) *mergeCosts {
	m := &mergeCosts{byStart: slices.Clone(cursors), byEnd: slices.Clone(cursors), perRow: perRow}
	slices.SortFunc(m.byStart, func(a, b *blockCursor) int { return cmp.Compare(a.bm.timestamps.min, b.bm.timestamps.min) })
	slices.SortFunc(m.byEnd, func(a, b *blockCursor) int { return cmp.Compare(a.bm.timestamps.max, b.bm.timestamps.max) })
	var largest uint64
	for _, bc := range cursors {
		largest = max(largest, bc.bm.uncompressedSizeBytes)
	}
	m.transient = math.MaxUint64
	if largest <= math.MaxUint64/decodeTransientFactor {
		m.transient = largest * decodeTransientFactor
	}
	return m
}

// retained is what a decoded cursor keeps when a slice of width ns reads it.
func (m *mergeCosts) retained(bc *blockCursor, width int64) uint64 {
	span := bc.bm.timestamps.max - bc.bm.timestamps.min + 1
	rows := bc.bm.count
	if width < span {
		rows = spreadRows(rows, uint64(width), uint64(span))
	}
	return uint64(max(0, sharedRetainedBytes(m.perRow, rows, bc.bm.count, bc.bm.uncompressedSizeBytes)))
}

// slice is the most a slice of width ns needs while it merges, wherever it lies: what the cursors it overlaps keep, plus
// the transient. Its cursors change only where its end reaches the start of a block, so those places are tried.
func (m *mergeCosts) slice(width int64) uint64 {
	var live, most uint64
	left := 0
	for _, bc := range m.byStart {
		for m.byEnd[left].bm.timestamps.max <= bc.bm.timestamps.min-width {
			live -= m.retained(m.byEnd[left], width)
			left++
		}
		cost := m.retained(bc, width)
		if live > math.MaxUint64-cost {
			return math.MaxUint64
		}
		live += cost
		most = max(most, live)
	}
	if most > math.MaxUint64-m.transient {
		return math.MaxUint64
	}
	return most + m.transient
}

// sliceWidth returns the width in nanoseconds of the slices a unit over [lo, hi] that costs whole is cut into,
// or 0 when it should not be sliced: it fits with room to spare, or slicing cannot make it fit. The width
// is the widest whose cost fits the slice budget; when even maxMergeSlices slices miss that
// but fit need, the whole allowance, it is the width of maxMergeSlices slices.
func sliceWidth(costs *mergeCosts, whole uint64, need, budget, lo, hi int64) int64 {
	span := hi - lo + 1
	if budget <= 0 || span <= 1 || len(costs.byStart) < 2 || fitsWithSpare(whole, need) {
		return 0
	}
	minWidth := (span + maxMergeSlices - 1) / maxMergeSlices
	if cost := costs.slice(minWidth); cost > uint64(budget) {
		if cost <= uint64(need) {
			return minWidth
		}
		return 0
	}
	good, bad := minWidth, span
	for bad-good > 1 {
		mid := good + (bad-good)/2
		if costs.slice(mid) <= uint64(budget) {
			good = mid
		} else {
			bad = mid
		}
	}
	return good
}

// cloneForSlice returns a fresh cursor over the same block that reads only [lo, hi].
func cloneForSlice(bc *blockCursor, lo, hi int64) *blockCursor {
	c := generateBlockCursor()
	c.p = bc.p
	c.bm.copyFrom(&bc.bm)
	c.minTimestamp, c.maxTimestamp = lo, hi
	c.tagProjection = bc.tagProjection
	c.fieldProjection = bc.fieldProjection
	c.schemaTagTypes = bc.schemaTagTypes
	c.schemaFieldTypes = bc.schemaFieldTypes
	c.shardID = bc.shardID
	return c
}

// The heap a slice clone takes, derived from what cloneForSlice allocates: the cursor itself, and
// the block metadata blockMetadata.copyFrom copies into fresh maps and slices (the tag types by
// family, a dataBlock per tag family, the field column metadata). The strings and projections it
// shares with the original are not counted. Maps are Go's swiss tables: a header, then groups of
// mapGroupSlots slots behind a control word, filled to at most 7/8 once a map outgrows one group.
const (
	mapHeaderBytes = 48
	mapTableBytes  = 64
	mapGroupSlots  = 8
	// slicePlanPointerBytes is the clone's entry in the slice's cursor list.
	slicePlanPointerBytes = 8
)

var (
	cursorStructBytes   = int64(unsafe.Sizeof(blockCursor{}))
	dataBlockBytes      = int64(unsafe.Sizeof(dataBlock{}))
	columnMetadataBytes = int64(unsafe.Sizeof(columnMetadata{}))
	familyTypesSlot     = int64(unsafe.Sizeof(struct {
		v map[string]pbv1.ValueType
		k string
	}{}))
	tagTypeSlot = int64(unsafe.Sizeof(struct {
		k string
		v pbv1.ValueType
	}{}))
	familyBlockSlot = int64(unsafe.Sizeof(struct {
		v *dataBlock
		k string
	}{}))
)

// allocBytes rounds an allocation of n bytes up to a size the Go allocator hands out: a multiple
// of 32 up to 512 bytes, the next power of two above, which is never below the real size class.
func allocBytes(n int64) int64 {
	if n <= 0 {
		return 0
	}
	if n <= 512 {
		return (n + 31) &^ 31
	}
	size := int64(1024)
	for size < n {
		size <<= 1
	}
	return size
}

// mapBytes is the heap of a map of n entries whose key and value take slot bytes.
func mapBytes(n int, slot int64) int64 {
	groups := int64(1)
	if n > mapGroupSlots {
		slots := int64(1)
		for slots*7 < int64(n)*8 {
			slots <<= 1
		}
		groups = slots / mapGroupSlots
	}
	total := mapHeaderBytes + allocBytes(groups*(8+mapGroupSlots*slot))
	if n > mapGroupSlots {
		total += mapTableBytes
	}
	return total
}

// sliceCloneBytes is the heap one slice clone of bc takes until it is released.
func sliceCloneBytes(bc *blockCursor) int64 {
	n := allocBytes(cursorStructBytes) + slicePlanPointerBytes
	if bc.bm.tagType != nil {
		n += mapBytes(len(bc.bm.tagType), familyTypesSlot)
		for _, tags := range bc.bm.tagType {
			n += mapBytes(len(tags), tagTypeSlot)
		}
	}
	if families := len(bc.bm.tagFamilies); families > 0 {
		n += mapBytes(families, familyBlockSlot) + int64(families)*allocBytes(dataBlockBytes)
	}
	return n + allocBytes(int64(len(bc.bm.field.columnMetadata))*columnMetadataBytes)
}

// slicedMerge is a merge unit that was cut into time slices. It keeps the unit's cursors, undecoded, until the last slice
// has cloned them.
type slicedMerge struct {
	budget  *scanBudget
	windows []seriesWindow
	// left is how many slices were not opened yet.
	left int
}

// mergeSlice is one time slice of a merge.
type mergeSlice struct {
	of     *slicedMerge
	lo, hi int64
	// charge is the sliceCloneBytes of its cursors.
	charge int64
	clones int
}

func (sl *mergeSlice) overlaps(bc *blockCursor) bool {
	return bc.bm.timestamps.max >= sl.lo && bc.bm.timestamps.min <= sl.hi
}

// openSlice makes the cursors of a unit that is a time slice, when the scan reaches it. Each clone is charged its
// sliceCloneBytes to the query's tracker until it is released, so only the slices in use take memory. When the clones
// do not fit, the query fails with the tracker's exhaustion error, recorded as a rejection.
func (u *scanUnit) openSlice() error {
	sl := u.slice
	budget := sl.of.budget
	if err := budget.shared.Reserve(sl.charge); err != nil {
		return budget.rejected(fmt.Errorf("the %d cursors of a time slice need %d bytes: %w", sl.clones, sl.charge, err), rejectOther)
	}
	for i := range sl.of.windows {
		w := &sl.of.windows[i]
		var cursors []*blockCursor
		for _, bc := range w.cursors {
			if !sl.overlaps(bc) {
				continue
			}
			c := cloneForSlice(bc, sl.lo, sl.hi)
			c.sliceTracker, c.sliceCharge = budget.shared, sliceCloneBytes(bc)
			cursors = append(cursors, c)
		}
		if len(cursors) > 0 {
			u.windows = append(u.windows, seriesWindow{cursors: cursors, sid: w.sid, minTS: max(w.minTS, sl.lo), maxTS: min(w.maxTS, sl.hi)})
		}
	}
	u.slice = nil
	sl.of.left--
	if sl.of.left == 0 {
		sl.of.release()
	}
	return nil
}

// release releases the cursors of the merge that was cut. It is idempotent.
func (m *slicedMerge) release() {
	for i := range m.windows {
		releaseCursors(m.windows[i].cursors)
	}
	m.windows = nil
}

// planSlices cuts [lo, hi] into the slices of width ns that have cursors, in time order.
func planSlices(cursors []*blockCursor, lo, hi, width int64) []*mergeSlice {
	var planned []*mergeSlice
	for from := lo; ; from += width {
		sl := &mergeSlice{lo: from, hi: hi}
		if hi-from >= width {
			sl.hi = from + width - 1
		}
		for _, bc := range cursors {
			if sl.overlaps(bc) {
				sl.charge += sliceCloneBytes(bc)
				sl.clones++
			}
		}
		if sl.clones > 0 {
			planned = append(planned, sl)
		}
		if sl.hi == hi {
			return planned
		}
	}
}

// slicingPays tells whether a merge of that cost runs in slices, each costing sliced. One that does not fit has to. One that
// fits does only when the slices should need clearly less, as they decode blocks again.
func (b *scanBudget) slicingPays(whole, sliced uint64, planned []*mergeSlice) bool {
	if whole > uint64(b.sliceNeed) {
		return true
	}
	if !b.shared.Refunds() || sliced > uint64(b.sliceBudget) {
		return false
	}
	for _, sl := range planned {
		if sl.charge > b.sliceNeed/sliceCloneShare {
			return false
		}
	}
	return true
}

// sliceMergeUnit cuts a merge unit into time slices when it leaves too little of the allowance free (sliceWidth) and
// slicing pays (slicingPays).
// It returns the units that replace it, in visiting order, or nil to keep the unit as is.
// The slices take over the cursors of the replaced unit.
func sliceMergeUnit(unit *scanUnit, budget *scanBudget, desc bool, stats *scanStats) []scanUnit {
	if budget == nil || budget.shared == nil || len(unit.windows) < 2 && !unit.segment {
		return nil
	}
	var cursors []*blockCursor
	for i := range unit.windows {
		cursors = append(cursors, unit.windows[i].cursors...)
	}
	if len(cursors) < 2 {
		return nil
	}
	lo, hi := cursors[0].minTimestamp, cursors[0].maxTimestamp
	first, last := int64(math.MaxInt64), int64(math.MinInt64)
	for _, bc := range cursors {
		first, last = min(first, bc.bm.timestamps.min), max(last, bc.bm.timestamps.max)
	}
	lo, hi = max(lo, first), min(hi, last)
	costs := newMergeCosts(cursors, budget.perRowBytes())
	whole := costs.slice(hi - lo + 1)
	width := sliceWidth(costs, whole, budget.sliceNeed, budget.sliceBudget, lo, hi)
	if width == 0 {
		return nil
	}
	planned := planSlices(cursors, lo, hi, width)
	if !budget.slicingPays(whole, costs.slice(width), planned) {
		return nil
	}
	if desc {
		slices.Reverse(planned)
	}
	of := &slicedMerge{budget: budget, windows: unit.windows, left: len(planned)}
	units := make([]scanUnit, len(planned))
	for i, sl := range planned {
		sl.of = of
		units[i].slice = sl
	}
	unit.windows = nil
	stats.slicedUnits++
	stats.slices += int64(len(units))
	return units
}
