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
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

func TestTimeSlicedMergeMatchesUnslicedMerge(t *testing.T) {
	var older, newer fxPart
	for sid := common.SeriesID(1); sid <= 40; sid++ {
		older = append(older, fxRange{sid: sid, from: 1, to: 240, version: 1})
		newer = append(newer, fxRange{sid: sid, from: 200, to: 300, version: 2})
	}
	fx := newFixture(t, older, newer)
	for _, asc := range []bool{true, false} {
		for _, tc := range []struct {
			window [2]int64
			sliced bool
		}{
			{window: [2]int64{0, 400}, sliced: true},
			// Only the older blocks are in range, and their in-range rows fit: the merge is left whole.
			{window: [2]int64{50, 120}, sliced: false},
			{window: [2]int64{210, 260}, sliced: true},
		} {
			window := tc.window
			order := "desc"
			if asc {
				order = "asc"
			}
			t.Run(fmt.Sprintf("%s/%d-%d", order, window[0], window[1]), func(t *testing.T) {
				q := prefetchQuery(window[0], window[1], true, asc)

				reference, _, _, closeReference := reuseTestResult(t.Context(), t, fx, q, 64<<20)
				reference.budget.sliceNeed, reference.budget.sliceBudget = 0, 0
				want := drainRows(t, reference)
				require.NotNil(t, reference.scan)
				require.Zero(t, reference.scan.stats.slices)
				closeReference()

				// The test lease is charged every decode and never refunded, and each slice decodes the
				// blocks it overlaps again, so the sliced run needs more of it than the reference.
				sliced, tracker, _, closeSliced := reuseTestResult(t.Context(), t, fx, q, 128<<20)
				// A budget that holds a few slices' worth of cursors, so the unit is cut.
				sliced.budget.sliceNeed, sliced.budget.sliceBudget = 2<<20, 2<<20
				got := drainRows(t, sliced)
				require.NotNil(t, sliced.scan)
				require.Equal(t, tc.sliced, sliced.scan.stats.slices > 0, "slices: %d", sliced.scan.stats.slices)
				require.Equal(t, want, got)
				closeSliced()
				require.Zero(t, tracker.Used(), "slice cursors released their reservations")
			})
		}
	}
}

func sliceCost(cursors []*blockCursor, perRow uint64, width int64) uint64 {
	return newMergeCosts(cursors, perRow).slice(width)
}

func widthOf(cursors []*blockCursor, perRow uint64, need, budget, lo, hi int64) int64 {
	costs := newMergeCosts(cursors, perRow)
	return sliceWidth(costs, costs.slice(hi-lo+1), need, budget, lo, hi)
}

// sliceTestCursor is a cursor planned from metadata only: one row per nanosecond of [lo, hi] in a
// 1 MiB block.
func sliceTestCursor(lo, hi int64) *blockCursor {
	bc := &blockCursor{bm: blockMetadata{count: uint64(hi - lo + 1), uncompressedSizeBytes: 1 << 20}}
	bc.bm.timestamps.min, bc.bm.timestamps.max = lo, hi
	return bc
}

// The cost of a slice is that of the blocks it overlaps where they are most, not of every block of the merge.
func TestSliceCostCountsOverlappingBlocks(t *testing.T) {
	const perRow = 100
	rng := rand.New(rand.NewPCG(1, 2)) // #nosec G404 -- repeatable test layouts
	for range 200 {
		var cursors []*blockCursor
		for range 1 + rng.IntN(12) {
			lo := rng.Int64N(60)
			cursors = append(cursors, sliceTestCursor(lo, lo+rng.Int64N(20)))
		}
		m := newMergeCosts(cursors, perRow)
		for _, width := range []int64{1, 7, 30, 100} {
			var want uint64
			for from := -width; from < 100; from++ {
				var live uint64
				for _, bc := range cursors {
					if bc.bm.timestamps.max >= from && bc.bm.timestamps.min < from+width {
						live += m.retained(bc, width)
					}
				}
				want = max(want, live)
			}
			require.Equal(t, want+m.transient, m.slice(width))
		}
	}
}

// A long scan reads many short blocks per series one after the other, so its slices are cheap although the blocks are many.
func TestMergeOfManyShortBlocksIsSliced(t *testing.T) {
	const series, rows, blocks = 200, 100, 16
	var parts []fxPart
	for k := range int64(blocks) {
		var part fxPart
		for sid := common.SeriesID(1); sid <= series; sid++ {
			part = append(part, fxRange{sid: sid, from: k*rows + 1, to: (k + 1) * rows, version: 1})
		}
		parts = append(parts, part)
	}
	result, closeResult := liveResult(t, newFixture(t, parts...), prefetchQuery(1, blocks*rows, true, true), 48<<20/5)
	defer closeResult()
	whole := sliceCost(result.data, result.budget.perRowBytes(), blocks*rows)
	require.Greater(t, whole, uint64(result.budget.sliceNeed), "the merge does not fit whole")
	require.NoError(t, consumeRows(t, result, series, series*rows*blocks, func(int) {}))
	require.EqualValues(t, 1, result.scan.stats.slicedUnits)
}

// A unit whose maxMergeSlices slices miss the slice target but fit the whole allowance is cut
// into maxMergeSlices slices rather than merged whole, which would exceed the allowance.
func TestSliceWidthFallsBackToMaxSlices(t *testing.T) {
	const perRow, lo, hi = 100, 0, 6399
	cursors := []*blockCursor{sliceTestCursor(lo, hi), sliceTestCursor(lo, hi)}
	minWidth := int64((hi - lo + 1) / maxMergeSlices)
	fits := int64(sliceCost(cursors, perRow, minWidth))
	require.Greater(t, sliceCost(cursors, perRow, hi-lo+1), uint64(fits), "the whole unit exceeds the allowance")
	require.Equal(t, minWidth, widthOf(cursors, perRow, fits, fits-1, lo, hi),
		"maxMergeSlices slices fit the allowance, not the slice target")
	require.Zero(t, widthOf(cursors, perRow, fits-1, fits-1, lo, hi), "maxMergeSlices slices fit neither")
}

// A merge reserves each cursor's pre-decode envelope, which holds the decode's transient
// expansion until the decode trues it up, while the cursors before it keep what they hold. A
// unit is left whole only when that fits; otherwise every slice it is cut into must fit.
func TestSlicedOrWholeMergeFitsItsDecodeReservations(t *testing.T) {
	verifyNoScanLeaks(t)
	const encoded = 23 << 10
	newUnit := func() scanUnit {
		var unit scanUnit
		for sid := common.SeriesID(1); sid <= 2; sid++ {
			bc := generateBlockCursor()
			bc.bm.seriesID, bc.bm.count, bc.bm.uncompressedSizeBytes = sid, 360, encoded
			bc.bm.timestamps.min, bc.bm.timestamps.max = 0, 359
			bc.minTimestamp, bc.maxTimestamp = 0, 359
			unit.windows = append(unit.windows, seriesWindow{cursors: []*blockCursor{bc}, sid: sid, minTS: 0, maxTS: 359})
		}
		return unit
	}
	b := &scanBudget{rowBytes: 48, tel: new(scanTelemetry)}
	perRow := b.perRowBytes()
	// The allowance is what the two cursors keep once decoded: no room for a decode's expansion.
	b.sliceNeed = 2 * sharedRetainedBytes(perRow, 360, 360, encoded)
	b.sliceBudget = b.sliceNeed / sliceBudgetShare
	// Plus room for the clones of a slice, which stay charged until they are released.
	unit := newUnit()
	clones := int64(len(unit.windows)) * sliceCloneBytes(unit.windows[0].cursors[0])
	b.shared = vectorized.NewMemoryTracker(b.sliceNeed + clones)
	var stats scanStats
	units := sliceMergeUnit(&unit, b, false, &stats)
	if units == nil {
		units = []scanUnit{unit}
	}
	for _, u := range units {
		if u.slice != nil {
			require.NoError(t, u.openSlice())
		}
		var held int64
		for _, w := range u.windows {
			for _, bc := range w.cursors {
				before := b.sharedBlockBytes(bc)
				require.NoErrorf(t, b.shared.Reserve(before), "%d slices: a cursor of [%d, %d] cannot be reserved before its decode",
					len(units), bc.minTimestamp, bc.maxTimestamp)
				kept := sharedRetainedBytes(perRow, inRangeRows(bc), bc.bm.count, bc.bm.uncompressedSizeBytes)
				b.shared.Release(before - kept)
				held += kept
			}
			releaseCursors(w.cursors)
		}
		b.shared.Release(held)
	}
}

func TestScanSliceBudget(t *testing.T) {
	const limit, workspace = 64 << 20, 4 << 20
	tracker := vectorized.NewMemoryTracker(limit)
	withLease := func(leaseLimit uint64) context.Context {
		return query.WithBudgetLease(t.Context(), &scanReuseLease{limit: leaseLimit})
	}
	for _, tt := range []struct {
		ctx              context.Context
		name             string
		workspace        int64
		wantNeed, wantTo int64
	}{
		{name: "the tracker's limit", ctx: t.Context(), workspace: workspace, wantNeed: limit - workspace, wantTo: (limit - workspace) / 2},
		{name: "a smaller lease", ctx: withLease(16 << 20), workspace: workspace, wantNeed: 12 << 20, wantTo: 6 << 20},
		{name: "a larger lease", ctx: withLease(128 << 20), workspace: workspace, wantNeed: limit - workspace, wantTo: (limit - workspace) / 2},
		{name: "a lease without a limit", ctx: withLease(0), workspace: workspace, wantNeed: limit - workspace, wantTo: (limit - workspace) / 2},
		{name: "the workspace takes it all", ctx: t.Context(), workspace: limit},
		{name: "the workspace takes the lease", ctx: withLease(2 << 20), workspace: workspace},
	} {
		need, target := scanSliceBudget(tt.ctx, tracker, tt.workspace)
		require.Equal(t, tt.wantNeed, need, tt.name)
		require.Equal(t, tt.wantTo, target, tt.name)
	}
}

func TestSliceWidth(t *testing.T) {
	const perRow, lo, hi = 100, 1000, 7399
	const span = hi - lo + 1
	cursors := []*blockCursor{sliceTestCursor(lo, hi), sliceTestCursor(lo, hi)}
	cost := func(width int64) int64 { return int64(sliceCost(cursors, perRow, width)) }
	whole := cost(span)
	require.Zero(t, widthOf(cursors[:1], perRow, 1, 1, lo, hi), "one cursor")
	require.Zero(t, widthOf(cursors, perRow, 1, 0, lo, hi), "no slice budget")
	require.Zero(t, widthOf(cursors, perRow, 1, 1, lo, lo), "a one-nanosecond span")
	require.Zero(t, widthOf(cursors, perRow, whole*sliceSpareShare/(sliceSpareShare-1)+1, whole/2, lo, hi), "the unit fits with an eighth to spare")
	require.Positive(t, widthOf(cursors, perRow, (whole-1)*sliceSpareShare/(sliceSpareShare-1), cost(span/2), lo, hi), "the unit leaves less than an eighth")
	minWidth := int64(span / maxMergeSlices)
	require.Zero(t, widthOf(cursors, perRow, cost(minWidth)-1, cost(minWidth)-1, lo, hi), "no width fits")

	for _, budget := range []int64{cost(minWidth), cost(span / 8), cost(span/2) - 1} {
		w := widthOf(cursors, perRow, whole-1, budget, lo, hi)
		require.GreaterOrEqual(t, w, minWidth)
		require.Less(t, w, int64(span))
		require.LessOrEqual(t, cost(w), budget, "the width fits the slice budget")
		require.Greater(t, cost(w+1), budget, "the width is the widest that fits")
	}
}

func TestSliceMergeUnit(t *testing.T) {
	verifyNoScanLeaks(t)
	const lo, hi = 0, 6399
	ctx := vectorized.WithQueryMemoryTracker(t.Context(), 64<<20)
	budget := newScanBudget(64<<20, nil)
	require.NoError(t, budget.attachShared(ctx, 6, 1024, 2))
	defer budget.releaseWorkspace()
	newUnit := func(series int) (scanUnit, []*blockCursor) {
		var unit scanUnit
		var cursors []*blockCursor
		for sid := common.SeriesID(1); sid <= common.SeriesID(series); sid++ {
			bc := generateBlockCursor()
			bc.bm.seriesID, bc.bm.count, bc.bm.uncompressedSizeBytes = sid, 6400, 1<<20
			bc.bm.timestamps.min, bc.bm.timestamps.max = lo, hi
			bc.minTimestamp, bc.maxTimestamp = lo, hi
			unit.windows = append(unit.windows, seriesWindow{cursors: []*blockCursor{bc}, sid: sid, minTS: lo, maxTS: hi})
			cursors = append(cursors, bc)
		}
		return unit, cursors
	}

	unit, cursors := newUnit(1)
	var stats scanStats
	units := sliceMergeUnit(&unit, budget, false, &stats)
	require.Nil(t, units, "a unit of one window is not sliced")
	require.Equal(t, cursors, unit.windows[0].cursors, "and keeps its cursors")
	require.EqualValues(t, 1, cursors[0].refs.Load())
	releaseCursors(cursors)

	for _, desc := range []bool{false, true} {
		unit, cursors = newUnit(2)
		perRow := budget.perRowBytes()
		budget.sliceNeed = int64(sliceCost(cursors, perRow, 1000))
		budget.sliceBudget = budget.sliceNeed
		width := widthOf(cursors, perRow, budget.sliceNeed, budget.sliceBudget, lo, hi)
		require.Positive(t, width)
		stats = scanStats{}
		units = sliceMergeUnit(&unit, budget, desc, &stats)
		require.Len(t, units, int((hi-lo+width)/width), "desc=%v", desc)
		require.EqualValues(t, 1, stats.slicedUnits)
		require.EqualValues(t, len(units), stats.slices)
		require.Nil(t, unit.windows, "the slices took over the cursors")
		for i := range units {
			require.NoError(t, units[i].openSlice())
		}
		for _, bc := range cursors {
			require.Zero(t, bc.refs.Load(), "the replaced unit's cursors are released")
		}
		// The slices cover [lo, hi] in order, without gaps or overlaps, and are visited from the
		// newest for a descending scan.
		next := int64(lo)
		for i := range units {
			u := units[i]
			if desc {
				u = units[len(units)-1-i]
			}
			require.Len(t, u.windows, 2)
			from, to := u.windows[0].minTS, u.windows[0].maxTS
			require.Equal(t, next, from, "desc=%v slice %d", desc, i)
			require.LessOrEqual(t, to-from+1, width)
			for _, w := range u.windows {
				require.Equal(t, from, w.minTS)
				require.Equal(t, to, w.maxTS)
				require.Len(t, w.cursors, 1)
				require.Equal(t, w.sid, w.cursors[0].bm.seriesID)
				require.Equal(t, from, w.cursors[0].minTimestamp)
				require.Equal(t, to, w.cursors[0].maxTimestamp)
			}
			next = to + 1
		}
		require.EqualValues(t, hi+1, next)
		for _, u := range units {
			for _, w := range u.windows {
				releaseCursors(w.cursors)
			}
		}
	}
}

// liveScanLease is a lease that takes refunds, as the lease of a data node scan does.
type liveScanLease struct{ scanReuseLease }

func (l *liveScanLease) Refund(bytes uint64) {
	for {
		current := l.used.Load()
		if l.used.CompareAndSwap(current, current-min(bytes, current)) {
			return
		}
	}
}

func (l *liveScanLease) Owner() any { return l }

// liveLeaseContext is the context of a scan with a memory limit whose lease takes refunds.
func liveLeaseContext(t *testing.T, limit uint64) (context.Context, *liveScanLease) {
	lease := &liveScanLease{scanReuseLease{limit: limit}}
	ctx := vectorized.WithLiveLeaseAccounting(query.WithBudgetLease(t.Context(), lease))
	return vectorized.WithQueryMemoryTracker(ctx, int64(limit)), lease
}

// liveResult is reuseTestResult with live lease accounting.
func liveResult(t *testing.T, fx *fxFixture, q *fxQuery, limit uint64) (*queryResult, func()) {
	t.Helper()
	ctx, _ := liveLeaseContext(t, limit)
	result := fx.newResult(t, q, q.schema(t))
	result.ctx = ctx
	// The raw per-cursor quota of a data node is the protector's available bytes, not the query limit.
	result.budget = newScanBudget(1<<30, result.dp)
	require.NoError(t, result.budget.attachShared(ctx, len(result.batchSchema.Columns), 1024, len(result.data)))
	return result, sync.OnceFunc(result.Release)
}

// The rest of the query holds memory too, so a merge that only just fits has to be sliced.
func TestMergeLeavesRoomForTheRestOfTheQuery(t *testing.T) {
	const rows, series = 100, 170
	var part fxPart
	for sid := common.SeriesID(1); sid <= series; sid++ {
		part = append(part, fxRange{sid: sid, from: 1, to: rows, version: 1})
	}
	fx := newFixture(t, part)
	result, closeResult := liveResult(t, fx, prefetchQuery(1, rows, true, true), 16<<20)
	defer closeResult()
	need := result.budget.sliceNeed
	cost := int64(sliceCost(result.data, result.budget.perRowBytes(), rows))
	require.LessOrEqual(t, cost, need, "the merge alone fits")
	held := need / sliceSpareShare
	require.Greater(t, cost+held, need, "but not next to the rest of the query")
	require.NoError(t, result.budget.shared.Reserve(held))
	defer result.budget.shared.Release(held)

	got, err := drainRowsErr(result)
	require.NoError(t, err)
	require.Len(t, got, series*rows)
	require.EqualValues(t, 1, result.scan.stats.slicedUnits)
}

// A merge that only just fits still runs whole when slices would not surely save memory.
func TestTightMergeStaysWholeWhenSlicingDoesNotPay(t *testing.T) {
	verifyNoScanLeaks(t)
	const minute = int64(60_000_000_000)
	monotonic := vectorized.QueryMemoryTracker(vectorized.WithQueryMemoryTracker(
		query.WithBudgetLease(t.Context(), &scanReuseLease{limit: 1 << 30}), 1<<30), 0)
	for _, tt := range []struct {
		tracker *vectorized.MemoryTracker
		name    string
		blocks  int
		rows    uint64
		encoded uint64
		columns int
		sliced  bool
	}{
		{name: "slices save enough", blocks: 400, rows: 100, encoded: 4 << 10, sliced: true},
		{name: "the lease keeps every charge", tracker: monotonic, blocks: 400, rows: 100, encoded: 4 << 10},
		{name: "a slice misses its budget", blocks: 2, rows: 100, encoded: 1 << 20},
		{name: "the clones take too much", blocks: 400, rows: 100, encoded: 4 << 10, columns: 1000},
	} {
		t.Run(tt.name, func(t *testing.T) {
			span := int64(tt.rows) * minute
			unit := cloneTestUnit(tt.blocks, span, tt.rows, tt.encoded)
			var cursors []*blockCursor
			for _, w := range unit.windows {
				w.cursors[0].bm.field.columnMetadata = make([]columnMetadata, tt.columns)
				cursors = append(cursors, w.cursors...)
			}
			b := &scanBudget{rowBytes: 48, tel: new(scanTelemetry), shared: tt.tracker}
			b.sliceNeed = int64(sliceCost(cursors, b.perRowBytes(), span)) * 100 / 95
			b.sliceBudget = b.sliceNeed / sliceBudgetShare
			if b.shared == nil {
				b.shared = vectorized.NewMemoryTracker(b.sliceNeed)
			}
			var stats scanStats
			units := sliceMergeUnit(&unit, b, false, &stats)
			require.Equal(t, tt.sliced, units != nil, "slices: %d", stats.slices)
			for i := range units {
				require.NoError(t, units[i].openSlice())
			}
			releaseUnits(append(units, unit))
			require.Zero(t, b.shared.Used())
		})
	}
}

// Slicing blocks this short saves nothing, so their merge has to run whole to succeed.
func TestTightMergeOfShortBlocksSucceeds(t *testing.T) {
	const rows, series = 30, 295
	var part fxPart
	for sid := common.SeriesID(1); sid <= series; sid++ {
		part = append(part, fxRange{sid: sid, from: 1, to: rows, version: 1})
	}
	result, closeResult := liveResult(t, newFixture(t, part), prefetchQuery(1, rows, true, true), 16<<20)
	defer closeResult()
	cost, need := int64(sliceCost(result.data, result.budget.perRowBytes(), rows)), result.budget.sliceNeed
	require.LessOrEqual(t, cost, need)
	require.False(t, fitsWithSpare(uint64(cost), need), "the merge only just fits")
	got, err := drainRowsErr(result)
	require.NoError(t, err)
	require.Len(t, got, series*rows)
	require.Zero(t, result.scan.stats.slicedUnits)
}

// A scan with tight and roomy merges slices the tight ones, and all of them succeed.
func TestTightMergesOfOneScanSucceed(t *testing.T) {
	const rows, units = 60, 8
	var part fxPart
	total := 0
	for u := range int64(units) {
		// Every other merge is half as large.
		from, n := 1+u*(rows+5), rows/(1+u%2)
		part = append(part, fxRange{sid: common.SeriesID(2*u + 1), from: from, to: from + n - 1, version: 1},
			fxRange{sid: common.SeriesID(2*u + 2), from: from, to: from + n - 1, version: 1})
		total += int(2 * n)
	}
	fx, q := newFixture(t, part), prefetchQuery(1, units*(rows+5), true, true)
	probe, closeProbe := liveResult(t, fx, q, 128<<20)
	large := int64(sliceCost(probe.data[:2], probe.budget.perRowBytes(), rows))
	small := sliceCost(probe.data[2:4], probe.budget.perRowBytes(), rows)
	limit := probe.budget.workspace + large*100/95
	closeProbe()

	result, closeResult := liveResult(t, fx, q, uint64(limit))
	defer closeResult()
	require.False(t, fitsWithSpare(uint64(large), result.budget.sliceNeed))
	require.True(t, fitsWithSpare(small, result.budget.sliceNeed))
	got, err := drainRowsErr(result)
	require.NoError(t, err)
	require.Len(t, got, total)
	require.EqualValues(t, units/2, result.scan.stats.slicedUnits)
}

// Every tight merge of a scan is sliced when that saves enough, not only the one of a scan that has no other.
func TestTightMergesOfOneScanAreSliced(t *testing.T) {
	const rows, series, units = 240, 40, 3
	var part fxPart
	for i := range int64(units * series) {
		from := 1 + i/series*(rows+5)
		part = append(part, fxRange{sid: common.SeriesID(i + 1), from: from, to: from + rows - 1, version: 1})
	}
	result, closeResult := liveResult(t, newFixture(t, part), prefetchQuery(1, units*(rows+5), true, true), 128<<20)
	defer closeResult()
	result.budget.sliceNeed = int64(sliceCost(result.data[:series], result.budget.perRowBytes(), rows)) * 100 / 95
	result.budget.sliceBudget = result.budget.sliceNeed / sliceBudgetShare
	got, err := drainRowsErr(result)
	require.NoError(t, err)
	require.Len(t, got, units*series*rows)
	require.EqualValues(t, units, result.scan.stats.slicedUnits)
}

// TestMeasureTimeSlicedScan prints the latency and memory of a time-ordered scan of 1,000 overlapping series at a 48 MiB query
// limit, as the rows per series grow. It checks the count, order and checksum of the rows and keeps none. The live heap comes
// from a second scan that collects garbage every few batches. A scan that does not fit is printed as refused. It needs BYDB_SLICE_MEASURE=1.
func TestMeasureTimeSlicedScan(t *testing.T) {
	if os.Getenv("BYDB_SLICE_MEASURE") != "1" {
		t.Skip("set BYDB_SLICE_MEASURE=1")
	}
	const (
		series     = 1000
		partSeries = 25
		limit      = 48 << 20
		mib        = float64(1 << 20)
	)
	fmt.Printf("\n%9s %6s %7s %8s %9s %9s %9s %9s %9s %9s %9s\n", "rows", "limit", "slices", "decodes", "first", "all",
		"tracker", "lease", "metadata", "active", "rss")
	fileSystem := fs.NewLocalFileSystem()
	for _, rows := range []int64{100, 400, 1600, 6400} {
		// Every series is one block. The parts are on disk, so the heap is the scan's.
		root, fx := t.TempDir(), &fxFixture{}
		for sid := common.SeriesID(1); sid <= series; {
			var part fxPart
			for range partSeries {
				part = append(part, fxRange{sid: sid, from: 1, to: rows, version: 1})
				fx.sids = append(fx.sids, sid)
				sid++
			}
			id := uint64(len(fx.parts) + 1)
			mp := generateMemPart()
			mp.mustInitFromDataPoints(fxPoints(part))
			mp.mustFlush(fileSystem, partPath(root, id))
			releaseMemPart(mp)
			p := mustOpenFilePart(id, root, fileSystem)
			t.Cleanup(p.close)
			fx.parts = append(fx.parts, partRef{p: p, cache: storage.NewShardCache("slice-measure", 0, 0)})
		}
		for _, want := range []int64{100, series * rows} {
			q := prefetchQuery(1, rows, true, true)
			debug.FreeOSMemory()
			require.NoError(t, os.WriteFile("/proc/self/clear_refs", []byte("5"), 0))
			rssBefore := peakRSS(t)
			result, closeResult := liveResult(t, fx, q, limit)
			var first time.Duration
			start := time.Now()
			if err := consumeRows(t, result, series, want, func(batch int) {
				if batch == 0 {
					first = time.Since(start)
				}
			}); err != nil {
				require.ErrorIs(t, err, vectorized.ErrMemoryBudgetExceeded)
				fmt.Printf("%9d %6d refused: %v\n", series*rows, want, err)
				closeResult()
				continue
			}
			all := time.Since(start)
			rss := peakRSS(t) - rssBefore
			lease, _ := query.BudgetLeaseFromContext(result.ctx)
			tracker, leasePeak := result.budget.shared.Peak(), lease.(leasePeaker).Peak()
			slices, decodes := result.scan.stats.slices, result.scan.stats.mergeCursors
			closeResult()

			base := settledHeap()
			result, closeResult = liveResult(t, fx, q, limit)
			// The scan is planned at its first batch, so its plan counts as active.
			metadata, peak := settledHeap()-base, int64(0)
			every := max(1, int(want/vectorized.DefaultBatchSize/50))
			require.NoError(t, consumeRows(t, result, series, want, func(batch int) {
				if batch%every == 0 {
					peak = max(peak, settledHeap()-base)
				}
			}))
			closeResult()
			fmt.Printf("%9d %6d %7d %8d %9v %9v %9.1f %9.1f %9.1f %9.1f %9.1f\n", series*rows, want, slices, decodes,
				first.Round(100*time.Microsecond), all.Round(100*time.Microsecond), float64(tracker)/mib, float64(leasePeak)/mib,
				float64(metadata)/mib, float64(peak-metadata)/mib, float64(rss)/mib)
		}
	}
}

// consumeRows reads want rows of a time-ordered scan of series series, checks them and releases every batch after onBatch.
func consumeRows(t *testing.T, result *queryResult, series, want int64, onBatch func(batch int)) error {
	t.Helper()
	var rows, last, got, sum int64
	for batch := 0; rows < want; batch++ {
		b, err := result.PullBatch(t.Context())
		if err != nil {
			return err
		}
		require.NotNil(t, b, "the scan ended after %d of %d rows", rows, want)
		onBatch(batch)
		values := b.Fields[0].(*vectorized.TypedColumn[int64]).Data()
		visit := func(r int) {
			if b.Timestamps[r] < last {
				t.Fatalf("row %d is out of order", rows)
			}
			last = b.Timestamps[r]
			got += values[r]
			sum += int64(b.SeriesIDs[r])*1000 + last*3 + b.Versions[r]
			rows++
		}
		if b.Selection != nil {
			for _, r := range b.Selection {
				visit(int(r))
			}
		} else {
			for r := range b.RowCount() {
				visit(r)
			}
		}
		b.Release()
	}
	require.Equal(t, sum, got, "checksum")
	if want%series == 0 && want > series {
		require.Equal(t, want, rows)
		perSeries := want / series
		require.Equal(t, perSeries*1000*series*(series+1)/2+series*(3*perSeries*(perSeries+1)/2+perSeries), sum, "every row once")
		b, err := result.PullBatch(t.Context())
		require.NoError(t, err)
		require.Nil(t, b)
	}
	return nil
}

// peakRSS is the most memory the process had resident since the last reset.
func peakRSS(t *testing.T) int64 {
	t.Helper()
	status, err := os.ReadFile("/proc/self/status")
	require.NoError(t, err)
	_, after, found := strings.Cut(string(status), "VmHWM:")
	require.True(t, found)
	kib, err := strconv.ParseInt(strings.Fields(after)[0], 10, 64)
	require.NoError(t, err)
	return kib << 10
}
