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
	"fmt"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

// cloneTestUnit is a merge unit of series windows of one block each, every block spanning [0, span)
// with rows rows and encoded bytes, its metadata naming one tag of one family.
func cloneTestUnit(series int, span int64, rows, encoded uint64) scanUnit {
	unit := scanUnit{windows: make([]seriesWindow, 0, series)}
	for i := 0; i < series; i++ {
		bc := generateBlockCursor()
		bc.bm.seriesID = common.SeriesID(i + 1)
		bc.bm.count = rows
		bc.bm.uncompressedSizeBytes = encoded
		bc.bm.timestamps.min = 0
		bc.bm.timestamps.max = span - 1
		bc.bm.tagType = tagType{"default": {"entity_id": pbv1.ValueTypeStr}}
		bc.bm.tagFamilies = map[string]*dataBlock{"default": {}}
		bc.minTimestamp, bc.maxTimestamp = 0, span-1
		unit.windows = append(unit.windows, seriesWindow{
			cursors: []*blockCursor{bc}, sid: common.SeriesID(i + 1), minTS: 0, maxTS: span - 1,
		})
	}
	return unit
}

func releaseUnits(units []scanUnit) {
	for i := range units {
		for j := range units[i].windows {
			releaseCursors(units[i].windows[j].cursors)
		}
	}
}

// cloneTestBudget is a budget of limit bytes for a scan of so many series, and the lease it charges.
func cloneTestBudget(t *testing.T, limit int64, series int) (*scanBudget, *liveScanLease) {
	lease := &liveScanLease{scanReuseLease{limit: uint64(limit)}}
	ctx := vectorized.WithLiveLeaseAccounting(query.WithBudgetLease(t.Context(), lease))
	ctx = vectorized.WithQueryMemoryTracker(ctx, limit)
	budget := newScanBudget(-1, nil)
	require.NoError(t, budget.attachShared(ctx, 3, vectorized.DefaultBatchSize, series))
	t.Cleanup(budget.releaseWorkspace)
	budget.rowBytes = 48
	return budget, lease
}

// A merge over many series whose blocks span the whole range is cut into slices whose clones together need several times
// the query's allowance. Only the clones of the slice in use are made and charged, to the tracker and to the lease, and the
// blocks are kept until the last slice has cloned them.
func TestSliceClonesAreMadeOneSliceAtATime(t *testing.T) {
	verifyNoScanLeaks(t)
	const (
		limit  = int64(32 << 20)
		series = 2200
		span   = int64(1024) * 1_000_000_000
	)
	budget, lease := cloneTestBudget(t, limit, series)
	unit := cloneTestUnit(series, span, 1024, 64<<10)
	cursors := make([]*blockCursor, 0, series)
	for i := range unit.windows {
		cursors = append(cursors, unit.windows[i].cursors...)
	}
	perSlice := series * sliceCloneBytes(cursors[0])
	usedBefore, leaseBefore := budget.shared.Used(), lease.used.Load()
	var stats scanStats
	heapBefore := settledHeap()
	units := sliceUnits([]scanUnit{unit}, budget, false, &stats)
	require.Less(t, settledHeap()-heapBefore, perSlice/4, "planning makes no clones, charged or not")
	require.Greater(t, int64(len(units))*perSlice, limit, "precondition: the clones of every slice exceed the allowance")
	require.Equal(t, usedBefore, budget.shared.Used(), "a slice that was not reached has no clones")
	for i := range units {
		for _, bc := range cursors {
			require.EqualValues(t, 1, bc.refs.Load(), "slice %d still needs the blocks", i)
		}
		require.NoError(t, units[i].openSlice())
		require.Len(t, units[i].windows, series)
		require.Equal(t, perSlice, budget.shared.Used()-usedBefore)
		require.Equal(t, uint64(perSlice), lease.used.Load()-leaseBefore)
		releaseUnits(units[i : i+1])
		require.Equal(t, usedBefore, budget.shared.Used(), "releasing the clones releases their charge")
		require.Equal(t, leaseBefore, lease.used.Load())
	}
	for _, bc := range cursors {
		require.Zero(t, bc.refs.Load(), "the last slice releases the blocks")
	}
}

// smallSlices is a time-ordered scan of 4 series cut into slices of about 40 rows, which are gathered into larger batches.
func smallSlices(t *testing.T) (*queryResult, func()) {
	var part fxPart
	for sid := common.SeriesID(1); sid <= 4; sid++ {
		part = append(part, fxRange{sid: sid, from: 1, to: 240, version: 1})
	}
	result, closeResult := liveResult(t, newFixture(t, part), prefetchQuery(0, 400, true, true), 128<<20)
	result.budget.sliceBudget = int64(sliceCost(result.data, result.budget.perRowBytes(), 10))
	result.budget.sliceNeed = result.budget.sliceBudget
	return result, closeResult
}

// The rows of small slices are copied into one batch, which keeps their cursors alive. It goes out before the next slice is
// opened, so the scan never holds the memory of two slices.
func TestSliceIsReleasedBeforeTheNextIsOpened(t *testing.T) {
	result, closeResult := smallSlices(t)
	defer closeResult()
	batches, rows := 0, 0
	idle := int64(-1)
	for {
		b, err := result.PullBatch(t.Context())
		require.NoError(t, err)
		if b == nil {
			break
		}
		batches++
		rows += b.ActiveRows()
		b.Release()
		if used := result.budget.shared.Used(); idle < 0 {
			idle = used
		} else {
			require.Equal(t, idle, used, "batch %d leaves memory of its slice", batches)
		}
	}
	require.Equal(t, 4*240, rows)
	require.Greater(t, result.scan.stats.slices, int64(4))
	require.EqualValues(t, result.scan.stats.slices, batches, "a batch does not span slices")
}

// A time-ordered scan fails when the clones of a slice, the first or a later one, do not fit what is left of the allowance.
// The refusal is recorded on the scan, and closing it releases the slices it has not reached.
func TestScanFailsWhenSliceClonesDoNotFit(t *testing.T) {
	for _, batches := range []int{0, 1} {
		result, closeResult := smallSlices(t)
		tracker := result.budget.shared
		for range batches {
			b, err := result.PullBatch(t.Context())
			require.NoError(t, err)
			b.Release()
		}
		// Leave the scan less than the clones of a slice take.
		filler := tracker.Limit() - tracker.Used() - 1<<10
		require.NoError(t, tracker.Reserve(filler))
		_, err := drainRowsErr(result)
		require.ErrorIs(t, err, vectorized.ErrMemoryBudgetExceeded)
		require.ErrorContains(t, err, "time slice")
		require.Equal(t, modelv1.Status_STATUS_RESOURCE_EXHAUSTED, protector.QueryFailure(err, "query").Status())
		counts, last := result.budget.telemetry().rejectSummary()
		require.Equal(t, rejectSharedTracker+"=1", counts)
		require.Equal(t, err.Error(), last)
		closeResult()
		tracker.Release(filler)
		require.Zero(t, tracker.Used())
	}
}

// sliceCloneBytes is derived from the structures cloneForSlice allocates. It must cover what a
// clone really takes on the heap, without overstating it so much that slicing is refused needlessly.
func TestSliceCloneBytesCoversTheHeapOfAClone(t *testing.T) {
	verifyNoScanLeaks(t)
	for _, shape := range []struct{ families, tags, fields int }{
		{1, 1, 0}, {1, 1, 1}, {1, 8, 0}, {1, 9, 0}, {2, 4, 3}, {3, 10, 5}, {1, 20, 2}, {9, 1, 0},
	} {
		t.Run(fmt.Sprintf("%d-families-%d-tags-%d-fields", shape.families, shape.tags, shape.fields), func(t *testing.T) {
			src := &blockCursor{}
			src.bm.tagType = tagType{}
			src.bm.tagFamilies = map[string]*dataBlock{}
			for f := 0; f < shape.families; f++ {
				family := fmt.Sprintf("family%d", f)
				src.bm.tagType[family] = map[string]pbv1.ValueType{}
				for g := 0; g < shape.tags; g++ {
					src.bm.tagType[family][fmt.Sprintf("tag%d", g)] = pbv1.ValueTypeStr
				}
				src.bm.tagFamilies[family] = &dataBlock{}
			}
			src.bm.field.columnMetadata = make([]columnMetadata, shape.fields)
			const n = 20000
			// The least growth of a few rounds: other allocations only add to a round.
			measured := int64(-1)
			for range 3 {
				var before, after runtime.MemStats
				// Two collections empty the cursor pool, so every clone is allocated afresh.
				runtime.GC()
				runtime.GC()
				runtime.ReadMemStats(&before)
				// A slice's cursor list keeps one pointer per clone, as this one does.
				clones := make([]*blockCursor, n)
				for i := range clones {
					clones[i] = cloneForSlice(src, 0, 1)
				}
				runtime.GC()
				runtime.ReadMemStats(&after)
				growth := (int64(after.HeapAlloc) - int64(before.HeapAlloc)) / n
				if measured < 0 || growth < measured {
					measured = growth
				}
				releaseCursors(clones)
			}
			estimate := sliceCloneBytes(src)
			t.Logf("charged %d bytes per clone, measured %d", estimate, measured)
			require.GreaterOrEqual(t, estimate, measured, "the charge covers a clone")
			require.LessOrEqual(t, estimate, measured*3/2, "the charge does not overstate a clone")
		})
	}
}
