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
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/index/posting/roaring"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

// This intentionally omits map/object overhead and independently allocated tag
// values. Even this lower bound must fit the retained block's reservation.
func timestampCursorBackingLowerBound(cursor *blockCursor) uint64 {
	bytes := uint64(cursor.tagValuesDecoder.BackingCap())
	bytes += uint64(cap(cursor.timestamps)+cap(cursor.elementIDs)) * 8
	for _, family := range cursor.tagFamilies {
		for _, tag := range family.tags {
			bytes += uint64(cap(tag.values)) * 24
		}
	}
	return bytes
}

func TestTimestampPayloadReservationCoversBackingCapacity(t *testing.T) {
	fixture := buildOrderedBenchFixture(t, orderedBenchFixtureSpec{
		name: "benchmark", segments: 1, partsPerSeg: 4, seriesCount: 1, seriesPerPBM: 1,
		blocksPerSeries: 1, rowsPerBlock: 3000, payloadBytes: 32, isolatedMemParts: true,
	})
	fixture.s.vectorized.BatchSize = 64
	ctx, lease, base, release := admitCappedBudgetLease(t, 4<<20)
	defer release()
	request := budgetQuery(fixture.tr, fixture.entities, &index.OrderBy{Sort: modelv1.Sort_SORT_ASC})
	request.MaxElementSize = fixture.totalRows
	source, err := fixture.s.queryVectorized(ctx, request)
	require.NoError(t, err)
	defer source.Release()
	scan := source.(*orderedTSVecScan)
	count, cacheObservations := 0, 0
	owners := make(map[*blockCursor]struct{})
	var heldOutput *vectorized.RecordBatch
	defer func() {
		if heldOutput != nil {
			heldOutput.ReleaseOwners()
		}
	}()
	for {
		batch, pullErr := source.NextBatch(ctx)
		require.NoError(t, pullErr)
		if batch == nil {
			break
		}
		count += batch.Len
		if heldOutput == nil {
			heldOutput = batch
		} else {
			batch.ReleaseOwners()
		}
		var retainedLowerBound uint64
		for i := 0; i < scan.payloadCache.size; i++ {
			cached := scan.payloadCache.entries[i]
			owners[cached.held.bc] = struct{}{}
			lowerBound := timestampCursorBackingLowerBound(cached.held.bc)
			require.GreaterOrEqual(t, cached.held.leaseBytes, lowerBound,
				"stored block size does not account for decoded column/slice capacities; after %d rows", count)
			retainedLowerBound += lowerBound
			cacheObservations++
		}
		require.GreaterOrEqual(t, scan.payloadCache.bytes, retainedLowerBound, "cache byte bound must cover retained allocation capacity")
	}
	require.Positive(t, cacheObservations)
	require.Equal(t, fixture.totalRows, count)
	source.Release()
	elements, decodeErr := BuildElementsFromBatches([]*vectorized.RecordBatch{heldOutput}, request.TagProjection)
	require.NoError(t, decodeErr)
	require.Len(t, elements, 64)
	for i, element := range elements {
		id := convert.HashStr(fmt.Sprintf("benchmark-0-0-0-0-%d", i))
		rank := fmt.Sprintf("%06d", i*7919%fixture.totalRows)
		require.Equal(t, hex.EncodeToString(convert.Uint64ToBytes(id)), element.ElementId)
		require.Equal(t, fixture.tr.Start.Add(time.Duration(i)*time.Millisecond).UnixNano(), element.Timestamp.AsTime().UnixNano())
		require.Equal(t, "bench-s-0000", element.TagFamilies[0].Tags[0].Value.GetStr().GetValue())
		require.Equal(t, rank+strings.Repeat("V", 32-len(rank)), element.TagFamilies[0].Tags[1].Value.GetStr().GetValue())
	}
	heldOutput.ReleaseOwners()
	heldOutput = nil
	require.Equal(t, base+lease.lookup.Load(), lease.Used())
	for owner := range owners {
		require.Zero(t, timestampCursorBackingLowerBound(owner), "released timestamp payload must not retain uncharged arrays in a pool")
	}
}

func TestTimestampPayloadAdmissionPrecedesDecode(t *testing.T) {
	fixture := buildOrderedBenchFixture(t, orderedBenchFixtureSpec{
		name: "benchmark", segments: 1, partsPerSeg: 1, seriesCount: 1, seriesPerPBM: 1,
		blocksPerSeries: 1, rowsPerBlock: 3000, payloadBytes: 32, isolatedMemParts: true,
	})
	fixture.s.vectorized.BatchSize = 64
	ctx, lease, base, release := admitCappedBudgetLease(t, 4<<20)
	defer release()
	counters := wrapBenchStorageReaders(t, fixture.s, fixture.tr)
	defer counters.restore()
	request := budgetQuery(fixture.tr, fixture.entities, &index.OrderBy{Sort: modelv1.Sort_SORT_ASC})
	request.MaxElementSize = fixture.totalRows
	source, err := fixture.s.queryVectorized(ctx, request)
	require.NoError(t, err)
	defer source.Release()
	scan := source.(*orderedTSVecScan)
	require.NoError(t, scan.collectTimestampWindow(ctx))
	// Stored-size admission would allow this payload, but its decoded columns
	// alone exceed 250 KiB. Only one-byte encoding headers may be inspected
	// before the decoded backing is admitted.
	retained := lease.Limit() - lease.Used() - (250 << 10)
	require.NoError(t, lease.Charge(retained))
	defer func() { lease.Refund(retained) }()
	batch, pullErr := source.NextBatch(ctx)
	if batch != nil {
		batch.ReleaseOwners()
	}
	require.Nil(t, batch)
	require.ErrorIs(t, pullErr, protector.ErrQueryResourceExhausted)
	for _, reader := range counters.extra {
		require.Equal(t, reader.reads.Load(), reader.bytes.Load(), "only one-byte encoding headers may precede payload admission")
	}
	source.Release()
	lease.Refund(retained)
	retained = 0
	require.Equal(t, base+lease.lookup.Load(), lease.Used())
}

func TestTimestampPayloadFilterPreservesPhysicalValues(t *testing.T) {
	fixture := buildOrderedBenchFixture(t, orderedBenchFixtureSpec{
		name: "benchmark", segments: 1, partsPerSeg: 1, seriesCount: 1, seriesPerPBM: 1,
		blocksPerSeries: 1, rowsPerBlock: 3000, payloadBytes: 32, isolatedMemParts: true,
	})
	ctx, lease, base, release := admitCappedBudgetLease(t, 4<<20)
	defer release()
	request := budgetQuery(fixture.tr, fixture.entities, &index.OrderBy{Sort: modelv1.Sort_SORT_ASC})
	request.MaxElementSize = fixture.totalRows
	source, err := fixture.s.queryVectorized(ctx, request)
	require.NoError(t, err)
	defer source.Release()
	scan := source.(*orderedTSVecScan)
	require.NoError(t, scan.collectTimestampWindow(ctx))
	original := scan.window.rows[0].cursor.held.bc
	filtered := &blockCursor{}
	filtered.init(original.p, &original.bm, scan.ts.qo)
	filtered.elementFilter = roaring.NewPostingList()
	positions := []int{7, 85, 2467}
	for _, position := range positions {
		filtered.elementFilter.Insert(convert.HashStr(fmt.Sprintf("benchmark-0-0-0-0-%d", position)))
	}
	loaded, cached, loadErr := scan.timestampPayload(ctx, filtered)
	require.NoError(t, loadErr)
	require.True(t, cached)
	require.NotNil(t, loaded.bc)
	require.Len(t, loaded.bc.timestamps, len(positions))
	for i, position := range positions {
		require.Equal(t, fixture.tr.Start.Add(time.Duration(position)*time.Millisecond).UnixNano(), loaded.bc.timestamps[i])
		require.Equal(t, convert.HashStr(fmt.Sprintf("benchmark-0-0-0-0-%d", position)), loaded.bc.elementIDs[i])
		require.Equal(t, "bench-s-0000", string(loaded.bc.tagFamilies[0].tags[0].values[i]))
		rank := fmt.Sprintf("%06d", position*7919%fixture.totalRows)
		require.Equal(t, rank+strings.Repeat("V", 32-len(rank)), string(loaded.bc.tagFamilies[0].tags[1].values[i]))
	}
	source.Release()
	require.Equal(t, base+lease.lookup.Load(), lease.Used())
}

func TestTimestampReadBufferDropsOversizedBorrow(t *testing.T) {
	previous := make([]byte, 1<<20)
	require.Nil(t, boundedReadBuffer(previous, 128))
	bounded := make([]byte, 2048)
	reused := boundedReadBuffer(bounded, 128)
	require.Empty(t, reused)
	require.Equal(t, cap(bounded), cap(reused))
	require.Same(t, &bounded[0], &reused[:1][0])
	require.Nil(t, boundedReadBuffer(make([]byte, 8193), 4096))
}
