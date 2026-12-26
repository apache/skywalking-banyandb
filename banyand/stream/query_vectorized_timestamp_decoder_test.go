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
	"testing"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/index"
)

func TestTimestampPayloadDecoderBoundedAcrossWindows(t *testing.T) {
	fixture := buildOrderedBenchFixture(t, orderedBenchFixtureSpec{
		name: "benchmark", segments: 1, partsPerSeg: 4, seriesCount: 1, seriesPerPBM: 1,
		blocksPerSeries: 1, rowsPerBlock: 3000, payloadBytes: 300, isolatedMemParts: true,
	})
	fixture.s.vectorized.BatchSize = 64
	ctx, _, _, release := admitCappedBudgetLease(t, 8<<20)
	defer release()
	request := budgetQuery(fixture.tr, fixture.entities, &index.OrderBy{Sort: modelv1.Sort_SORT_ASC})
	request.MaxElementSize = fixture.totalRows
	source, err := fixture.s.queryVectorized(ctx, request)
	require.NoError(t, err)
	defer source.Release()
	scan, ok := source.(*orderedTSVecScan)
	require.True(t, ok)
	count := 0
	var decoderOwner *blockCursor
	for {
		batch, pullErr := source.NextBatch(ctx)
		require.NoError(t, pullErr)
		if batch == nil {
			break
		}
		count += batch.Len
		batch.ReleaseOwners()
		if scan.payload.bc != nil {
			decoderOwner = scan.payload.bc
			// Decoder growth may round capacity, but must depend on this one
			// decoded block, never on previously visited windows.
			require.LessOrEqual(t, uint64(decoderOwner.tagValuesDecoder.BackingCap()),
				2*decoderOwner.bm.uncompressedSizeBytes, "after %d rows", count)
		}
	}
	require.Equal(t, fixture.totalRows, count)
	require.NotNil(t, decoderOwner)
	source.Release()
	require.Zero(t, decoderOwner.tagValuesDecoder.BackingCap(), "released payload must not survive in the cursor pool")
}

func TestTimestampPayloadCacheBoundsAcrossSeries(t *testing.T) {
	fixture := buildOrderedBenchFixture(t, orderedBenchFixtureSpec{
		name: "benchmark", segments: 1, partsPerSeg: 6, seriesCount: 4, seriesPerPBM: 4,
		blocksPerSeries: 1, rowsPerBlock: 5000, payloadBytes: 64, isolatedMemParts: true,
	})
	fixture.s.vectorized.BatchSize = 256
	ctx, _, _, release := admitCappedBudgetLease(t, 8<<20)
	defer release()
	request := budgetQuery(fixture.tr, fixture.entities, &index.OrderBy{Sort: modelv1.Sort_SORT_ASC})
	request.MaxElementSize = fixture.totalRows
	source, err := fixture.s.queryVectorized(ctx, request)
	require.NoError(t, err)
	defer source.Release()
	scan, ok := source.(*orderedTSVecScan)
	require.True(t, ok)
	count, peakEntries := 0, 0
	for {
		batch, pullErr := source.NextBatch(ctx)
		require.NoError(t, pullErr)
		if batch == nil {
			break
		}
		count += batch.Len
		batch.ReleaseOwners()
		cache := &scan.payloadCache
		peakEntries = max(peakEntries, cache.size)
		require.LessOrEqual(t, cache.size, len(cache.entries))
		require.LessOrEqual(t, cache.bytes, uint64(timestampPayloadCacheBytes))
		for i := 0; i < cache.size; i++ {
			entry := cache.entries[i]
			require.LessOrEqual(t, uint64(entry.held.bc.tagValuesDecoder.BackingCap()), 2*entry.head.bm.uncompressedSizeBytes)
		}
	}
	require.Equal(t, fixture.totalRows, count)
	require.Equal(t, len(scan.payloadCache.entries), peakEntries, "fixture must exercise the entry cap")
	source.Release()
	require.Zero(t, scan.payloadCache.size)
	require.Zero(t, scan.payloadCache.bytes)
}
