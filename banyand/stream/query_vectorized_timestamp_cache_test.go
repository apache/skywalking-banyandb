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

func TestTimestampCachedPayloadAllowsSmallerOutputCapacity(t *testing.T) {
	fixture := buildOrderedBenchFixture(t, orderedBenchFixtureSpec{
		name: "benchmark", segments: 1, partsPerSeg: 1, seriesCount: 1,
		seriesPerPBM: 1, blocksPerSeries: 1, rowsPerBlock: 3000, payloadBytes: 128, isolatedMemParts: true,
	})
	ctx, lease, base, release := admitCappedBudgetLease(t, 4<<20)
	defer release()
	request := budgetQuery(fixture.tr, fixture.entities, &index.OrderBy{Sort: modelv1.Sort_SORT_ASC})
	request.MaxElementSize = fixture.totalRows
	source, err := fixture.s.queryVectorized(ctx, request)
	require.NoError(t, err)
	defer source.Release()
	first, err := source.NextBatch(ctx)
	require.NoError(t, err)
	require.NotNil(t, first)
	count := first.Len
	first.ReleaseOwners()
	scan := source.(*orderedTSVecScan)
	require.NotNil(t, scan.payloadHead)
	require.NoError(t, scan.collectTimestampWindow(ctx))
	windowRows := len(scan.window.rows)
	require.Greater(t, roundUpSlab(orderedBatchCapBytes(scan.schema, windowRows)), uint64(orderedChargeSlab))

	// Other retained query output leaves enough room for a small frame, while
	// the full selected window's column capacity cannot fit beside the cache.
	retained := lease.Limit() - lease.Used() - orderedChargeSlab
	require.NoError(t, lease.Charge(retained))
	defer func() { lease.Refund(retained) }()
	windowCount := 0
	for scan.window != nil {
		batch, pullErr := source.NextBatch(ctx)
		require.NoError(t, pullErr, "output capacity admission must shrink the selected prefix")
		require.NotNil(t, batch)
		require.Positive(t, batch.Len)
		require.Less(t, batch.Len, windowRows)
		windowCount += batch.Len
		batch.ReleaseOwners()
	}
	require.Equal(t, windowRows, windowCount, "adaptive retries must preserve every selected row")
	count += windowCount
	lease.Refund(retained)
	retained = 0
	for {
		batch, pullErr := source.NextBatch(ctx)
		require.NoError(t, pullErr)
		if batch == nil {
			break
		}
		count += batch.Len
		batch.ReleaseOwners()
	}
	require.Equal(t, fixture.totalRows, count)
	source.Release()
	require.Equal(t, base+lease.lookup.Load(), lease.Used(), "cache, selection and output charges must all be refunded")
}
