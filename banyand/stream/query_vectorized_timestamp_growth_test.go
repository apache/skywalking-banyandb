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
	"time"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/index"
)

func TestTimestampOverlappingPartsFixedBudget(t *testing.T) {
	fixture := buildOrderedBenchFixture(t, orderedBenchFixtureSpec{
		name: "benchmark", segments: 1, partsPerSeg: 16, seriesCount: 1, seriesPerPBM: 1,
		blocksPerSeries: 1, rowsPerBlock: 5000, payloadBytes: 300, isolatedMemParts: true,
	})
	require.Equal(t, 16, fixture.totalParts)
	s, tr, entities := fixture.s, fixture.tr, fixture.entities
	ctx, lease, base, release := admitCappedBudgetLease(t, 4<<20)
	defer release()
	request := budgetQuery(tr, entities, &index.OrderBy{Sort: modelv1.Sort_SORT_ASC})
	request.MaxElementSize = fixture.totalRows
	source, err := s.queryVectorized(ctx, request)
	require.NoError(t, err)
	defer source.Release()
	started := time.Now()
	count := 0
	for {
		batch, pullErr := source.NextBatch(ctx)
		require.NoError(t, pullErr, "after %d rows; held=%d peak=%d", count, lease.Used()-base, lease.peak.Load()-base)
		if batch == nil {
			break
		}
		count += batch.Len
		batch.ReleaseOwners()
	}
	require.Equal(t, fixture.totalRows, count)
	t.Logf("rows=%d peak=%d held=%d scan=%s", count, lease.peak.Load()-base, lease.Used()-base, time.Since(started))
}
