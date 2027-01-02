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

package trace

import (
	"context"
	"fmt"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

func heapAfterLookup() int64 {
	runtime.GC()
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return int64(stats.HeapAlloc)
}

// The lookup table of the requested span IDs is a matching buffer, so the query budget pays for it while the qualification
// runs, and it is given up when the qualification ends.
func TestQualificationChargesTheSpanIDLookup(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	timeRange := writeStraddlingTrace(t, fixture, "")
	fixture.settle(t, timeRange)
	const requested = 1 << 19
	// An entry of the table holds at least the header of its string.
	const entryBytes = 16
	spanIDs := make([]string, requested)
	spanIDs[0] = "first"
	for i := 1; i < requested; i++ {
		spanIDs[i] = fmt.Sprintf("absent-%d", i)
	}
	q := orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}

	t.Run("a lease without room for the table refuses it", func(t *testing.T) {
		lease := &countingLease{limit: 1 << 20}
		ctx := query.WithBudgetLease(context.Background(), lease)
		source, release := openCandidateSource(ctx, t, fixture, q, 0, 1)
		defer release()
		_, found, err := qualification(t, source, spanIDs, nil)(ctx)
		require.ErrorContains(t, err, "over the limit")
		require.False(t, found)
		require.Zero(t, lease.Used())
	})
	t.Run("the table is charged while it is live and released at the end", func(t *testing.T) {
		lease := &countingLease{limit: 1 << 30}
		ctx := query.WithBudgetLease(context.Background(), lease)
		source, release := openCandidateSource(ctx, t, fixture, q, 0, 1)
		defer release()
		before := heapAfterLookup()
		next := qualification(t, source, spanIDs, nil)
		_, found, err := next(ctx)
		require.NoError(t, err)
		require.True(t, found)
		require.GreaterOrEqual(t, lease.Used(), uint64(requested*entryBytes))
		require.Empty(t, drainQualified(ctx, t, next))
		require.Zero(t, lease.Used())
		require.Less(t, heapAfterLookup()-before, int64(requested*entryBytes/2), "the table outlives the qualification")
		runtime.KeepAlive(next)
		runtime.KeepAlive(spanIDs)
	})
	t.Run("a release before the end gives the table up", func(t *testing.T) {
		lease := &countingLease{limit: 1 << 30}
		ctx := query.WithBudgetLease(context.Background(), lease)
		source, release := openCandidateSource(ctx, t, fixture, q, 0, 1)
		defer release()
		_, found, err := qualification(t, source, spanIDs, nil)(ctx)
		require.NoError(t, err)
		require.True(t, found)
		release()
		require.Zero(t, lease.Used())
	})
}
