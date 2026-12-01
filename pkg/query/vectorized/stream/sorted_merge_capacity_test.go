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

package stream

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// capacityMergeLease bounds the same live charges the counting lease records.
type capacityMergeLease struct {
	countingLease
}

func (l *capacityMergeLease) Charge(bytes uint64) error {
	if bytes > l.Limit()-l.Used() {
		return fmt.Errorf("query budget exhausted: held %d, requested %d, limit %d", l.Used(), bytes, l.Limit())
	}
	return l.countingLease.Charge(bytes)
}

func (*capacityMergeLease) Limit() uint64 { return 8 << 20 }

// A row-count threshold alone leaves 65 large rows held for LIMIT 33, which
// prevents the scan from loading its next block even though only 33 rows matter.
func TestSortedMergeLeavesHeadroomForNextDecodedBlock(t *testing.T) {
	const limit = 33
	lease := &capacityMergeLease{}
	ctx := query.WithBudgetLease(context.Background(), lease)
	schema := tsSchema()
	merge := NewSortedMergeWithCap(schema, true, 1024, limit)
	require.NoError(t, merge.Init(ctx))
	t.Cleanup(func() {
		require.NoError(t, merge.Close())
		require.Zero(t, lease.Used(), "all merge charges must be refunded")
	})

	nextID := 1
	consume := func(count int) {
		rows := make([]testRow, count)
		for i := range rows {
			rows[i] = testRow{ts: int64(nextID), elemID: uint64(nextID), tag: strings.Repeat("x", 64<<10)}
			nextID++
		}
		require.NoError(t, merge.Consume(ctx, buildBatch(schema, rows)))
	}
	for range 4 {
		consume(32)
	}

	// A block's decoded storage includes unprojected columns as well as its
	// projected payload. Its lease overlaps the merge's retained rows until the
	// scan returns a batch and releases the cursor.
	const decodedBlockBytes = 4 << 20
	require.NoError(t, lease.Charge(decodedBlockBytes), "the next storage block must fit beside retained top-N rows")
	lease.Refund(decodedBlockBytes)
	consume(48)
	require.NoError(t, merge.Finalize(ctx))

	timestamps, ids := drainMerge(t, merge)
	require.Len(t, timestamps, limit)
	require.Len(t, ids, limit)
	for i := range timestamps {
		require.Equal(t, int64(nextID-1-i), timestamps[i])
		require.Equal(t, int64(nextID-1-i), ids[i])
	}
	require.LessOrEqual(t, lease.peak.Load(), lease.Limit())
}

// Compaction must not reject a query whose existing batches fit: staging the
// surviving rows temporarily needs more headroom than keeping their references.
func TestSortedMergeKeepsBatchesWhenCompactionDoesNotFit(t *testing.T) {
	const limit = 20
	const baseline = 2 << 20
	lease := &capacityMergeLease{}
	require.NoError(t, lease.Charge(baseline))
	ctx := query.WithBudgetLease(context.Background(), lease)
	schema := tsSchema()
	merge := NewSortedMergeWithCap(schema, true, 1024, limit)
	require.NoError(t, merge.Init(ctx))
	t.Cleanup(func() {
		require.NoError(t, merge.Close())
		require.Equal(t, uint64(baseline), lease.Used(), "the merge must refund only its own charges")
		lease.Refund(baseline)
		require.Zero(t, lease.Used())
	})

	for batchIndex := range 2 {
		rows := make([]testRow, 16)
		for i := range rows {
			id := batchIndex*len(rows) + i + 1
			rows[i] = testRow{ts: int64(id), elemID: uint64(id), tag: strings.Repeat("x", 128<<10)}
		}
		require.NoError(t, merge.Consume(ctx, buildBatch(schema, rows)))
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, merge.Finalize(canceled), context.Canceled, "optional compaction must still honor cancellation")
	require.NoError(t, merge.Finalize(ctx))
	timestamps, ids := drainMerge(t, merge)
	require.Len(t, timestamps, limit)
	require.Len(t, ids, limit)
	for i := range timestamps {
		require.Equal(t, int64(32-i), timestamps[i])
		require.Equal(t, int64(32-i), ids[i])
	}
	require.LessOrEqual(t, lease.peak.Load(), lease.Limit())
}
