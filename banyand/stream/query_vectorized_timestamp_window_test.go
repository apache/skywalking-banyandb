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
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/pool"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// Overlapping parts have equal timestamps but distinct payloads. A bounded
// materialization window must copy each payload to its selected output position,
// including when the time range starts inside a decoded block.
func TestTimestampWindowOverlappingPayloads(t *testing.T) {
	const parts, rows, payloadBytes = 4, 3000, 128
	fixture := buildOrderedBenchFixture(t, orderedBenchFixtureSpec{
		name: "benchmark", segments: 1, partsPerSeg: parts, seriesCount: 1,
		seriesPerPBM: 1, blocksPerSeries: 1, rowsPerBlock: rows, payloadBytes: payloadBytes, isolatedMemParts: true,
	})
	type expectedRow struct {
		payload string
		ts      int64
	}
	expected := make(map[string]expectedRow)
	start := fixture.tr.Start.Add(2500 * time.Millisecond)
	end := fixture.tr.End.Add(-2500 * time.Millisecond)
	for part := range parts {
		for row := range rows {
			ts := fixture.tr.Start.Add(time.Duration(part*2000+row) * time.Millisecond)
			if ts.Before(start) || ts.After(end) {
				continue
			}
			id := convert.HashStr(fmt.Sprintf("benchmark-0-%d-0-0-%d", part, row))
			rank := fmt.Sprintf("%06d", ((part*rows+row)*7919)%(parts*rows))
			expected[hex.EncodeToString(convert.Uint64ToBytes(id))] = expectedRow{
				ts: ts.UnixNano(), payload: rank + strings.Repeat("V", payloadBytes-len(rank)),
			}
		}
	}
	for _, direction := range []modelv1.Sort{modelv1.Sort_SORT_ASC, modelv1.Sort_SORT_DESC} {
		t.Run(direction.String(), func(t *testing.T) {
			ctx, lease, base, release := admitCappedBudgetLease(t, 4<<20)
			defer release()
			refs := pool.AllRefsCount()["stream-blockCursor"]
			tr := timestamp.NewInclusiveTimeRange(start, end)
			request := budgetQuery(tr, fixture.entities, &index.OrderBy{Sort: direction})
			request.MaxElementSize = fixture.totalRows
			source, err := fixture.s.queryVectorized(ctx, request)
			require.NoError(t, err)
			defer source.Release()
			seen := make(map[string]bool)
			var prior int64
			for {
				batch, pullErr := source.NextBatch(ctx)
				require.NoError(t, pullErr)
				if batch == nil {
					break
				}
				elements, decodeErr := BuildElementsFromBatches([]*vectorized.RecordBatch{batch}, request.TagProjection)
				require.NoError(t, decodeErr)
				for _, element := range elements {
					want, exists := expected[element.ElementId]
					require.True(t, exists, "unexpected element %s", element.ElementId)
					require.False(t, seen[element.ElementId], "duplicate element %s", element.ElementId)
					seen[element.ElementId] = true
					actualTS := element.Timestamp.AsTime().UnixNano()
					require.Equal(t, want.ts, actualTS)
					require.Equal(t, want.payload, element.TagFamilies[0].Tags[1].GetValue().GetStr().GetValue())
					if prior != 0 {
						if direction == modelv1.Sort_SORT_ASC {
							require.GreaterOrEqual(t, actualTS, prior)
						} else {
							require.LessOrEqual(t, actualTS, prior)
						}
					}
					prior = actualTS
				}
				batch.ReleaseOwners()
			}
			require.Len(t, seen, len(expected))
			source.Release()
			require.Equal(t, base+lease.lookup.Load(), lease.Used())
			require.Equal(t, refs, pool.AllRefsCount()["stream-blockCursor"])
		})
	}
}

func TestTimestampWindowLimitAndCancellation(t *testing.T) {
	fixture := buildOrderedBenchFixture(t, orderedBenchFixtureSpec{
		name: "benchmark", segments: 1, partsPerSeg: 4, seriesCount: 1,
		seriesPerPBM: 1, blocksPerSeries: 1, rowsPerBlock: 3000, payloadBytes: 128, isolatedMemParts: true,
	})
	for _, direction := range []modelv1.Sort{modelv1.Sort_SORT_ASC, modelv1.Sort_SORT_DESC} {
		for _, cancelAfterFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/cancel=%t", direction, cancelAfterFirst), func(t *testing.T) {
				admitted, lease, base, release := admitCappedBudgetLease(t, 4<<20)
				defer release()
				ctx, cancel := context.WithCancel(admitted)
				defer cancel()
				refs := pool.AllRefsCount()["stream-blockCursor"]
				request := budgetQuery(fixture.tr, fixture.entities, &index.OrderBy{Sort: direction})
				request.MaxElementSize = fixture.totalRows
				source, err := fixture.s.queryVectorized(ctx, request)
				require.NoError(t, err)
				defer source.Release()
				if cancelAfterFirst {
					batch, pullErr := source.NextBatch(ctx)
					require.NoError(t, pullErr)
					require.NotNil(t, batch)
					// The emitted batch remains valid after cancellation releases source heads.
					cancel()
					next, nextErr := source.NextBatch(ctx)
					require.Nil(t, next)
					require.ErrorIs(t, nextErr, context.Canceled)
					source.Release()
					elements, decodeErr := BuildElementsFromBatches([]*vectorized.RecordBatch{batch}, request.TagProjection)
					require.NoError(t, decodeErr)
					require.Len(t, elements, batch.Len)
					batch.ReleaseOwners()
				} else {
					pipeline, pipelineErr := vstream.BuildOrderedStreamPipeline(&testVecSource{src: source, schema: source.Schema()}, source.Schema(), 0, 17, false)
					require.NoError(t, pipelineErr)
					require.NoError(t, pipeline.Init(ctx))
					count := 0
					for {
						batch, pullErr := pipeline.Next(ctx)
						require.NoError(t, pullErr)
						if batch == nil {
							break
						}
						count += batch.ActiveLen()
						batch.ReleaseOwners()
					}
					require.Equal(t, 17, count)
					require.NoError(t, pipeline.Close())
				}
				source.Release()
				require.Equal(t, base+lease.lookup.Load(), lease.Used())
				require.Equal(t, refs, pool.AllRefsCount()["stream-blockCursor"])
				require.Zero(t, vectorized.OutstandingOwnerPins())
			})
		}
	}
}

// Equal IDs and timestamps still identify separate physical occurrences at the
// source layer. Payload copying must use row ordinals rather than an ID lookup.
func TestTimestampWindowRepeatedIDAndTimestamp(t *testing.T) {
	for _, asc := range []bool{true, false} {
		t.Run(fmt.Sprintf("ascending=%t", asc), func(t *testing.T) {
			ctx, lease, base, release := admitCappedBudgetLease(t, 128<<10)
			defer release()
			scan := newTimestampMemoryScan(t, lease, "first", "second", "third")
			scan.asc, scan.active.asc = asc, asc
			cursor := scan.active.cursors[0].held.bc
			cursor.timestamps = []int64{123, 123, 123}
			cursor.elementIDs = []uint64{77, 77, 77}
			if !asc {
				cursor.idx = 2
			}
			batch, err := scan.NextBatch(ctx)
			require.NoError(t, err)
			require.NotNil(t, batch)
			scan.Release()
			values := batch.Columns[3].(*vectorized.TypedColumn[*modelv1.TagValue]).Data()
			expected := []string{"first", "second", "third"}
			if !asc {
				expected = []string{"third", "second", "first"}
			}
			require.Len(t, values, len(expected))
			for i, value := range values {
				require.Equal(t, expected[i], value.GetStr().GetValue())
			}
			batch.ReleaseOwners()
			require.Equal(t, base, lease.Used())
		})
	}
}
