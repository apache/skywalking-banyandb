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
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

type timeRankRow struct {
	key   string
	ts    int64
	sid   uint64
	value int64
}

// timeRankOutput aggregates the rows in batches of 7 and returns the groups in the order they are emitted.
func timeRankOutput(t *testing.T, mode AggMode, rows []timeRankRow, keysPerSeries, rankByTime bool) []string {
	t.Helper()
	schema := vectorized.NewBatchSchema([]vectorized.ColumnDef{
		{Role: vectorized.RoleTimestamp, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleSeriesID, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleTag, TagFamily: "default", Name: "svc", Type: vectorized.ColumnTypeString},
		{Role: vectorized.RoleField, Name: "value", Type: vectorized.ColumnTypeInt64},
	})
	agg := NewBatchAggregation(schema, []int{2}, []AggSpec{{Func: AggSum, InputCol: 3, Output: "value"}}, mode, 5, vectorized.NewMemoryTracker(1<<30), 1)
	agg.SetAllKeysIndexResolved(keysPerSeries)
	if rankByTime {
		agg.RankByTime()
	}
	ctx := context.Background()
	require.NoError(t, agg.Init(ctx))
	defer agg.Close()
	for chunk := range slices.Chunk(rows, 7) {
		batch := vectorized.NewRecordBatch(schema, len(chunk))
		for _, row := range chunk {
			batch.Columns[0].(*vectorized.TypedColumn[int64]).Append(row.ts)
			batch.Columns[1].(*vectorized.TypedColumn[int64]).Append(int64(row.sid))
			batch.Columns[2].(*vectorized.TypedColumn[string]).Append(row.key)
			batch.Columns[3].(*vectorized.TypedColumn[int64]).Append(row.value)
		}
		batch.Len = len(chunk)
		require.NoError(t, agg.Consume(ctx, batch))
	}
	require.NoError(t, agg.Finalize(ctx))
	var out []string
	for {
		batch, err := agg.NextBatch(ctx)
		require.NoError(t, err)
		if batch == nil {
			return out
		}
		svc, _ := batch.Schema.TagIndex("default", "svc")
		value, _ := batch.Schema.FieldIndex("value")
		for i := range batch.Len {
			out = append(out, fmt.Sprintf("%s=%d", batch.Columns[svc].(*vectorized.TypedColumn[string]).Data()[i],
				batch.Columns[value].(*vectorized.TypedColumn[int64]).Data()[i]))
		}
	}
}

// TestRankByTimeMatchesATimeOrderedScan scans the same rows in time order and series by series.
func TestRankByTimeMatchesATimeOrderedScan(t *testing.T) {
	for _, mode := range []AggMode{AggModeAll, AggModeMap} {
		for _, keysPerSeries := range []bool{true, false} {
			t.Run(fmt.Sprintf("mode=%d/keysPerSeries=%v", mode, keysPerSeries), func(t *testing.T) {
				rng := rand.New(rand.NewSource(1)) //nolint:gosec // a fixed sequence for the test
				var rows []timeRankRow
				for range 40 {
					// Half of the ids are above the largest int64.
					sid, key := rng.Uint64(), rng.Intn(15)
					for ts := range int64(12) {
						if rng.Intn(3) > 0 {
							continue
						}
						if !keysPerSeries {
							key = rng.Intn(15)
						}
						rows = append(rows, timeRankRow{key: fmt.Sprintf("svc-%d", key), ts: ts - 6, sid: sid, value: rng.Int63n(100)})
					}
				}
				byTime := slices.Clone(rows)
				slices.SortFunc(byTime, func(a, b timeRankRow) int { return cmp.Or(cmp.Compare(a.ts, b.ts), cmp.Compare(a.sid, b.sid)) })
				want := timeRankOutput(t, mode, byTime, keysPerSeries, false)
				require.NotEqual(t, want, timeRankOutput(t, mode, rows, keysPerSeries, false), "the order of the scan must matter")
				require.Equal(t, want, timeRankOutput(t, mode, rows, keysPerSeries, true))
			})
		}
	}
}

// TestRankByTimeTakesTheEarliestRow covers rows that lead their group without being the first the scan gives.
func TestRankByTimeTakesTheEarliestRow(t *testing.T) {
	schema := vectorized.NewBatchSchema([]vectorized.ColumnDef{
		{Role: vectorized.RoleTimestamp, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleSeriesID, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleTag, TagFamily: "default", Name: "code", Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleField, Name: "value", Type: vectorized.ColumnTypeInt64},
	})
	// batch holds one row per timestamp, each of another series.
	batch := func(code vectorized.Column, firstSeries int64, timestamps ...int64) *vectorized.RecordBatch {
		b := vectorized.NewRecordBatch(schema, len(timestamps))
		b.Columns[2] = code
		b.Hints.SeriesKnown = true
		for i, ts := range timestamps {
			b.Columns[0].(*vectorized.TypedColumn[int64]).Append(ts)
			b.Columns[1].(*vectorized.TypedColumn[int64]).Append(firstSeries + int64(i))
			b.Columns[3].(*vectorized.TypedColumn[int64]).Append(1)
			b.Hints.SeriesEnds = append(b.Hints.SeriesEnds, i+1)
		}
		b.Len = len(timestamps)
		return b
	}
	codes := func(batches ...*vectorized.RecordBatch) []string {
		agg := NewBatchAggregation(schema, []int{2}, []AggSpec{{Func: AggSum, InputCol: 3, Output: "value"}}, AggModeAll, 5, nil, 0)
		agg.RankByTime()
		require.NoError(t, agg.Init(context.Background()))
		defer agg.Close()
		for _, b := range batches {
			require.NoError(t, agg.Consume(context.Background(), b))
		}
		require.NoError(t, agg.Finalize(context.Background()))
		out, err := agg.NextBatch(context.Background())
		require.NoError(t, err)
		idx, _ := out.Schema.TagIndex("default", "code")
		var got []string
		for i := range out.Len {
			if out.Columns[idx].IsNull(i) {
				got = append(got, "null")
				continue
			}
			got = append(got, fmt.Sprint(out.Columns[idx].(*vectorized.TypedColumn[int64]).Data()[i]))
		}
		return got
	}

	t.Run("in a run of several series", func(t *testing.T) {
		require.Equal(t, []string{"1", "2"}, codes(batch(vectorized.NewConstInt64(1, 2), 1, 5, 1), batch(vectorized.NewConstInt64(2, 1), 3, 2)))
	})
	t.Run("in a batch that does not know its series", func(t *testing.T) {
		first, second := batch(vectorized.NewConstInt64(1, 2), 1, 5, 1), batch(vectorized.NewConstInt64(2, 1), 3, 2)
		first.Hints, second.Hints = vectorized.BatchHints{}, vectorized.BatchHints{}
		require.Equal(t, []string{"1", "2"}, codes(first, second))
	})
	t.Run("null and zero share a group", func(t *testing.T) {
		nullThenZero := vectorized.NewColumnForType(vectorized.ColumnTypeInt64, 2).(*vectorized.TypedColumn[int64])
		nullThenZero.AppendNull()
		nullThenZero.Append(0)
		require.Equal(t, []string{"0"}, codes(batch(nullThenZero, 1, 10, 5)))
	})
}
