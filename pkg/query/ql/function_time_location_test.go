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
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

package ql

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

func countingTimeRegistry() (*FunctionRegistry, *int) {
	loads := 0
	registry := builtinFunctions(func(name string) (*time.Location, error) {
		loads++
		return time.LoadLocation(name)
	})
	return &registry, &loads
}

func TestTimeLocationParallelReuse(t *testing.T) {
	src, _ := rawFixture()
	ts := &Expression{Op: "column", Source: src.schema.Columns[0]}
	for _, tc := range []struct {
		call  *Expression
		name  string
		count int
	}{
		{callExpr("DATE_TRUNC", callText("minute"), ts), "omitted", 0},
		{callExpr("TZ", ts, callText("UTC")), "utc", 0},
		{callExpr("DATE_PART", callText("epoch"), ts, callNull()), "null", 0},
		{callExpr("DATE_PART", callText("epoch"), ts, callText("Asia/Shanghai")), "epoch", 1},
		{callExpr("DATE_TRUNC", callText("week"), ts, callText("America/New_York")), "trunc", 1},
		{callExpr("TZ", ts, callText("Asia/Kolkata")), "display", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			registry, loads := countingTimeRegistry()
			resolved, err := ResolveExpressionWithRegistry(tc.call, registry)
			require.NoError(t, err)
			require.Nil(t, tc.call.location)
			require.Equal(t, tc.count, *loads)
			again, err := ResolveExpressionWithRegistry(resolved, registry)
			require.NoError(t, err)
			require.Equal(t, resolved, again)
			require.Same(t, resolved.location, again.location)
			require.NotSame(t, resolved.Args[0], again.Args[0])
			require.Equal(t, tc.count, *loads)
			source, _ := rawFixture()
			source.batches = append(source.batches, source.batches[0])
			ctx, op := startCallOperator(t, source, registry, callPlan(again))
			require.Equal(t, tc.count, *loads)
			for range 2 {
				batch, pullErr := op.NextBatch(ctx)
				require.NoError(t, pullErr)
				require.NotNil(t, batch)
				require.Equal(t, tc.count, *loads)
			}
			other, err := ResolveExpressionWithRegistry(tc.call, registry)
			require.NoError(t, err)
			require.Equal(t, 2*tc.count, *loads)
			if tc.count != 0 {
				require.NotSame(t, resolved.location, other.location)
			}
		})
	}
}

func TestTimeLocationRevalidatesChangedZone(t *testing.T) {
	registry, loads := countingTimeRegistry()
	original, err := ResolveExpressionWithRegistry(callExpr("TZ", timeLiteral(0), callText("Asia/Kolkata")), registry)
	require.NoError(t, err)
	require.Equal(t, 1, *loads)
	for _, zone := range []string{"Asia/Shanghai", "UTC", "Invalid/Zone"} {
		next := *original
		next.Args = []*Expression{original.Args[0], callText(zone)}
		bound, bindErr := ResolveExpressionWithRegistry(&next, registry)
		if zone == "Invalid/Zone" {
			require.ErrorIs(t, bindErr, ErrInvalidExpression)
			continue
		}
		require.NoError(t, bindErr)
		require.Equal(t, zone, bound.timeLocation().String())
		require.Equal(t, "Asia/Kolkata", original.timeLocation().String())
	}
	require.Equal(t, 3, *loads)
}

func TestTimeKernelAllocations(t *testing.T) {
	for _, tc := range []struct{ name, option string }{
		{"DATE_TRUNC", "second"},
		{"DATE_TRUNC", "minute"},
		{"DATE_TRUNC", "hour"},
		{"DATE_TRUNC", "day"},
		{"DATE_TRUNC", "week"},
		{"DATE_TRUNC", "month"},
		{"DATE_TRUNC", "year"},
		{"DATE_PART", "year"},
		{"DATE_PART", "quarter"},
		{"DATE_PART", "month"},
		{"DATE_PART", "day"},
		{"DATE_PART", "doy"},
		{"DATE_PART", "dow"},
		{"DATE_PART", "minute"},
		{"DATE_PART", "second"},
		{"DATE_PART", "epoch"},
		{"DATE_PART", "week"},
		{"DATE_PART", "hour"},
		{"DATE_PART", "millisecond"},
	} {
		t.Run(tc.name+"/"+tc.option, func(t *testing.T) {
			expr, err := ResolveExpression(callExpr(FunctionID(tc.name), callText(tc.option), timeLiteral(0), callText("America/New_York")))
			require.NoError(t, err)
			kernel, err := DefaultFunctionRegistry().lookup(tc.name).NewKernel(expr)
			require.NoError(t, err)
			input := &expressionVector{ints: []int64{instantNanos(t, "2024-11-03T06:30:00Z")}}
			row := FunctionRow{node: &expressionNode{inputs: []*expressionVector{nil, input, nil}, value: expressionVector{ints: make([]int64, 1)}}}
			ctx := t.Context()
			allocs := testing.AllocsPerRun(1000, func() {
				if callErr := kernel(ctx, row); callErr != nil {
					t.Fatal(callErr)
				}
			})
			require.Zero(t, allocs)
		})
	}
}

func TestTimeZoneBudget(t *testing.T) {
	src, _ := rawFixture()
	ts := &Expression{Op: "column", Source: src.schema.Columns[0]}
	plan := callPlan(callExpr("TZ", ts, callText("UTC")))
	ctx, op := startCallOperator(t, src, nil, plan)
	tracker := vectorized.QueryMemoryTracker(ctx, 0)
	_, err := op.NextBatch(ctx)
	require.NoError(t, err)
	peak := tracker.Used()
	out, err := op.NextBatch(ctx)
	require.NoError(t, err)
	require.Nil(t, out)
	require.EqualValues(t, 4*35, peak-tracker.Used())
	small := vectorized.WithQueryMemoryTracker(t.Context(), peak-1)
	second, _ := rawFixture()
	limited, err := WrapExpressionsWithRegistry(small, second, plan, nil)
	require.NoError(t, err)
	_, err = limited.NextBatch(small)
	require.ErrorIs(t, err, vectorized.ErrMemoryBudgetExceeded)
	checkCallClosed(small, t, second, limited)
}

func BenchmarkTimeLocation(b *testing.B) {
	batch := timeBenchBatch(1024, false)
	ts := &Expression{Op: "column", Source: batch.Schema.Columns[0]}
	expr := callExpr("DATE_PART", callText("hour"), ts, callText("America/New_York"))
	b.Run("bind", func(b *testing.B) {
		registry, loads := countingTimeRegistry()
		benchmarkTimeResolution(b, registry, expr, loads, 1)
	})
	b.Run("re_resolve", func(b *testing.B) {
		registry, loads := countingTimeRegistry()
		resolved, err := ResolveExpressionWithRegistry(expr, registry)
		require.NoError(b, err)
		require.Equal(b, 1, *loads)
		benchmarkTimeResolution(b, registry, resolved, loads, 0)
	})
	b.Run("next_batch", func(b *testing.B) {
		registry, loads := countingTimeRegistry()
		resolved, err := ResolveExpressionWithRegistry(expr, registry)
		require.NoError(b, err)
		ctx := vectorized.WithQueryMemoryTracker(b.Context(), 1<<20)
		op, err := WrapExpressionsWithRegistry(ctx, &expressionBenchSource{batch: batch}, callPlan(resolved), registry)
		require.NoError(b, err)
		b.Cleanup(func() { require.NoError(b, op.Close()) })
		require.NoError(b, op.Init(ctx))
		out, err := op.NextBatch(ctx)
		require.NoError(b, err)
		require.EqualValues(b, 0, out.Columns[0].(*vectorized.TypedColumn[int64]).Data()[0])
		require.Equal(b, 1, *loads)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err = op.NextBatch(ctx); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		require.Equal(b, 1, *loads)
		b.ReportMetric(float64(*loads-1)/float64(b.N), "loads/op")
		reportExpressionRows(b, batch.ActiveLen())
	})
}

func benchmarkTimeResolution(b *testing.B, registry *FunctionRegistry, expr *Expression, loads *int, want int) {
	before := *loads
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := ResolveExpressionWithRegistry(expr, registry); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	require.Equal(b, want*b.N, *loads-before)
	b.ReportMetric(float64(*loads-before)/float64(b.N), "loads/op")
}
