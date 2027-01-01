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

package bydbql_test

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/bydbql"
	"github.com/apache/skywalking-banyandb/pkg/query/ql"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

func TestMeasureMathAcrossScopes(t *testing.T) {
	execution := typedExecution(t, "SELECT CEILING(f) AS bucket, ROUND(AVG(ABS(v - 3)), 2) AS score FROM g.m "+
		"WHERE SQRT(ABS(v)) >= 0 GROUP BY CEIL(f) HAVING POWER(SUM(ABS(v - 3)), 2) >= 4 ORDER BY FLOOR(score) DESC, bucket ASC")
	plan := execution.Plan
	require.ElementsMatch(t, []string{"f", "v"}, execution.Request.FieldProjection.Names)
	require.NotNil(t, plan.Filter)
	require.Nil(t, plan.NativeAggregate)
	require.Len(t, plan.Aggregate.GroupBy, 1)
	require.Equal(t, ql.FunctionID("CEIL"), plan.Aggregate.GroupExpressions.Outputs[0].Expr.Function)
	points := executeMeasureSort(t, plan)
	require.Len(t, points, 2)
	for i, want := range [][2]float64{{3, 3}, {1, 2}} {
		fields := points[i].Fields
		require.Len(t, fields, 2)
		require.Equal(t, "bucket", fields[0].Name)
		require.Equal(t, "score", fields[1].Name)
		require.Equal(t, want[0], fields[0].Value.GetFloat().Value)
		require.Equal(t, want[1], fields[1].Value.GetFloat().Value)
	}
}

func TestMeasureMathRecipeIdentity(t *testing.T) {
	group := typedExecution(t, "SELECT PoW(v, 2) AS squared FROM g.m GROUP BY POWER(v, 2), POW(v, 2)")
	require.Len(t, group.Plan.Aggregate.GroupExpressions.Outputs, 1)
	require.Equal(t, ql.FunctionID("POWER"), group.Plan.Aggregate.GroupExpressions.Outputs[0].Expr.Function)

	sums := typedExecution(t, "SELECT SUM(CEILING(f)) AS a, SUM(ceil(f)) AS b FROM g.m")
	require.Len(t, sums.Plan.Aggregate.Calls, 1)
	require.Len(t, sums.Plan.Aggregate.GroupExpressions.Outputs, 1)

	sorted := typedExecution(t, "SELECT DISTINCT CEILING(f) AS result FROM g.m ORDER BY CEIL(f)")
	require.Len(t, sorted.Plan.Expressions.Outputs, 1)
	require.Equal(t, "result", sorted.Plan.Sort.Keys[0].Expr.Source.Name)

	ordinal := typedExecution(t, "SELECT ROUND(f, ?) AS k FROM g.m GROUP BY 1", intParam(1))
	require.Len(t, ordinal.Plan.Aggregate.GroupExpressions.Outputs, 1)
	for _, query := range []string{
		"SELECT ROUND(f, ?) AS k FROM g.m GROUP BY ROUND(f, ?)",
		"SELECT DISTINCT CEIL(v) AS k FROM g.m ORDER BY CEIL(f)",
		"SELECT SUM(v) AS total FROM g.m HAVING ABS(total) > 0",
	} {
		ps, err := bydbql.Prepare(query)
		require.NoError(t, err)
		_, err = typedTransformer().CompileMeasure(t.Context(), ps)
		require.ErrorIs(t, err, bydbql.ErrInvalidMeasureQuery, query)
	}
}

func TestMeasureMathNativeEligibility(t *testing.T) {
	const where = " FROM g.m WHERE host = 'a' AND time >= '1970-01-01T00:00:00Z' AND time < '1970-01-01T00:00:06Z'"
	schema := nativeAggregateSchema()
	native := nativeAggregateExecution(t, "SELECT ABS(SUM(f)) AS total"+where, schema)
	require.NotNil(t, native.Plan.NativeAggregate)
	local := nativeAggregateExecution(t, "SELECT SUM(ABS(f)) AS total"+where, schema)
	require.Nil(t, local.Plan.NativeAggregate)
	filtered := nativeAggregateExecution(t, "SELECT COUNT(v) AS n"+where+" AND ABS(v) > 0", schema)
	require.Nil(t, filtered.Plan.NativeAggregate)
	require.NotNil(t, filtered.Plan.Filter)
	require.NotNil(t, filtered.Request.Criteria)
	require.Equal(t, []ql.MillisRange{{Begin: 0, End: 6000}}, filtered.Plan.Ranges)
	require.False(t, filtered.Plan.CanScanSeries())
}

func TestMeasureMathBindBeforeEmptyScan(t *testing.T) {
	const empty = " FROM g.m WHERE time >= '1970-01-01T00:00:05Z' AND time < '1970-01-01T00:00:01Z'"
	for _, expr := range []string{
		"ABS()", "POWER(v)", "POW(v, 1, 2)", "SQRT(host)", "POWER(NULL, host)", "ROUND(NULL, f)",
		"ROUND(v, -16)", "ROUND(NULL, +16)", "ROUND(f, -(+(-16)))", "ROUND(f, -(-9223372036854775808))",
		"CASE WHEN FALSE THEN ROUND(f, 16) ELSE 0 END",
	} {
		ps, err := bydbql.Prepare("SELECT " + expr + empty)
		require.NoError(t, err, expr)
		template, err := typedTransformer().CompileMeasure(t.Context(), ps)
		require.NoError(t, err, expr)
		_, err = template.BindParams(nil, time.Time{})
		require.ErrorIs(t, err, bydbql.ErrInvalidMeasureQuery, expr)
		require.ErrorIs(t, err, ql.ErrInvalidExpression, expr)
	}

	ps, err := bydbql.Prepare("SELECT ROUND(f, -(+?)) FROM g.m LIMIT 0")
	require.NoError(t, err)
	template, err := typedTransformer().CompileMeasure(t.Context(), ps)
	require.NoError(t, err)
	for _, digits := range []int64{-16, 16, math.MinInt64, math.MaxInt64} {
		_, err = template.BindParams([]*modelv1.TagValue{intParam(digits)}, time.Time{})
		require.ErrorIs(t, err, ql.ErrInvalidExpression, "digits=%d", digits)
	}
	for _, digits := range []*modelv1.TagValue{intParam(15), intParam(-15), nullParam()} {
		_, err = template.BindParams([]*modelv1.TagValue{digits}, time.Time{})
		require.NoError(t, err)
	}
}

func TestMeasureMathDeferredDigits(t *testing.T) {
	for _, digits := range []string{"8 + 8", "CAST('16' AS INT)", "CASE WHEN TRUE THEN 16 ELSE 1 END", "ABS(-16)", "v + 16"} {
		t.Run(digits, func(t *testing.T) {
			expr := "ROUND(f, " + digits + ")"
			guarded := typedExecution(t, "SELECT CASE WHEN FALSE THEN "+expr+" ELSE f END FROM g.m")
			require.Len(t, executeMeasureSort(t, guarded.Plan), 6)

			plan := typedExecution(t, "SELECT "+expr+" FROM g.m").Plan
			ctx := vectorized.WithQueryMemoryTracker(t.Context(), 1<<20)
			source := computedGroupFixture(plan.Slots)
			op, err := ql.WrapRaw(ctx, source, plan)
			require.NoError(t, err)
			require.NoError(t, op.Init(ctx))
			_, err = op.NextBatch(ctx)
			require.ErrorIs(t, err, ql.ErrInvalidExpression)
			require.NoError(t, op.Close())
			require.Equal(t, 1, source.closes)
			require.Zero(t, vectorized.QueryMemoryTracker(ctx, 0).Used())
		})
	}
}

func TestMeasureMathPerRowDigits(t *testing.T) {
	execution := typedExecution(t, "SELECT ROUND(f, v / 2) AS value FROM g.m ORDER BY time ASC")
	points := executeMeasureSort(t, execution.Plan)
	require.Len(t, points, 6)
	for i, want := range []float64{0, 0.8, 1.5, 0, 2.5, 0} {
		value := points[i].Fields[0].Value
		if i == 3 || i == 5 {
			require.NotNil(t, value.GetNull())
			continue
		}
		require.Equal(t, want, value.GetFloat().Value)
	}
}

func TestMeasureMathFloatKeys(t *testing.T) {
	const key = "SQRT(CASE WHEN v = 0 THEN -0.0 WHEN v = 2 THEN 0.0 ELSE -1.0 END)"
	for _, query := range []string{
		"SELECT DISTINCT " + key + " AS k FROM g.m ORDER BY k",
		"SELECT " + key + " AS k FROM g.m GROUP BY 1 ORDER BY k",
	} {
		points := executeMeasureSort(t, typedExecution(t, query).Plan)
		require.Len(t, points, 2)
		require.Zero(t, points[0].Fields[0].Value.GetFloat().Value)
		require.True(t, math.IsNaN(points[1].Fields[0].Value.GetFloat().Value))
	}
}

func TestMeasureMathParallelBinding(t *testing.T) {
	ps, err := bydbql.Prepare("SELECT ROUND(CAST(? AS DOUBLE), ?) AS result FROM g.m")
	require.NoError(t, err)
	template, err := typedTransformer().CompileMeasure(t.Context(), ps)
	require.NoError(t, err)
	syntaxSize, templateSize := ps.EstimatedSize(), template.EstimatedSize()
	t.Cleanup(func() {
		require.Equal(t, syntaxSize, ps.EstimatedSize())
		require.Equal(t, templateSize, template.EstimatedSize())
	})
	for i := range 16 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			input := strParam("1.005")
			_, bindErr := template.BindParams([]*modelv1.TagValue{input, intParam(16)}, time.Time{})
			require.ErrorIs(t, bindErr, ql.ErrInvalidExpression)
			digits := int64(i % 4)
			execution, bindErr := template.BindParams([]*modelv1.TagValue{input, intParam(digits)}, time.Time{})
			require.NoError(t, bindErr)
			points := executeMeasureSort(t, execution.Plan)
			require.Len(t, points, 6)
			require.Equal(t, []float64{1, 1, 1.01, 1.005}[digits], points[0].Fields[0].Value.GetFloat().Value)
			execution.Plan.Expressions.Outputs[0].Expr.Args[1].Literal.Int64 = -1
		})
	}
}
