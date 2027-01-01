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
	"github.com/apache/skywalking-banyandb/pkg/query/ql/qltest"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

func callExecution(t *testing.T, query string, params ...*modelv1.TagValue) *bydbql.MeasureExecution {
	t.Helper()
	registry := qltest.Registry(t)
	transformer := bydbql.NewTransformerWithSource(nil, typedSource{schema: nativeAggregateSchema()}).WithFunctionRegistry(registry)
	ps, err := bydbql.Prepare(query)
	require.NoError(t, err)
	bound, err := ps.Bind(params)
	require.NoError(t, err)
	template, err := transformer.CompileMeasure(t.Context(), ps)
	require.NoError(t, err)
	execution, err := transformer.BindMeasure(template, bound, time.Unix(0, 0))
	require.NoError(t, err)
	require.Same(t, registry, execution.Plan.Functions)
	return execution
}

func TestMeasureCallExecutionAcrossScopes(t *testing.T) {
	execution := callExecution(t, "SELECT fn_alias(v) AS x, FN(SUM(FN(v))) AS total FROM g.m WHERE FN(v) > ? "+
		"GROUP BY FN(v) HAVING FN(SUM(FN_ALIAS(v))) > ? ORDER BY FN(total) DESC LIMIT ? OFFSET ?",
		intParam(0), intParam(2), intParam(1), intParam(1))
	plan := execution.Plan
	require.Equal(t, []string{"v"}, execution.Request.FieldProjection.Names)
	require.Equal(t, uint32(math.MaxUint32), execution.Request.Limit)
	require.Zero(t, execution.Request.Offset)
	require.NotNil(t, plan.Filter)
	require.Nil(t, plan.NativeAggregate)
	require.Len(t, plan.Aggregate.Calls, 1)
	require.Len(t, plan.Aggregate.GroupExpressions.Outputs, 2)
	require.Equal(t, ql.FunctionID("FN"), plan.Aggregate.GroupExpressions.Outputs[0].Expr.Function)
	points := executeMeasureSort(t, plan)
	require.Len(t, points, 1)
	require.Len(t, points[0].Fields, 2)
	require.EqualValues(t, 4, points[0].Fields[0].Value.GetInt().Value)
	require.EqualValues(t, 4, points[0].Fields[1].Value.GetInt().Value)
}

func TestMeasureCallRecipeIdentity(t *testing.T) {
	execution := callExecution(t, "SELECT SUM(FN_ALIAS(v)) AS a, SUM(fn(v)) AS b, COUNT(FN(v)) AS c FROM g.m")
	require.Len(t, execution.Plan.Aggregate.Calls, 2)
	require.Len(t, execution.Plan.Aggregate.GroupExpressions.Outputs, 2)

	execution = callExecution(t, "SELECT DISTINCT FN_ALIAS(v) AS result FROM g.m ORDER BY FN(v)")
	require.Len(t, execution.Plan.Expressions.Outputs, 1)
	require.Equal(t, "column", execution.Plan.Sort.Keys[0].Expr.Op)
	require.Equal(t, "result", execution.Plan.Sort.Keys[0].Expr.Source.Name)

	execution = callExecution(t, "SELECT FN(v + ?) AS result FROM g.m GROUP BY 1", intParam(1))
	require.Len(t, execution.Plan.Aggregate.GroupExpressions.Outputs, 1)
	execution = callExecution(t, "SELECT SUM(FN(v + ?)) AS a, SUM(FN(v + ?)) AS b FROM g.m", intParam(2), intParam(2))
	require.Len(t, execution.Plan.Aggregate.GroupExpressions.Outputs, 2)
}

func TestMeasureCallPlanningRestrictions(t *testing.T) {
	transformer := typedTransformer().WithFunctionRegistry(qltest.Registry(t))
	for _, query := range []string{
		"SELECT FN(v + ?) AS result FROM g.m GROUP BY FN(v + ?)",
		"SELECT DISTINCT FN(v) AS result FROM g.m ORDER BY FN(f)",
		"SELECT FN(v) AS result FROM g.m WHERE FN(result) > 0",
		"SELECT SUM(v) AS result FROM g.m HAVING FN(result) > 0",
	} {
		ps, err := bydbql.Prepare(query)
		require.NoError(t, err, query)
		_, err = transformer.CompileMeasure(t.Context(), ps)
		require.ErrorIs(t, err, bydbql.ErrInvalidMeasureQuery, query)
	}
}

func TestMeasureCallsRetainOnlyEligibleOptimizations(t *testing.T) {
	const where = " FROM g.m WHERE host = 'a' AND time >= '1970-01-01T00:00:00Z' AND time < '1970-01-01T00:00:06Z'"
	native := callExecution(t, "SELECT FN(SUM(f)) AS total"+where)
	require.NotNil(t, native.Plan.NativeAggregate)
	local := callExecution(t, "SELECT SUM(FN(f)) AS total"+where)
	require.Nil(t, local.Plan.NativeAggregate)
	filtered := callExecution(t, "SELECT COUNT(v) AS n"+where+" AND FN(v) > 0")
	require.Nil(t, filtered.Plan.NativeAggregate)
	require.NotNil(t, filtered.Plan.Filter)
	require.NotNil(t, filtered.Request.Criteria)
	require.Equal(t, []ql.MillisRange{{Begin: 0, End: 6000}}, filtered.Plan.Ranges)
	require.False(t, filtered.Plan.CanScanSeries())
	guarded := callExecution(t, "SELECT v FROM g.m WHERE FALSE AND FN(v) > 0")
	require.False(t, guarded.Plan.Empty)
}

func TestMeasureCallRegistryIsolation(t *testing.T) {
	ordinary := typedTransformer()
	injected := ordinary.WithFunctionRegistry(qltest.Registry(t))
	ps, err := bydbql.Prepare("SELECT FN_ALIAS(v) FROM g.m")
	require.NoError(t, err)
	template, err := injected.CompileMeasure(t.Context(), ps)
	require.NoError(t, err)
	_, err = template.BindParams(nil, time.Time{})
	require.ErrorIs(t, err, ql.ErrInvalidExpression)
	for _, transformer := range []*bydbql.Transformer{ordinary, injected.WithFunctionRegistry(nil)} {
		_, err = transformer.CompileMeasure(t.Context(), ps)
		require.ErrorIs(t, err, ql.ErrInvalidExpression)
	}
	for _, expr := range []string{"abs(v)", "CeIl(v)", "CEILING(v)", "FLOOR(f)", "ROUND(f, v)", "POWER(v, 2)", "PoW(v, f)", "SQRT(v)"} {
		query := "SELECT " + expr + " FROM g.m"
		registered, parseErr := bydbql.Prepare(query)
		require.NoError(t, parseErr)
		mathTemplate, compileErr := injected.WithFunctionRegistry(nil).CompileMeasure(t.Context(), registered)
		require.NoError(t, compileErr)
		_, err = mathTemplate.BindParams(nil, time.Time{})
		require.NoError(t, err)
		_, err = injected.CompileMeasure(t.Context(), registered)
		require.ErrorIs(t, err, ql.ErrInvalidExpression, expr)
		require.ErrorContains(t, err, "unknown function", expr)
	}
	for _, name := range []string{
		"DATE_TRUNC", "DATE_PART", "TZ", "FN",
	} {
		unregistered, parseErr := bydbql.Prepare("SELECT " + name + "(v) FROM g.m")
		require.NoError(t, parseErr)
		_, err = ordinary.CompileMeasure(t.Context(), unregistered)
		require.ErrorIs(t, err, ql.ErrInvalidExpression)
		require.ErrorContains(t, err, "unknown function")
	}
	builtin, err := bydbql.Prepare("SELECT LOWER(host) FROM g.m")
	require.NoError(t, err)
	_, err = injected.CompileMeasure(t.Context(), builtin)
	require.ErrorIs(t, err, ql.ErrInvalidExpression)
	_, err = injected.WithFunctionRegistry(nil).CompileMeasure(t.Context(), builtin)
	require.NoError(t, err)
}

func TestMeasureCallBindingBeforeEmptyScan(t *testing.T) {
	transformer := typedTransformer().WithFunctionRegistry(qltest.Registry(t))
	for _, expr := range []string{
		"FN()", "FN(1,2,3)", "FN(host)", "FN(v,host)", "FN(v,1)", "FN(v,'bad')",
		"CASE WHEN FALSE THEN FN(1,'bad') ELSE 1 END",
	} {
		ps, err := bydbql.Prepare("SELECT " + expr + " FROM g.m WHERE time >= '1970-01-01T00:00:05Z' AND time < '1970-01-01T00:00:01Z'")
		require.NoError(t, err)
		template, err := transformer.CompileMeasure(t.Context(), ps)
		require.NoError(t, err)
		bound, err := ps.Bind(nil)
		require.NoError(t, err)
		_, err = transformer.BindMeasure(template, bound, time.Time{})
		require.ErrorIs(t, err, bydbql.ErrInvalidMeasureQuery)
		require.ErrorIs(t, err, ql.ErrInvalidExpression)
	}
}

func TestMeasureCallTemplateParallelBinding(t *testing.T) {
	transformer := typedTransformer().WithFunctionRegistry(qltest.Registry(t))
	ps, err := bydbql.Prepare("SELECT FN_ALIAS(FN(?), ?) AS result FROM g.m")
	require.NoError(t, err)
	template, err := transformer.CompileMeasure(t.Context(), ps)
	require.NoError(t, err)
	syntaxSize, templateSize := ps.EstimatedSize(), template.EstimatedSize()
	simple, err := bydbql.Prepare("SELECT FN(?) AS result FROM g.m")
	require.NoError(t, err)
	short, err := transformer.CompileMeasure(t.Context(), simple)
	require.NoError(t, err)
	require.Greater(t, syntaxSize, simple.EstimatedSize())
	require.Greater(t, templateSize-syntaxSize, short.EstimatedSize()-simple.EstimatedSize())

	t.Cleanup(func() {
		require.Equal(t, syntaxSize, ps.EstimatedSize())
		require.Equal(t, templateSize, template.EstimatedSize())
	})
	for index := range 16 {
		t.Run(fmt.Sprint(index), func(t *testing.T) {
			t.Parallel()
			value := intParam(int64(index))
			bad, bindErr := ps.Bind([]*modelv1.TagValue{value, strParam("bad")})
			require.NoError(t, bindErr)
			_, bindErr = transformer.BindMeasure(template, bad, time.Time{})
			require.ErrorIs(t, bindErr, ql.ErrInvalidExpression)
			option := []string{"a", "b"}[index%2]
			bound, bindErr := ps.Bind([]*modelv1.TagValue{value, strParam(option)})
			require.NoError(t, bindErr)
			execution, bindErr := transformer.BindMeasure(template, bound, time.Time{})
			require.NoError(t, bindErr)
			root := execution.Plan.Expressions.Outputs[0].Expr
			require.Equal(t, ql.FunctionID("FN"), root.Function)
			require.EqualValues(t, index, root.Args[0].Args[0].Literal.Int64)
			require.Equal(t, option, root.Args[1].Literal.String)
			root.Args[0].Args[0].Literal.Int64 = -1
			root.Args[1].Literal.String = "changed"
		})
	}
}

func TestMeasureCallBoundConstantCounts(t *testing.T) {
	for _, tc := range []struct {
		expr   string
		params []*modelv1.TagValue
		want   uint64
	}{
		{"FN(?)", []*modelv1.TagValue{intParam(-5)}, 1},
		{"FN(-5)", nil, 2},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			plan := callExecution(t, "SELECT "+tc.expr+" FROM g.m", tc.params...).Plan
			input := computedGroupFixture(plan.Slots)
			source := &expressionContractSource{schema: input.schema, batches: []*vectorized.RecordBatch{input.batch, input.batch}}
			ctx := vectorized.WithQueryMemoryTracker(t.Context(), 1<<20)
			op, err := ql.WrapExpressionsWithRegistry(ctx, source, plan.Expressions, plan.Functions)
			require.NoError(t, err)
			require.NoError(t, op.Init(ctx))
			for range 2 {
				batch, pullErr := op.NextBatch(ctx)
				require.NoError(t, pullErr)
				require.EqualValues(t, -5, batch.Columns[0].(*vectorized.ConstColumn).Int64())
			}
			stats, ok := ql.ExpressionStatistics(op)
			require.True(t, ok)
			require.Equal(t, tc.want, stats.ScalarEvaluations)
			require.Zero(t, stats.FullColumnAllocations)
			require.NoError(t, op.Close())
			require.Zero(t, vectorized.QueryMemoryTracker(ctx, 0).Used())
		})
	}
}
