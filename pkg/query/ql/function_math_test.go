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
	"context"
	"errors"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

func mathDouble(value float64) *Expression {
	return &Expression{Op: "literal", Type: ExpressionFloat, Literal: ExpressionScalar{Float64: value}}
}

func requireMathDouble(t *testing.T, want, got float64) {
	t.Helper()
	if math.IsNaN(want) {
		require.True(t, math.IsNaN(got), "got %g, want NaN", got)
		return
	}
	require.Equal(t, math.Float64bits(want), math.Float64bits(got), "got %g, want %g", got, want)
}

func mathConstant(t *testing.T, expr *Expression, typ vectorized.ColumnType) *vectorized.ConstColumn {
	t.Helper()
	ctx, op := expressionFixture(t, expr, nil)
	out, err := op.NextBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, typ, out.Columns[0].Type())
	constant, ok := vectorized.AsConst(out.Columns[0])
	require.True(t, ok)
	return constant
}

func TestMathInvalidArguments(t *testing.T) {
	one := expressionInt(1)
	for _, name := range []FunctionID{"ABS", "CEIL", "CEILING", "FLOOR", "ROUND", "POWER", "POW", "SQRT"} {
		for _, args := range [][]*Expression{nil, {one, one, one}} {
			_, err := ResolveExpression(callExpr(name, args...))
			require.ErrorIs(t, err, ErrInvalidExpression, name)
		}
	}
	for _, expr := range []*Expression{
		callExpr("ABS", one, one), callExpr("CEIL", one, one), callExpr("FLOOR", one, one),
		callExpr("SQRT", one, one), callExpr("POWER", one), callExpr("POW", one),
		callExpr("POWER", callNull(), callText("3")), callExpr("ROUND", callNull(), mathDouble(2)),
	} {
		_, err := ResolveExpression(expr)
		require.ErrorIs(t, err, ErrInvalidExpression, expr.Function)
	}
	for _, typ := range []ExpressionType{
		ExpressionBool, ExpressionString, ExpressionTimestamp, ExpressionDecimal, ExpressionBytes, ExpressionIntArray, ExpressionStringArray,
	} {
		bad := &Expression{Op: "literal", Type: typ}
		for _, expr := range []*Expression{callExpr("ABS", bad), callExpr("ROUND", one, bad), callExpr("POWER", bad, one), callExpr("SQRT", bad)} {
			_, err := ResolveExpression(expr)
			require.ErrorIs(t, err, ErrInvalidExpression, expr.Function)
		}
	}
	_, err := ResolvePredicate(callExpr("ABS", one))
	require.ErrorIs(t, err, ErrInvalidExpression)
}

func TestMathNullInferenceAndPromotion(t *testing.T) {
	for _, name := range []FunctionID{"ABS", "CEIL", "CEILING", "FLOOR", "ROUND"} {
		require.True(t, mathConstant(t, callExpr(name, callNull()), vectorized.ColumnTypeInt64).IsNull(0))
		typed := &Expression{Op: "cast", Type: ExpressionFloat, Args: []*Expression{callNull()}}
		require.True(t, mathConstant(t, callExpr(name, typed), vectorized.ColumnTypeFloat64).IsNull(0))
	}
	for _, expr := range []*Expression{
		callExpr("SQRT", callNull()), callExpr("POWER", callNull(), expressionInt(0)),
		callExpr("POW", expressionInt(1), callNull()), callExpr("ROUND", mathDouble(1.25), callNull()),
	} {
		require.True(t, mathConstant(t, expr, vectorized.ColumnTypeFloat64).IsNull(0))
	}
	input := callExpr("pOw", expressionInt(2), callNull())
	first, err := ResolveExpression(input)
	require.NoError(t, err)
	require.Equal(t, FunctionID("POWER"), first.Function)
	require.Equal(t, "cast", first.Args[0].Op)
	require.Equal(t, ExpressionFloat, first.Args[0].Type)
	require.Equal(t, ExpressionFloat, first.Args[1].Type)
	require.True(t, first.Args[1].Literal.Null)
	again, err := ResolveExpression(first)
	require.NoError(t, err)
	require.Equal(t, first, again)
	require.Equal(t, ExpressionInt, input.Args[0].Type)
	require.Equal(t, ExpressionNull, input.Args[1].Type)
}

func TestMathIntegersStayExact(t *testing.T) {
	for _, value := range []int64{math.MinInt64, math.MinInt64 + 1, -1, 0, 1, 1<<53 + 1, math.MaxInt64} {
		for _, name := range []FunctionID{"CEIL", "CEILING", "FLOOR", "ROUND"} {
			out := mathConstant(t, callExpr(name, expressionInt(value)), vectorized.ColumnTypeInt64)
			require.Equal(t, value, out.Int64(), name)
		}
		if value != math.MinInt64 {
			out := mathConstant(t, callExpr("ABS", expressionInt(value)), vectorized.ColumnTypeInt64)
			require.Equal(t, max(value, -value), out.Int64())
		}
	}
}

func TestMathIntegerOverflow(t *testing.T) {
	for _, expr := range []*Expression{
		callExpr("ABS", expressionInt(math.MinInt64)),
		callExpr("ROUND", expressionInt(math.MinInt64), expressionInt(-1)),
		callExpr("ROUND", expressionInt(math.MaxInt64), expressionInt(-1)),
	} {
		src, _ := rawFixture()
		ctx, op := startCallOperator(t, src, nil, callPlan(expr))
		out, err := op.NextBatch(ctx)
		require.Nil(t, out)
		require.ErrorIs(t, err, ErrInvalidExpression)
		require.ErrorContains(t, err, "integer overflow")
		require.Equal(t, 1, src.closes)
		require.Zero(t, vectorized.QueryMemoryTracker(ctx, 0).Used())
	}
}

func TestMathUnaryDoubles(t *testing.T) {
	negZero := math.Copysign(0, -1)
	nan, inf := math.NaN(), math.Inf(1)
	for _, tc := range []struct {
		value, abs, ceil, floor, sqrt float64
	}{
		{negZero, 0, negZero, negZero, negZero},
		{0, 0, 0, 0, 0},
		{-1.25, 1.25, -1, -2, nan},
		{-0.1, 0.1, negZero, -1, nan},
		{0.25, 0.25, 1, 0, 0.5},
		{-math.SmallestNonzeroFloat64, math.SmallestNonzeroFloat64, negZero, -1, nan},
		{nan, nan, nan, nan, nan},
		{inf, inf, inf, inf, inf},
		{-inf, inf, -inf, -inf, nan},
	} {
		for name, want := range map[FunctionID]float64{"ABS": tc.abs, "CEIL": tc.ceil, "CEILING": tc.ceil, "FLOOR": tc.floor, "SQRT": tc.sqrt} {
			got := mathConstant(t, callExpr(name, mathDouble(tc.value)), vectorized.ColumnTypeFloat64)
			requireMathDouble(t, want, got.Float64())
		}
	}
}

func TestMathPowerAndSqrt(t *testing.T) {
	i, f := expressionInt, mathDouble
	for _, tc := range []struct {
		expr *Expression
		want float64
	}{
		{callExpr("SQRT", i(4)), 2},
		{callExpr("SQRT", i(-1)), math.NaN()},
		{callExpr("POW", i(2), i(3)), 8},
		{callExpr("POWER", f(2), i(-3)), 0.125},
		{callExpr("POWER", i(-2), i(3)), -8},
		{callExpr("POWER", f(-2), f(2)), 4},
		{callExpr("POWER", i(0), i(0)), 1},
		{callExpr("POWER", i(-2), f(0.5)), math.NaN()},
		{callExpr("POWER", i(0), i(-1)), math.Inf(1)},
		{callExpr("POWER", i(2), i(1024)), math.Inf(1)},
		{callExpr("POWER", f(math.Copysign(0, -1)), i(-3)), math.Inf(-1)},
		{callExpr("POWER", f(math.NaN()), i(0)), 1},
	} {
		got := mathConstant(t, tc.expr, vectorized.ColumnTypeFloat64)
		requireMathDouble(t, tc.want, got.Float64())
	}
}

func TestMathShortCircuit(t *testing.T) {
	v := expressionValueColumn()
	fail := callExpr("ABS", expressionInt(math.MinInt64))
	badDigits := &Expression{Op: "+", Args: []*Expression{v, expressionInt(15)}}
	round := callExpr("ROUND", expressionInt(5), badDigits)
	zero := &Expression{Op: "=", Args: []*Expression{v, expressionInt(0)}}
	guarded := &Expression{Op: "case", Args: []*Expression{zero, round, v}}
	fallback := &Expression{Op: "coalesce", Args: []*Expression{v, fail}}
	src, _ := rawFixture()
	src.batches[0].Selection = []uint16{3, 0, 1}
	ctx, op := startCallOperator(t, src, nil, callPlan(guarded, fallback))
	out, err := op.NextBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, []uint16{3, 0, 1}, out.Selection)
	got := out.Columns[0].(*vectorized.TypedColumn[int64]).Data()
	require.Equal(t, []int64{3, 5, 1}, []int64{got[3], got[0], got[1]})
	require.Equal(t, int64(3), out.Columns[1].(*vectorized.TypedColumn[int64]).Data()[3])
	stats, _ := ExpressionStatistics(op)
	require.Zero(t, stats.ScalarEvaluations)
	for _, expr := range []*Expression{round, fallback} {
		ctx, op = expressionFixture(t, expr, nil)
		_, err = op.NextBatch(ctx)
		require.ErrorIs(t, err, ErrInvalidExpression)
	}
}

func TestMathBooleanGuards(t *testing.T) {
	nan := callExpr("SQRT", expressionInt(-1))
	compare := &Expression{Op: "=", Args: []*Expression{nan, nan}}
	fail := callExpr("ABS", expressionInt(math.MinInt64))
	positive := &Expression{Op: ">", Args: []*Expression{fail, expressionInt(0)}}
	always := &Expression{Op: "or", Args: []*Expression{compare, positive}}
	never := &Expression{Op: "and", Args: []*Expression{{Op: "not", Args: []*Expression{compare}}, positive}}
	require.EqualValues(t, 1, mathConstant(t, expressionBoolProjection(always), vectorized.ColumnTypeInt64).Int64())
	require.EqualValues(t, 0, mathConstant(t, expressionBoolProjection(never), vectorized.ColumnTypeInt64).Int64())
}

func TestMathParallelConstantEvaluation(t *testing.T) {
	// Share the expression tree and registry, but give each operator its own scalar cache.
	registry := DefaultFunctionRegistry()
	negative := &Expression{Op: "negate", Args: []*Expression{expressionInt(5)}}
	for _, tc := range []struct {
		expr  *Expression
		name  string
		count uint64
	}{
		{callExpr("ABS", expressionInt(-5)), "bound", 1},
		{callExpr("ABS", negative), "signed", 2},
		{callExpr("SQRT", expressionInt(25)), "promoted", 2},
	} {
		plan := callPlan(tc.expr)
		for range 2 {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				src, _ := rawFixture()
				src.batches = append(src.batches, src.batches[0])
				ctx, op := startCallOperator(t, src, registry, plan)
				for range 2 {
					out, err := op.NextBatch(ctx)
					require.NoError(t, err)
					result, ok := vectorized.AsConst(out.Columns[0])
					require.True(t, ok)
					if result.Type() == vectorized.ColumnTypeFloat64 {
						require.Equal(t, 5.0, result.Float64())
					} else {
						require.EqualValues(t, 5, result.Int64())
					}
					stats, _ := ExpressionStatistics(op)
					require.Equal(t, tc.count, stats.ScalarEvaluations)
					require.Zero(t, stats.FullColumnAllocations)
				}
			})
		}
	}
}

func TestMathConstantsAcrossBatches(t *testing.T) {
	src, _ := rawFixture()
	next, _ := rawFixture()
	src.batches[0].Columns[4] = vectorized.NewConstInt64(-5, 4)
	next.batches[0].Columns[4] = vectorized.NewConstInt64(-7, 4)
	src.batches = append(src.batches, next.batches[0])
	expr := callExpr("ROUND", mathDouble(1.005), expressionInt(2))
	ctx, op := startCallOperator(t, src, nil, callPlan(expr, callExpr("ABS", expressionValueColumn())))
	for _, want := range []int64{5, 7} {
		out, err := op.NextBatch(ctx)
		require.NoError(t, err)
		requireMathDouble(t, 1.01, out.Columns[0].(*vectorized.ConstColumn).Float64())
		require.Equal(t, want, out.Columns[1].(*vectorized.TypedColumn[int64]).Data()[1])
		stats, _ := ExpressionStatistics(op)
		require.EqualValues(t, 1, stats.ScalarEvaluations)
		require.EqualValues(t, 1, stats.FullColumnAllocations)
	}
}

func TestMathBudgetAndCancellation(t *testing.T) {
	plan := callPlan(callExpr("SQRT", expressionValueColumn()))
	ctx := vectorized.WithQueryMemoryTracker(t.Context(), 1<<20)
	tracker := vectorized.QueryMemoryTracker(ctx, 0)
	for _, want := range []error{vectorized.ErrMemoryBudgetExceeded, context.Canceled, nil} {
		src, _ := rawFixture()
		op, err := WrapExpressions(ctx, src, plan)
		require.NoError(t, err)
		require.NoError(t, op.Init(ctx))
		active, cancel := context.WithCancel(ctx)
		var held int64
		switch {
		case errors.Is(want, vectorized.ErrMemoryBudgetExceeded):
			held = tracker.Limit() - tracker.Used()
			require.NoError(t, tracker.Reserve(held))
		case errors.Is(want, context.Canceled):
			cancel()
		}
		out, pullErr := op.NextBatch(active)
		cancel()
		tracker.Release(held)
		require.ErrorIs(t, pullErr, want)
		if want == nil {
			require.NotNil(t, out)
		}
		checkCallClosed(ctx, t, src, op)
	}
}
