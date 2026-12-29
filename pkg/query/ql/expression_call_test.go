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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

func callExpr(id FunctionID, args ...*Expression) *Expression {
	return &Expression{Op: "call", Function: id, Args: args}
}

func callText(value string) *Expression {
	return &Expression{Op: "literal", Type: ExpressionString, Literal: ExpressionScalar{String: value}}
}

func callNull() *Expression { return &Expression{Op: "literal", Literal: ExpressionScalar{Null: true}} }

func TestCallResolve(t *testing.T) {
	registry := testCallRegistry(t)
	for _, expr := range []*Expression{
		callExpr("unknown"), callExpr("NUM"), callExpr("NUM", expressionInt(1), expressionInt(2)),
		callExpr("FN_OPTION", callNull(), callText("bad")), callExpr("FN_OPTION", expressionInt(1), expressionInt(16)),
		callExpr("FN_OPTION", callNull(), &Expression{Op: "negate", Args: []*Expression{expressionInt(16)}}),
		callExpr("FN_VARIADIC", expressionInt(2)), callExpr("FN_VARIADIC", callNull(), &Expression{Op: "literal", Type: ExpressionIntArray}),
		callExpr("FN_STATIC", expressionInt(1), callText("bad")),
	} {
		_, err := ResolveExpressionWithRegistry(expr, registry)
		require.ErrorIs(t, err, ErrInvalidExpression)
	}
	for _, typ := range []ExpressionType{ExpressionBool, ExpressionBytes, ExpressionTimestamp, ExpressionDecimal, ExpressionString, ExpressionStringArray} {
		_, err := ResolveExpressionWithRegistry(callExpr("NUM", &Expression{Op: "literal", Type: typ}), registry)
		require.ErrorIs(t, err, ErrInvalidExpression)
	}
	_, err := ResolvePredicateWithRegistry(callExpr("NUM", expressionInt(1)), registry)
	require.ErrorIs(t, err, ErrInvalidExpression)
	pred, err := ResolvePredicateWithRegistry(callExpr("FN_STATIC", expressionValueColumn(), callNull()), registry)
	require.NoError(t, err)
	require.Equal(t, ExpressionBool, pred.Type)
	require.True(t, pred.Args[1].Literal.Null)
	require.Equal(t, ExpressionString, pred.Args[1].Type)
	again, err := ResolvePredicateWithRegistry(pred, registry)
	require.NoError(t, err)
	require.Equal(t, pred, again)
}

func TestCallStaticArgumentShape(t *testing.T) {
	registry := testCallRegistry(t)
	for _, option := range []*Expression{
		{Op: "cast", Type: ExpressionString, Args: []*Expression{expressionInt(1)}},
		{Op: "column", Source: vectorized.ColumnDef{Type: vectorized.ColumnTypeString}},
	} {
		_, err := ResolveExpressionWithRegistry(callExpr("FN_STATIC", callNull(), option), registry)
		require.ErrorIs(t, err, ErrInvalidExpression)
		require.ErrorContains(t, err, "FN_STATIC argument 2 must be a literal or bound parameter")
	}
}

func TestCallResolveIdempotent(t *testing.T) {
	input := callExpr("num_alias", callNull())
	resolved, err := ResolveExpressionWithRegistry(input, testCallRegistry(t))
	require.NoError(t, err)
	require.Equal(t, ExpressionNull, input.Args[0].Type)
	require.Equal(t, FunctionID("num_alias"), input.Function)
	require.Equal(t, ExpressionInt, resolved.Type)
	require.True(t, resolved.Args[0].Literal.Null)
	require.Equal(t, FunctionID("NUM"), resolved.Function)
	d := testCallDescriptors()[0]
	d.Parameters[0].Type = ExpressionFloat
	r, err := NewFunctionRegistry(d)
	require.NoError(t, err)
	expr := callExpr("num_alias", expressionInt(1))
	first, err := ResolveExpressionWithRegistry(expr, r)
	require.NoError(t, err)
	require.Equal(t, ExpressionFloat, first.Type)
	require.Equal(t, "cast", first.Args[0].Op)
	again, err := ResolveExpressionWithRegistry(first, r)
	require.NoError(t, err)
	require.Equal(t, first, again)
	require.NotSame(t, first.Args[0], again.Args[0])
}

func callPlan(exprs ...*Expression) *ExpressionPlan {
	plan := &ExpressionPlan{}
	for _, expr := range exprs {
		plan.Outputs = append(plan.Outputs, ExpressionOutput{Expr: expr, Column: vectorized.ColumnDef{Role: vectorized.RoleField}})
	}
	return plan
}

func startCallOperator(t *testing.T, source *rawSource, registry *FunctionRegistry, plan *ExpressionPlan) (context.Context, vectorized.PullOperator) {
	t.Helper()
	ctx := vectorized.WithQueryMemoryTracker(t.Context(), 1<<20)
	op, err := WrapExpressionsWithRegistry(ctx, source, plan, registry)
	require.NoError(t, err)
	t.Cleanup(func() { checkCallClosed(ctx, t, source, op) })
	require.NoError(t, op.Init(ctx))
	return ctx, op
}

func checkCallClosed(ctx context.Context, t *testing.T, source *rawSource, op vectorized.PullOperator) {
	t.Helper()
	require.NoError(t, op.Close())
	require.NoError(t, op.Close())
	require.Equal(t, 1, source.closes)
	require.Zero(t, vectorized.QueryMemoryTracker(ctx, 0).Used())
	stats, ok := ExpressionStatistics(op)
	require.True(t, ok)
	require.Zero(t, stats.LiveBytes)
	require.Equal(t, stats.ReservedBytes, stats.ReleasedBytes)
}

func TestCallSelectedRowsAndNulls(t *testing.T) {
	for _, selection := range [][]uint16{nil, {3, 0, 2}} {
		src, _ := rawFixture()
		src.batches[0].Selection = selection
		v := expressionValueColumn()
		plan := callPlan(callExpr("FN_OPTION", v, expressionInt(2)), callExpr("FN_OPTION", v),
			callExpr("FN_OPTION", v, callNull()), callExpr("FN_VARIADIC", v, callNull(), v))
		ctx, op := startCallOperator(t, src, testCallRegistry(t), plan)
		b, err := op.NextBatch(ctx)
		require.NoError(t, err)
		require.Equal(t, selection, b.Selection)
		require.Equal(t, 4, b.Len)
		for pos := 0; pos < b.ActiveLen(); pos++ {
			row := expressionRow(selection, pos)
			require.Equal(t, row == 2, b.Columns[0].IsNull(row))
			require.True(t, b.Columns[2].IsNull(row))
			count := b.Columns[3].(*vectorized.TypedColumn[int64]).Data()[row]
			if row == 2 {
				require.Zero(t, count)
				continue
			}
			require.EqualValues(t, row+2, b.Columns[0].(*vectorized.TypedColumn[int64]).Data()[row])
			require.EqualValues(t, row, b.Columns[1].(*vectorized.TypedColumn[int64]).Data()[row])
			require.EqualValues(t, 2, count)
		}
	}
}

func TestCallMaskAndShortCircuit(t *testing.T) {
	// Reject negative integers only in this test to detect evaluation of skipped rows.
	d := testCallDescriptors()[0]
	d.NewKernel = testKernel(testFailRow)
	registry, err := NewFunctionRegistry(d)
	require.NoError(t, err)
	v := expressionValueColumn()
	fail := callExpr("NUM", expressionInt(-1))
	cond := &Expression{Op: ">", Args: []*Expression{v, expressionInt(0)}}
	guarded := &Expression{Op: "case", Args: []*Expression{cond, v, fail}}
	fallback := &Expression{Op: "coalesce", Args: []*Expression{v, fail}}
	diff := &Expression{Op: "-", Args: []*Expression{v, expressionInt(1)}}
	src, _ := rawFixture()
	src.batches[0].Selection = []uint16{3, 1}
	plan := callPlan(callExpr("NUM", guarded), callExpr("NUM", fallback), callExpr("NUM", callExpr("NUM", diff)))
	ctx, op := startCallOperator(t, src, registry, plan)
	b, err := op.NextBatch(ctx)
	require.NoError(t, err)
	for _, index := range []int{0, 1} {
		require.EqualValues(t, 3, b.Columns[index].(*vectorized.TypedColumn[int64]).Data()[3])
	}
	require.EqualValues(t, 2, b.Columns[2].(*vectorized.TypedColumn[int64]).Data()[3])
	stats, _ := ExpressionStatistics(op)
	require.Zero(t, stats.ScalarEvaluations)
	require.Zero(t, stats.LaterArmRows)
	for _, expr := range []*Expression{guarded, fallback, callExpr("NUM", diff)} {
		src, _ = rawFixture()
		ctx, op = startCallOperator(t, src, registry, callPlan(expr))
		_, err = op.NextBatch(ctx)
		require.ErrorIs(t, err, ErrInvalidExpression)
		require.Equal(t, 1, src.closes)
	}
}

func TestCallScalarEvaluations(t *testing.T) {
	for _, tc := range []struct {
		expr  *Expression
		count uint64
	}{
		{callExpr("NUM", expressionInt(-5)), 1},
		{callExpr("NUM", &Expression{Op: "negate", Args: []*Expression{expressionInt(5)}}), 2},
		{callExpr("NUM", callExpr("NUM", expressionInt(-5))), 2},
	} {
		src, _ := rawFixture()
		src.batches = append(src.batches, src.batches[0])
		ctx, op := startCallOperator(t, src, testCallRegistry(t), callPlan(tc.expr))
		for range 2 {
			batch, err := op.NextBatch(ctx)
			require.NoError(t, err)
			require.EqualValues(t, -5, batch.Columns[0].(*vectorized.ConstColumn).Int64())
		}
		stats, _ := ExpressionStatistics(op)
		require.Equal(t, tc.count, stats.ScalarEvaluations)
		require.Zero(t, stats.FullColumnAllocations)
	}
}

func TestCallChangingConstColumn(t *testing.T) {
	src, _ := rawFixture()
	src.batches = nil
	for _, v := range []int64{5, 7} {
		next, _ := rawFixture()
		next.batches[0].Columns[4] = vectorized.NewConstInt64(v, 4)
		src.batches = append(src.batches, next.batches[0])
	}
	d := testCallDescriptors()[0]
	constructed := 0
	d.NewKernel = func(expr *Expression) (FunctionKernel, error) { constructed++; return testIdentityKernel(expr) }
	registry, err := NewFunctionRegistry(d)
	require.NoError(t, err)
	ctx, op := startCallOperator(t, src, registry, callPlan(callExpr("NUM", expressionValueColumn())))
	for _, want := range []int64{5, 7} {
		b, pullErr := op.NextBatch(ctx)
		require.NoError(t, pullErr)
		require.Equal(t, want, b.Columns[0].(*vectorized.TypedColumn[int64]).Data()[1])
	}
	stats, _ := ExpressionStatistics(op)
	require.Zero(t, stats.ScalarEvaluations)
	require.Equal(t, 1, constructed)
}

func TestCallDynamicOptionSelection(t *testing.T) {
	option := &Expression{Op: "+", Args: []*Expression{expressionValueColumn(), expressionInt(14)}}
	plan := callPlan(callExpr("FN_OPTION", expressionInt(0), option))
	src, _ := rawFixture()
	src.batches[0].Selection = []uint16{1, 0}
	ctx, op := startCallOperator(t, src, testCallRegistry(t), plan)
	batch, err := op.NextBatch(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 15, batch.Columns[0].(*vectorized.TypedColumn[int64]).Data()[1])
	src, _ = rawFixture()
	ctx, op = startCallOperator(t, src, testCallRegistry(t), plan)
	_, err = op.NextBatch(ctx)
	require.ErrorIs(t, err, ErrInvalidExpression)
	require.ErrorContains(t, err, "option outside bounds")
}

func TestCallPredicateSelection(t *testing.T) {
	src, _ := rawFixture()
	src.batches[0].Selection = []uint16{3, 0, 2}
	ctx := vectorized.WithQueryMemoryTracker(t.Context(), 1<<20)
	predicate := callExpr("FN_STATIC", expressionValueColumn(), callText("positive"))
	op, err := wrapPredicateFilter(ctx, src, predicate, &whereMetrics, testCallRegistry(t))
	require.NoError(t, err)
	require.NoError(t, op.Init(ctx))
	batch, err := op.NextBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, []uint16{3}, batch.Selection)
	require.NoError(t, op.Close())
	require.Equal(t, 1, src.closes)
	require.Zero(t, vectorized.QueryMemoryTracker(ctx, 0).Used())
}

func TestCallPreservesCallbackErrors(t *testing.T) {
	cause := errors.New("rejected value")
	for _, stage := range []string{"resolve", "validate", "construct", "evaluate"} {
		t.Run(stage, func(t *testing.T) {
			d := testCallDescriptors()[0]
			switch stage {
			case "resolve":
				d.Resolve = func([]*Expression) (ExpressionType, error) { return ExpressionNull, cause }
			case "validate":
				d.ValidateBind = func([]*Expression) error { return cause }
			case "construct":
				d.NewKernel = func(*Expression) (FunctionKernel, error) { return nil, cause }
			case "evaluate":
				d.NewKernel = testKernel(func(context.Context, FunctionRow) error { return cause })
			}
			registry, err := NewFunctionRegistry(d)
			require.NoError(t, err)
			src, _ := rawFixture()
			ctx := vectorized.WithQueryMemoryTracker(t.Context(), 1<<20)
			op, err := WrapExpressionsWithRegistry(ctx, src, callPlan(callExpr(d.ID, expressionValueColumn())), registry)
			if stage == "evaluate" {
				require.NoError(t, err)
				require.NoError(t, op.Init(ctx))
				_, err = op.NextBatch(ctx)
			}
			require.ErrorIs(t, err, ErrInvalidExpression)
			require.ErrorIs(t, err, cause)
			require.ErrorContains(t, err, "NUM: rejected value")
			require.Equal(t, 1, src.closes)
			require.Zero(t, vectorized.QueryMemoryTracker(ctx, 0).Used())
		})
	}
}

func TestCallStandaloneSort(t *testing.T) {
	src, slots, keys := sortRuntimeFixture()
	plan := &SortPlan{
		Keys:    []SortKey{{Expr: callExpr("NUM", keys[0]), Descending: true}, {Expr: keys[1]}},
		Outputs: slots[1:],
	}
	ctx := vectorized.WithQueryMemoryTracker(t.Context(), 1<<20)
	_, err := WrapSort(ctx, src, plan)
	require.ErrorIs(t, err, ErrInvalidExpression)
	require.Equal(t, 1, src.closes)
	src, _, _ = sortRuntimeFixture()
	op, err := WrapSortWithRegistry(ctx, src, plan, testCallRegistry(t))
	require.NoError(t, err)
	require.NoError(t, op.Init(ctx))
	batch, err := op.NextBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, []int64{5, 3, 2, 1, 4, 6}, batch.Columns[0].(*vectorized.TypedColumn[int64]).Data())
	require.NoError(t, op.Close())
	require.Zero(t, vectorized.QueryMemoryTracker(ctx, 0).Used())
}
