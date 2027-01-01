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
	"math"
	"math/big"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

func TestMathRoundDoubles(t *testing.T) {
	negZero := math.Copysign(0, -1)
	for _, tc := range []struct {
		expr *Expression
		want float64
	}{
		{callExpr("ROUND", mathDouble(2.5)), 3},
		{callExpr("ROUND", mathDouble(-2.5)), -3},
	} {
		requireMathDouble(t, tc.want, mathConstant(t, tc.expr, vectorized.ColumnTypeFloat64).Float64())
	}
	for _, tc := range []struct {
		value  float64
		digits int64
		want   float64
	}{
		{0.125, 2, 0.13},
		{-0.125, 2, -0.13},
		{1.005, 2, 1.01},
		{0.145, 2, 0.15},
		{math.Nextafter(1.005, 0), 2, 1.00},
		{-0.1, 0, negZero},
		{1e308, 2, 1e308},
		{math.Nextafter(1.005, 2), 2, 1.01},
		{math.Nextafter(-1.005, 0), 2, -1.00},
		{-1.005, 2, -1.01},
		{9.995, 2, 10},
		{-99.95, 1, -100},
		{0.005, 2, 0.01},
		{-0.004, 2, negZero},
		{125, -1, 130},
		{-125, -1, -130},
		{50, -2, 100},
		{-50, -2, -100},
		{49, -2, 0},
		{-49, -2, negZero},
		{math.SmallestNonzeroFloat64, 15, 0},
		{-math.SmallestNonzeroFloat64, -15, negZero},
		{math.MaxFloat64, 15, math.MaxFloat64},
		{math.MaxFloat64, -15, math.MaxFloat64},
		{negZero, 2, negZero},
		{0, -1, 0},
		{math.NaN(), 2, math.NaN()},
		{math.Inf(-1), -2, math.Inf(-1)},
		{math.Inf(1), 2, math.Inf(1)},
	} {
		expr := callExpr("ROUND", mathDouble(tc.value), expressionInt(tc.digits))
		requireMathDouble(t, tc.want, mathConstant(t, expr, vectorized.ColumnTypeFloat64).Float64())
	}
}

func TestMathRoundIntegers(t *testing.T) {
	for _, tc := range []struct {
		value, digits, want int64
	}{
		{125, -1, 130},
		{-125, -1, -130},
		{124, -1, 120},
		{-124, -1, -120},
		{5, -1, 10},
		{-5, -1, -10},
		{0, -15, 0},
		{math.MaxInt64, 0, math.MaxInt64},
		{math.MinInt64, 15, math.MinInt64},
		{math.MaxInt64, -2, 9223372036854775800},
		{math.MinInt64, -2, -9223372036854775800},
		{math.MinInt64, -15, -9223000000000000000},
		{9007199254740995, -1, 9007199254741000},
	} {
		expr := callExpr("ROUND", expressionInt(tc.value), expressionInt(tc.digits))
		got := mathConstant(t, expr, vectorized.ColumnTypeInt64)
		require.Equal(t, tc.want, got.Int64(), "ROUND(%d, %d)", tc.value, tc.digits)
	}
}

func TestMathRoundSignedLiteralBounds(t *testing.T) {
	signed := func(arg *Expression) *Expression {
		for _, sign := range []string{"negate", "positive", "negate", "negate"} {
			arg = &Expression{Op: sign, Args: []*Expression{arg}}
		}
		return arg
	}
	for _, digits := range []int64{math.MinInt64, -16, 16, math.MaxInt64} {
		for _, option := range []*Expression{expressionInt(digits), signed(expressionInt(digits))} {
			_, err := ResolveExpression(callExpr("ROUND", callNull(), option))
			require.ErrorIs(t, err, ErrInvalidExpression)
		}
	}
	for _, digits := range []int64{-15, 0, 15} {
		_, err := ResolveExpression(callExpr("ROUND", expressionInt(1), signed(expressionInt(digits))))
		require.NoError(t, err)
	}
	expr := callExpr("ROUND", expressionInt(25), signed(expressionInt(1)))
	require.EqualValues(t, 30, mathConstant(t, expr, vectorized.ColumnTypeInt64).Int64())
	expr = callExpr("ROUND", expressionInt(25), signed(callNull()))
	require.True(t, mathConstant(t, expr, vectorized.ColumnTypeInt64).IsNull(0))
}

func TestMathRoundCompositeDigitsAreLazy(t *testing.T) {
	for _, digits := range []*Expression{
		{Op: "+", Args: []*Expression{expressionInt(8), expressionInt(8)}},
		{Op: "cast", Type: ExpressionInt, Args: []*Expression{callText("16")}},
		{Op: "case", Args: []*Expression{{Op: "literal", Type: ExpressionBool}, expressionInt(0), expressionInt(16)}},
		callExpr("ABS", expressionInt(-16)),
	} {
		expr := callExpr("ROUND", expressionInt(1), digits)
		skip := &Expression{Op: "coalesce", Args: []*Expression{expressionInt(7), expr}}
		require.EqualValues(t, 7, mathConstant(t, skip, vectorized.ColumnTypeInt64).Int64())
		ctx, op := expressionFixture(t, expr, nil)
		_, err := op.NextBatch(ctx)
		require.ErrorIs(t, err, ErrInvalidExpression)
	}
}

func TestMathRoundDynamicDigits(t *testing.T) {
	for _, selection := range [][]uint16{nil, {6, 1, 5, 4, 0, 2}} {
		defs := []vectorized.ColumnDef{aggregateField("f", vectorized.ColumnTypeFloat64), aggregateField("v", vectorized.ColumnTypeInt64)}
		values := vectorized.NewColumnFromSlice(vectorized.ColumnTypeFloat64, []float64{150, -125, -1.5, 1.25, 1.005, 5, 0})
		digits := vectorized.NewColumnFromSlice(vectorized.ColumnTypeInt64, []int64{-2, -1, 0, 1, 2, 0, 16})
		values.MarkNullAt(6)
		digits.MarkNullAt(5)
		schema := vectorized.NewBatchSchema(defs)
		batch := &vectorized.RecordBatch{Schema: schema, Columns: []vectorized.Column{values, digits}, Len: values.Len(), Selection: selection}
		src := &rawSource{schema: schema, batches: []*vectorized.RecordBatch{batch}}
		x := &Expression{Op: "column", Source: defs[0]}
		ctx, op := startCallOperator(t, src, nil, callPlan(callExpr("ROUND", x, expressionValueColumn())))
		out, err := op.NextBatch(ctx)
		require.NoError(t, err)
		require.Equal(t, selection, out.Selection)
		require.Equal(t, batch.Len, out.Len)
		want := []float64{200, -130, -2, 1.3, 1.01}
		for pos := range out.ActiveLen() {
			row := expressionRow(selection, pos)
			require.Equal(t, row >= len(want), out.Columns[0].IsNull(row))
			if row < len(want) {
				requireMathDouble(t, want[row], out.Columns[0].(*vectorized.TypedColumn[float64]).Data()[row])
			}
		}
	}
}

func TestMathRoundMaskedErrors(t *testing.T) {
	src, _ := rawFixture()
	src.batches[0].Selection = []uint16{1, 0, 2}
	src.batches[0].Columns[5] = vectorized.NewColumnFromSlice(vectorized.ColumnTypeInt64, []int64{-1, 0, 2, math.MinInt64})
	digits := &Expression{Op: "column", Source: src.schema.Columns[5]}
	plan := callPlan(callExpr("ROUND", expressionInt(125), digits), callExpr("ROUND", mathDouble(1.005), digits))
	ctx, op := startCallOperator(t, src, nil, plan)
	out, err := op.NextBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, []int64{130, 125, 125}, out.Columns[0].(*vectorized.TypedColumn[int64]).Data()[:3])
	require.Equal(t, []float64{0, 1, 1.01}, out.Columns[1].(*vectorized.TypedColumn[float64]).Data()[:3])
	for _, value := range []*Expression{mathDouble(1.005), expressionInt(125)} {
		src, _ = rawFixture()
		src.batches[0].Columns[5] = vectorized.NewConstInt64(math.MinInt64, 4)
		ctx, op = startCallOperator(t, src, nil, callPlan(callExpr("ROUND", value, digits)))
		_, err = op.NextBatch(ctx)
		require.ErrorIs(t, err, ErrInvalidExpression)
	}
}

// Use exact rational arithmetic on the shortest decimal, independently of the kernel's digit manipulation.
func referenceRoundDecimal(t *testing.T, value float64, digits int64) float64 {
	t.Helper()
	number, ok := new(big.Rat).SetString(strconv.FormatFloat(math.Abs(value), 'g', -1, 64))
	require.True(t, ok)
	unit, ok := new(big.Rat).SetString("1e" + strconv.FormatInt(-digits, 10))
	require.True(t, ok)
	number.Quo(number, unit)
	number.Add(number, big.NewRat(1, 2))
	whole := new(big.Int).Quo(number.Num(), number.Denom())
	number.SetInt(whole)
	result, _ := number.Mul(number, unit).Float64()
	return math.Copysign(result, value)
}

func TestMathRoundDecimalPositions(t *testing.T) {
	for digits := int64(-15); digits <= 15; digits++ {
		if digits == 0 {
			continue
		}
		for _, mantissa := range []float64{0.5, -8.5, 99.5, -99999.5, 123456789.5} {
			tie := mantissa * math.Pow10(-int(digits))
			for _, value := range []float64{math.Nextafter(tie, 0), tie, math.Nextafter(tie, 2*tie)} {
				got, err := roundFloat(value, digits)
				require.NoError(t, err)
				requireMathDouble(t, referenceRoundDecimal(t, value, digits), got)
			}
		}
	}
}
