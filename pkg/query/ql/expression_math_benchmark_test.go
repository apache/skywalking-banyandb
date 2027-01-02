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
	"strconv"
	"testing"

	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

func mathBenchColumn[T int64 | float64](size int, typ vectorized.ColumnType, values ...T) (*Expression, *vectorized.RecordBatch) {
	data := make([]T, size)
	for i := range data {
		data[i] = values[i%len(values)]
	}
	return expressionCallColumn(vectorized.NewColumnFromSlice(typ, data))
}

func mathBenchFixture(kind string, expr *Expression, batch *vectorized.RecordBatch, typ ExpressionType, want ...float64) expressionBenchFixture {
	return expressionBenchFixture{
		kind: kind, functions: DefaultFunctionRegistry(), expression: expr, batch: batch, resultType: typ, mathWant: want,
	}
}

func mathDigitsBenchFixture(size int) expressionBenchFixture {
	x, batch := mathBenchColumn(size, vectorized.ColumnTypeFloat64, 1.005, -125.5, 0.145, 99.95, 2.5, -9.995, 152.5, 0.125)
	d, options := mathBenchColumn[int64](size, vectorized.ColumnTypeInt64, 2, -1, 2, 1, 0, 2, -2, 2)
	d.Source.Name = "digits"
	batch.Schema = vectorized.NewBatchSchema([]vectorized.ColumnDef{x.Source, d.Source})
	batch.Columns = append(batch.Columns, options.Columns[0])
	return mathBenchFixture("math_round_digits_double", callExpr("ROUND", x, d), batch, ExpressionFloat, 1.01, -130, 0.15, 100, 3, -10, 200, 0.13)
}

func expressionMathBenchFixtures(size int) []expressionBenchFixture {
	i, ints := mathBenchColumn[int64](size, vectorized.ColumnTypeInt64, -125, 125, 124, -124)
	x, values := mathBenchColumn(size, vectorized.ColumnTypeFloat64, 1.234, 2.567, -3.458, -4.321)
	tie, ties := mathBenchColumn(size, vectorized.ColumnTypeFloat64, 1.005, math.Nextafter(1.005, 0), -0.125, 9.995)
	f, squares := mathBenchColumn(size, vectorized.ColumnTypeFloat64, 2.25, 4.0, 6.25, 0.25)
	y, selected := mathBenchColumn(size, vectorized.ColumnTypeFloat64, -2.0, 5, 3, -1, 7, 0, -8, 1)
	for row := 0; row < size; row += 2 {
		selected.Selection = append(selected.Selection, uint16(row))
		if row%8 == 2 {
			selected.Columns[0].MarkNullAt(row)
		}
	}
	nested := callExpr("ROUND", callExpr("SQRT", callExpr("ABS", y)), expressionInt(2))
	constant := mathBenchFixture("math_constant_round", callExpr("ROUND", mathDouble(1.005), expressionInt(2)), values, ExpressionFloat, 1.01)
	constant.scalars = 1
	power := mathBenchFixture("math_power_mixed", callExpr("POWER", f, expressionInt(2)), squares, ExpressionFloat, 5.0625, 16, 39.0625, 0.0625)
	power.scalars = 1 // The bound exponent is promoted to DOUBLE once.
	return []expressionBenchFixture{
		mathBenchFixture("math_ceil", callExpr("CEIL", x), values, ExpressionFloat, 2, 3, -3, -4),
		mathBenchFixture("math_floor", callExpr("FLOOR", x), values, ExpressionFloat, 1, 2, -4, -5),
		mathBenchFixture("math_abs_int", callExpr("ABS", i), ints, ExpressionInt, 125, 125, 124, 124),
		mathBenchFixture("math_round_int_negative", callExpr("ROUND", i, expressionInt(-1)), ints, ExpressionInt, -130, 130, 120, -120),
		mathBenchFixture("math_round_double_zero", callExpr("ROUND", x, expressionInt(0)), values, ExpressionFloat, 1, 3, -3, -4),
		mathBenchFixture("math_round_double_positive", callExpr("ROUND", x, expressionInt(2)), values, ExpressionFloat, 1.23, 2.57, -3.46, -4.32),
		mathBenchFixture("math_round_double_ties", callExpr("ROUND", tie, expressionInt(2)), ties, ExpressionFloat, 1.01, 1, -0.13, 10),
		mathDigitsBenchFixture(size),
		power,
		mathBenchFixture("math_sqrt_double", callExpr("SQRT", f), squares, ExpressionFloat, 1.5, 2, 2.5, 0.5),
		constant,
		mathBenchFixture("math_nested_selected_nulls", nested, selected, ExpressionFloat, 1.41, 0, 0, 0, 2.65, 0, 2.83, 0),
	}
}

// Check both the interpreter and the compiled vector against explicit fixture answers.
func validateMathBench(tb testing.TB, fixture expressionBenchFixture, column vectorized.Column) {
	tb.Helper()
	typ := vectorized.ColumnTypeFloat64
	if fixture.resultType == ExpressionInt {
		typ = vectorized.ColumnTypeInt64
	}
	if column.Type() != typ || column.Len() != fixture.batch.Len {
		tb.Fatal("unexpected math result type or length")
	}
	for pos := range fixture.batch.ActiveLen() {
		row := pos
		if fixture.batch.Selection != nil {
			row = int(fixture.batch.Selection[pos])
		}
		if column.IsNull(row) != fixture.batch.Columns[0].IsNull(row) {
			tb.Fatalf("row %d: unexpected NULL status", row)
		}
		if !column.IsNull(row) {
			checkMathBenchValue(tb, column, row, fixture.mathWant[row%len(fixture.mathWant)])
		}
	}
}

func checkMathBenchValue(tb testing.TB, column vectorized.Column, row int, want float64) {
	if column.Type() == vectorized.ColumnTypeInt64 {
		if got := column.(*vectorized.TypedColumn[int64]).Data()[row]; got != int64(want) {
			tb.Fatalf("row %d: got %d, want %d", row, got, int64(want))
		}
		return
	}
	var got float64
	if c, ok := vectorized.AsConst(column); ok {
		got = c.Float64()
	} else {
		got = column.(*vectorized.TypedColumn[float64]).Data()[row]
	}
	if math.Float64bits(got) != math.Float64bits(want) {
		tb.Fatalf("row %d: got %g, want %g", row, got, want)
	}
}

func evalBenchFunction(expr *Expression, batch *vectorized.RecordBatch, row int) expressionBenchCell {
	switch expr.Function {
	case "NUM", "FN_OPTION", "FN_TEXT", "LOWER", "UPPER", "LENGTH", "TRIM", "SUBSTR", "CONCAT":
		return evalBenchCall(expr, batch, row)
	}
	value := evalExpressionBenchScalar(expr.Args[0], batch, row)
	if value.null {
		return value
	}
	return evalBenchMath(value, expr, batch, row)
}

func evalBenchMath(value expressionBenchCell, expr *Expression, batch *vectorized.RecordBatch, row int) expressionBenchCell {
	switch expr.Function {
	case "CEIL":
		value.floating = math.Ceil(value.floating)
	case "FLOOR":
		value.floating = math.Floor(value.floating)
	case "ABS":
		if value.integer < 0 {
			value.integer = -value.integer
		}
		value.floating = math.Abs(value.floating)
	case "ROUND":
		return evalBenchRound(value, expr.Args[1], batch, row)
	case "POWER":
		exponent := evalExpressionBenchScalar(expr.Args[1], batch, row)
		value.floating = math.Pow(value.floating, float64(exponent.integer))
	case "SQRT":
		value.floating = math.Sqrt(value.floating)
	default:
		panic("unknown benchmark function")
	}
	return value
}

func evalBenchRound(value expressionBenchCell, option *Expression, batch *vectorized.RecordBatch, row int) expressionBenchCell {
	digits := option.Literal.Int64
	if option.Op == "column" {
		digits = batch.Columns[1].(*vectorized.TypedColumn[int64]).Data()[row]
	}
	switch {
	case value.typ == ExpressionInt:
		// Integer fixtures round small values to the nearest ten.
		offset := int64(5)
		if value.integer < 0 {
			offset = -5
		}
		value.integer = (value.integer + offset) / 10 * 10
	case digits == 0:
		value.floating = math.Round(value.floating)
	default:
		value.floating = mathBenchDecimal(value.floating, int(digits))
	}
	return value
}

// Read the shortest fixed-point representation, counting whole rounding units
// directly. The benchmark inputs and their rounded counts fit in small integers.
func mathBenchDecimal(x float64, digits int) float64 {
	var buf [32]byte
	s := strconv.AppendFloat(buf[:0], math.Abs(x), 'f', -1, 64)
	point := len(s)
	for i, c := range s {
		if c == '.' {
			point = i
			s = append(s[:i], s[i+1:]...)
			break
		}
	}
	count := point + digits
	units := 0
	for i := 0; i < count; i++ {
		units *= 10
		if i < len(s) {
			units += int(s[i] - '0')
		}
	}
	if count >= 0 && count < len(s) && s[count] >= '5' {
		units++
	}
	if digits < 0 {
		return math.Copysign(float64(units)*math.Pow10(-digits), x)
	}
	return math.Copysign(float64(units)/math.Pow10(digits), x)
}

func TestExpressionMathBenchmarkFixtures(t *testing.T) {
	for _, fixture := range expressionMathBenchFixtures(1024) {
		t.Run(fixture.kind, func(t *testing.T) {
			startExpressionBench(t, fixture)
			result := newExpressionBenchResult(fixture.resultType, fixture.batch.Len)
			validateMathBench(t, fixture, runExpressionBenchScalar(fixture, result))
		})
	}
}

func mathKernelFixtures() []expressionBenchFixture {
	const size = 8
	i, ints := mathBenchColumn[int64](size, vectorized.ColumnTypeInt64, -125, 124)
	x, values := mathBenchColumn(size, vectorized.ColumnTypeFloat64, -125.25, 149.75)
	fixtures := []expressionBenchFixture{
		mathBenchFixture("math_abs_double", callExpr("ABS", x), values, ExpressionFloat, 125.25, 149.75),
		mathBenchFixture("math_ceil_int", callExpr("CEIL", i), ints, ExpressionInt, -125, 124),
		mathBenchFixture("math_ceil_double", callExpr("CEIL", x), values, ExpressionFloat, -125, 150),
		mathBenchFixture("math_floor_int", callExpr("FLOOR", i), ints, ExpressionInt, -125, 124),
		mathBenchFixture("math_floor_double", callExpr("FLOOR", x), values, ExpressionFloat, -126, 149),
		mathBenchFixture("math_round_double_negative", callExpr("ROUND", x, expressionInt(-1)), values, ExpressionFloat, -130, 150),
	}
	for _, fixture := range expressionMathBenchFixtures(size) {
		if fixture.kind != "math_constant_round" && fixture.kind != "math_nested_selected_nulls" {
			fixtures = append(fixtures, fixture)
		}
	}
	return fixtures
}

// Borrow the compiled node's typed inputs and output buffer after warm-up.
// Only the per-row kernel runs under allocation measurement.
func mathKernelRunner(tb testing.TB, fixture expressionBenchFixture) func(int) {
	tb.Helper()
	ctx, operator, _ := startExpressionBench(tb, fixture)
	expr, err := ResolveExpression(fixture.expression)
	if err != nil {
		tb.Fatal(err)
	}
	kernel, err := fixture.functions.lookup(string(expr.Function)).NewKernel(expr)
	if err != nil {
		tb.Fatal(err)
	}
	node := operator.(*expressionOperator).outputs[0]
	return func(index int) {
		if runErr := kernel(ctx, FunctionRow{node: node, index: index}); runErr != nil {
			tb.Fatal(runErr)
		}
	}
}

func TestMathKernelAllocations(t *testing.T) {
	for _, fixture := range mathKernelFixtures() {
		t.Run(fixture.kind, func(t *testing.T) {
			run := mathKernelRunner(t, fixture)
			// Include all rows in each sample so even a single allocating path is visible.
			allocs := testing.AllocsPerRun(100, func() {
				for row := range fixture.batch.Len {
					run(row)
				}
			})
			if allocs != 0 {
				t.Fatalf("got %g allocations per pass, want zero", allocs)
			}
		})
	}
}

func BenchmarkMathKernels(b *testing.B) {
	for _, fixture := range mathKernelFixtures() {
		b.Run(fixture.kind, func(b *testing.B) {
			run := mathKernelRunner(b, fixture)
			b.ReportAllocs()
			row := 0
			for b.Loop() {
				run(row)
				row = (row + 1) % fixture.batch.Len
			}
		})
	}
}
