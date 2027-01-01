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
	"strings"
	"testing"

	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

func expressionCallBenchFixtures(tb testing.TB, size int) []expressionBenchFixture {
	tb.Helper()
	functions := testCallRegistry(tb)
	integers := makeExpressionBenchFixture(size, "arithmetic").batch
	selected := makeExpressionBenchFixture(size, "parameter_selected_nulls").batch
	floats := make([]float64, size)
	text := make([]string, size)
	for row := range size {
		floats[row] = float64(row) + 0.25
		text[row] = []string{"endpoint", "服务/é"}[row%2]
	}
	call := func(name FunctionID, args ...*Expression) *Expression {
		return &Expression{Op: "call", Function: name, Args: args}
	}
	v := expressionValueColumn()
	double, doubleBatch := expressionCallColumn(vectorized.NewColumnFromSlice(vectorized.ColumnTypeFloat64, floats))
	str, stringBatch := expressionCallColumn(vectorized.NewColumnFromSlice(vectorized.ColumnTypeString, text))
	// A bound parameter is a literal. A negative SQL token has a separate unary node.
	negated := &Expression{Op: "negate", Args: []*Expression{expressionInt(5)}}
	return []expressionBenchFixture{
		{kind: "call_constant_param", expression: call("NUM", expressionInt(-5)), batch: integers, resultType: ExpressionInt, functions: functions, scalars: 1},
		{kind: "call_constant_negative", expression: call("NUM", negated), batch: integers, resultType: ExpressionInt, functions: functions, scalars: 2},
		{kind: "call_int_dense", expression: call("NUM", v), batch: integers, resultType: ExpressionInt, functions: functions},
		{kind: "call_selected_nulls", expression: call("NUM", v), batch: selected, resultType: ExpressionInt, functions: functions},
		{kind: "call_double_dense", expression: call("NUM", double), batch: doubleBatch, resultType: ExpressionFloat, functions: functions},
		{kind: "call_nested", expression: call("FN_OPTION", call("NUM", v), expressionInt(2)), batch: integers, resultType: ExpressionInt, functions: functions},
		{kind: "call_text", expression: call("FN_TEXT", str), batch: stringBatch, resultType: ExpressionString, functions: functions},
	}
}

func expressionCallColumn(column vectorized.Column) (*Expression, *vectorized.RecordBatch) {
	expr := expressionValueColumn()
	expr.Source.Type = column.Type()
	schema := vectorized.NewBatchSchema([]vectorized.ColumnDef{expr.Source})
	return expr, &vectorized.RecordBatch{Schema: schema, Columns: []vectorized.Column{column}, Len: column.Len()}
}

// Validate both implementations against the input data independently of the
// scalar interpreter. The integer comparison preserves all 64 bits.
func validateCallBench(tb testing.TB, fixture expressionBenchFixture, column vectorized.Column) {
	tb.Helper()
	input := fixture.batch.Columns[0]
	if input.Type() != column.Type() || column.Len() != fixture.batch.Len {
		tb.Fatal("call changed the column type or length")
	}
	for pos := range fixture.batch.ActiveLen() {
		row := pos
		if fixture.batch.Selection != nil {
			row = int(fixture.batch.Selection[pos])
		}
		if column.IsNull(row) != input.IsNull(row) {
			tb.Fatalf("row %d has unexpected NULL status", row)
		}
		if !column.IsNull(row) && !callBenchValueMatches(fixture.kind, input, column, row) {
			tb.Fatalf("row %d has unexpected call result for %s", row, fixture.kind)
		}
	}
}

func callBenchValueMatches(kind string, input, output vectorized.Column, row int) bool {
	switch kind {
	case "call_constant_param", "call_constant_negative":
		if constant, ok := vectorized.AsConst(output); ok {
			return constant.Int64() == -5
		}
		return output.(*vectorized.TypedColumn[int64]).Data()[row] == -5
	case "call_text":
		return output.(*vectorized.TypedColumn[string]).Data()[row] == input.(*vectorized.TypedColumn[string]).Data()[row]
	case "call_double_dense":
		return output.(*vectorized.TypedColumn[float64]).Data()[row] == input.(*vectorized.TypedColumn[float64]).Data()[row]
	default:
		want := input.(*vectorized.TypedColumn[int64]).Data()[row]
		if kind == "call_nested" {
			want += 2
		}
		return output.(*vectorized.TypedColumn[int64]).Data()[row] == want
	}
}

// Evaluate only the benchmark fixture functions, without registry or kernel calls.
func evalBenchCall(expr *Expression, batch *vectorized.RecordBatch, row int) expressionBenchCell {
	if expr.Function == "CONCAT" {
		return evalStringBenchConcat(expr, batch, row)
	}
	value := evalExpressionBenchScalar(expr.Args[0], batch, row)
	if value.null {
		return value
	}
	switch expr.Function {
	case "NUM":
	case "FN_OPTION":
		value.integer += evalExpressionBenchScalar(expr.Args[1], batch, row).integer
	case "FN_TEXT":
		value.text = strings.Clone(value.text)
	default:
		return evalStringBenchCall(value, expr, batch, row)
	}
	return value
}

func TestExpressionCallBenchmarkFixtures(t *testing.T) {
	for _, fixture := range expressionCallBenchFixtures(t, 1024) {
		t.Run(fixture.kind, func(t *testing.T) {
			startExpressionBench(t, fixture)
			result := newExpressionBenchResult(fixture.resultType, fixture.batch.Len)
			validateCallBench(t, fixture, runExpressionBenchScalar(fixture, result))
		})
	}
}
