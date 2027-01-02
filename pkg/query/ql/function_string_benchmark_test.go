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
	"unicode/utf8"

	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

// The input columns and expected cells repeat the same short pattern. Both
// paths are checked against literal expectations before either is timed.
func stringBenchFixtures(size int) []expressionBenchFixture {
	ascii := stringBenchBatch(size, []string{"GET /API", "HostName"})
	multi := stringBenchBatch(size, []string{"Aé😀B", "É服务/Z"})
	growth := stringBenchBatch(size, []string{"ɐɐɐɐ", "ɐbcɐ"})
	spaces := stringBenchBatch(size, []string{"  API\t", "\u3000Écho\u00a0"})
	dynamic := stringBenchBatch(size, []string{"-xAPIx-", "😀服务😀", "x", "abc"}, []string{"x-", "😀", "x", "a"})
	prefix := strings.Repeat("ab", 32)
	suffix := strings.Repeat("界", 32)
	parts := stringBenchBatch(size, []string{prefix, suffix}, []string{suffix, prefix})
	concat := stringBenchBatch(size, []string{"api", "ignored", "GET", "ignored"}, []string{"/v1", "😀", "ignored", "ignored"})
	for row := range size {
		if row%3 != 2 {
			dynamic.Selection = append(dynamic.Selection, uint16(row))
		}
		if row%4 == 3 {
			dynamic.Columns[1].MarkNullAt(row)
		}
		if row%2 == 1 {
			concat.Columns[0].MarkNullAt(row)
		}
		if row%4 >= 2 {
			concat.Columns[1].MarkNullAt(row)
		}
	}
	v := &Expression{Op: "column", Source: ascii.Schema.Columns[0]}
	option := &Expression{Op: "column", Source: dynamic.Schema.Columns[1]}
	return []expressionBenchFixture{
		{
			kind: "string_lower_ascii", expression: callExpr("LOWER", v), batch: ascii,
			resultType: ExpressionString, want: []expressionBenchCell{{text: "get /api"}, {text: "hostname"}},
		},
		{
			kind: "string_lower_multibyte", expression: callExpr("LOWER", v), batch: multi,
			resultType: ExpressionString, want: []expressionBenchCell{{text: "aé😀b"}, {text: "é服务/z"}},
		},
		{
			kind: "string_case_growth", expression: callExpr("UPPER", v), batch: growth,
			resultType: ExpressionString, want: []expressionBenchCell{{text: "ⱯⱯⱯⱯ"}, {text: "ⱯBCⱯ"}},
		},
		{
			kind: "string_length_multibyte", expression: callExpr("LENGTH", v), batch: multi,
			resultType: ExpressionInt, want: []expressionBenchCell{{integer: 4}, {integer: 5}},
		},
		{
			kind: "string_trim_space", expression: callExpr("TRIM", v), batch: spaces,
			resultType: ExpressionString, want: []expressionBenchCell{{text: "API"}, {text: "Écho"}},
		},
		{
			kind: "string_trim_dynamic", expression: callExpr("TRIM", v, option), batch: dynamic,
			resultType: ExpressionString, want: []expressionBenchCell{{text: "API"}, {text: "服务"}, {text: ""}, {null: true}},
		},
		{
			kind: "string_substr_multibyte", expression: callExpr("SUBSTR", v, expressionInt(2), expressionInt(2)), batch: multi,
			resultType: ExpressionString, want: []expressionBenchCell{{text: "é😀"}, {text: "服务"}},
		},
		{
			kind: "string_concat_growth", expression: callExpr("CONCAT", v, option, v, option), batch: parts,
			resultType: ExpressionString, want: []expressionBenchCell{
				{text: strings.Repeat(prefix+suffix, 2)}, {text: strings.Repeat(suffix+prefix, 2)},
			},
		},
		{
			kind: "string_concat_nulls", expression: callExpr("CONCAT", v, callNull(), option), batch: concat,
			resultType: ExpressionString, want: []expressionBenchCell{{text: "api/v1"}, {text: "😀"}, {text: "GET"}, {text: ""}},
		},
		{
			kind: "string_nested", expression: callExpr("LOWER", callExpr("TRIM", v)), batch: spaces,
			resultType: ExpressionString, want: []expressionBenchCell{{text: "api"}, {text: "écho"}},
		},
		{
			kind: "string_constant", expression: callExpr("LOWER", callText("ÉCHO")), batch: ascii,
			resultType: ExpressionString, scalars: 1, want: []expressionBenchCell{{text: "écho"}},
		},
	}
}

func stringBenchBatch(size int, patterns ...[]string) *vectorized.RecordBatch {
	defs := make([]vectorized.ColumnDef, len(patterns))
	cols := make([]vectorized.Column, len(patterns))
	for index, pattern := range patterns {
		name := []string{"v", "option"}[index]
		defs[index] = vectorized.ColumnDef{Name: name, Role: vectorized.RoleField, Type: vectorized.ColumnTypeString}
		values := make([]string, size)
		for row := range size {
			values[row] = pattern[row%len(pattern)]
		}
		cols[index] = vectorized.NewColumnFromSlice(vectorized.ColumnTypeString, values)
	}
	return &vectorized.RecordBatch{Schema: vectorized.NewBatchSchema(defs), Columns: cols, Len: size}
}

func validateStringBench(tb testing.TB, fixture expressionBenchFixture, column vectorized.Column) {
	tb.Helper()
	typ := vectorized.ColumnTypeString
	if fixture.resultType == ExpressionInt {
		typ = vectorized.ColumnTypeInt64
	}
	if column.Type() != typ || column.Len() != fixture.batch.Len {
		tb.Fatalf("%s: unexpected result type or length", fixture.kind)
	}
	for pos := range fixture.batch.ActiveLen() {
		row := pos
		if fixture.batch.Selection != nil {
			row = int(fixture.batch.Selection[pos])
		}
		want := fixture.want[row%len(fixture.want)]
		if !stringBenchMatches(column, row, want) {
			tb.Fatalf("%s row %d: expected %+v", fixture.kind, row, want)
		}
	}
}

func stringBenchMatches(column vectorized.Column, row int, want expressionBenchCell) bool {
	if want.null || column.IsNull(row) {
		return want.null == column.IsNull(row)
	}
	if constant, ok := vectorized.AsConst(column); ok {
		return constant.Str() == want.text && column.Type() == vectorized.ColumnTypeString
	}
	value := expressionBenchColumn(column, row)
	return value.text == want.text && value.integer == want.integer
}

func evalStringBenchCall(value expressionBenchCell, expr *Expression, batch *vectorized.RecordBatch, row int) expressionBenchCell {
	switch expr.Function {
	case "LOWER":
		value.text = strings.ToLower(value.text)
	case "UPPER":
		value.text = strings.ToUpper(value.text)
	case "LENGTH":
		return expressionBenchCell{typ: ExpressionInt, integer: int64(utf8.RuneCountInString(value.text))}
	case "TRIM":
		if len(expr.Args) == 1 {
			value.text = strings.TrimSpace(value.text)
		} else {
			chars := evalExpressionBenchScalar(expr.Args[1], batch, row)
			if chars.null {
				return chars
			}
			value.text = strings.Trim(value.text, chars.text)
		}
		value.text = strings.Clone(value.text)
	case "SUBSTR":
		start := evalExpressionBenchScalar(expr.Args[1], batch, row)
		length := evalExpressionBenchScalar(expr.Args[2], batch, row)
		value.text = stringBenchSubstring(value.text, start.integer, length.integer)
	default:
		panic("unknown benchmark function")
	}
	return value
}

// The substring fixture uses positive positions and lengths.
func stringBenchSubstring(text string, start, length int64) string {
	var result strings.Builder
	for _, r := range text {
		if start > 1 {
			start--
			continue
		}
		result.WriteRune(r)
		length--
		if length == 0 {
			break
		}
	}
	return result.String()
}

func evalStringBenchConcat(expr *Expression, batch *vectorized.RecordBatch, row int) expressionBenchCell {
	var result strings.Builder
	for _, arg := range expr.Args {
		part := evalExpressionBenchScalar(arg, batch, row)
		if !part.null {
			result.WriteString(part.text)
		}
	}
	return expressionBenchCell{typ: ExpressionString, text: result.String()}
}

func TestExpressionStringBenchmarkFixtures(t *testing.T) {
	for _, fixture := range stringBenchFixtures(1024) {
		t.Run(fixture.kind, func(t *testing.T) {
			startExpressionBench(t, fixture)
			result := newExpressionBenchResult(fixture.resultType, fixture.batch.Len)
			validateBenchColumn(t, fixture, runExpressionBenchScalar(fixture, result))
		})
	}
}
