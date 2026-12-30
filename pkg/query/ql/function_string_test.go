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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

func stringCallConstant(t *testing.T, expr *Expression) *vectorized.ConstColumn {
	t.Helper()
	src, _ := textCallSource([]string{"", ""})
	ctx, op := startCallOperator(t, src, nil, callPlan(expr))
	batch, err := op.NextBatch(ctx)
	require.NoError(t, err)
	col, ok := vectorized.AsConst(batch.Columns[0])
	require.True(t, ok)
	stats, _ := ExpressionStatistics(op)
	require.Zero(t, stats.FullColumnAllocations)
	return col
}

func checkStringCall(t *testing.T, expr *Expression, want string) {
	t.Helper()
	col := stringCallConstant(t, expr)
	require.Equal(t, vectorized.ColumnTypeString, col.Type())
	require.False(t, col.IsNullValue())
	require.Equal(t, want, col.Str())
}

func TestStringFunctions(t *testing.T) {
	largeSet := strings.Repeat("猫", 2000) + "😀x"
	for _, tc := range []struct {
		expr *Expression
		want string
	}{
		{callExpr("LOWER", callText("ÉcoleİßKȺ😀")), "écoleißkⱥ😀"},
		{callExpr("UPPER", callText("aéßɐ中文😀")), "AÉßⱯ中文😀"},
		{callExpr("LOWER", callText("")), ""},
		{callExpr("TRIM", callText("\t\u00a0x 中 y\u3000\n")), "x 中 y"},
		{callExpr("TRIM", callText("xxyaxyxbxy"), callText("xyx")), "axyxb"},
		{callExpr("TRIM", callText("😀你abc你😀"), callText("你😀")), "abc"},
		{callExpr("TRIM", callText("x😀abc猫😀x"), callText(largeSet)), "abc"},
		{callExpr("TRIM", callText(" \t"), callText("")), " \t"},
		{callExpr("TRIM", callText("aaaa"), callText("a")), ""},
		{callExpr("CONCAT", callText("api"), callNull(), callText("/v1")), "api/v1"},
		{callExpr("CONCAT", callNull(), callText("中文"), callNull(), callText("😀")), "中文😀"},
		{callExpr("CONCAT", callNull(), callNull()), ""},
		{callExpr("CONCAT", callText(""), callText("")), ""},
	} {
		checkStringCall(t, tc.expr, tc.want)
	}
	for input, want := range map[string]int64{"": 0, "Aé😀": 3, "é": 1, "e\u0301": 2, "👩‍💻": 3, "\uFFFD": 1} {
		col := stringCallConstant(t, callExpr("LENGTH", callText(input)))
		require.Equal(t, vectorized.ColumnTypeInt64, col.Type())
		require.False(t, col.IsNullValue())
		require.Equal(t, want, col.Int64())
	}
}

func TestStringStrictNulls(t *testing.T) {
	for _, expr := range []*Expression{
		callExpr("LOWER", callNull()), callExpr("UPPER", callNull()), callExpr("LENGTH", callNull()),
		callExpr("TRIM", callNull()), callExpr("TRIM", callText("x"), callNull()),
		callExpr("SUBSTR", callNull(), expressionInt(1)), callExpr("SUBSTR", callText("x"), callNull()),
		callExpr("SUBSTR", callText("x"), expressionInt(1), callNull()),
	} {
		col := stringCallConstant(t, expr)
		require.True(t, col.IsNullValue())
		want := vectorized.ColumnTypeString
		if expr.Function == "LENGTH" {
			want = vectorized.ColumnTypeInt64
		}
		require.Equal(t, want, col.Type())
	}
}

func TestStringSubstrBounds(t *testing.T) {
	s := callText("abcdef")
	for _, tc := range []struct {
		want          string
		start, length int64
	}{
		{"bcd", 2, 3},
		{"ab", 0, 3},
		{"ab", -1, 4},
		{"", -1, 2},
		{"", 0, 1},
		{"", 2, 0},
		{"abcdef", 1, 6},
		{"f", 6, 1},
		{"", 7, 1},
		{"", 10, 3},
		{"cdef", 3, 100},
		{"", math.MinInt64, 0},
		{"", math.MinInt64, math.MaxInt64},
		{"", math.MinInt64 + 1, math.MaxInt64},
		{"", math.MaxInt64, 1},
		{"", math.MaxInt64, math.MaxInt64},
		{"a", 2 - math.MaxInt64, math.MaxInt64},
		{"abcdef", 1, math.MaxInt64},
		{"bcdef", 2, math.MaxInt64},
		{"abcdef", 0, math.MaxInt64},
		{"abcdef", -1, math.MaxInt64},
	} {
		checkStringCall(t, callExpr("SUBSTR", s, expressionInt(tc.start), expressionInt(tc.length)), tc.want)
	}
	for start, want := range map[int64]string{math.MinInt64: "abcdef", -5: "abcdef", 0: "abcdef", 1: "abcdef", 6: "f", 7: "", math.MaxInt64: ""} {
		checkStringCall(t, callExpr("SUBSTR", s, expressionInt(start)), want)
	}
	checkStringCall(t, callExpr("SUBSTR", callText(""), expressionInt(1)), "")
	checkStringCall(t, callExpr("SUBSTR", callText("e\u0301😀"), expressionInt(2), expressionInt(1)), "\u0301")
}

func TestStringUTF8Boundaries(t *testing.T) {
	for padding := stringChunkSize - 3; padding <= stringChunkSize; padding++ {
		prefix := strings.Repeat("a", padding)
		input := prefix + "😀ȺZ"
		s := callText(input)
		require.EqualValues(t, padding+3, stringCallConstant(t, callExpr("LENGTH", s)).Int64())
		checkStringCall(t, callExpr("LOWER", s), prefix+"😀ⱥz")
		checkStringCall(t, callExpr("SUBSTR", s, expressionInt(int64(padding+1)), expressionInt(2)), "😀Ⱥ")
		checkStringCall(t, callExpr("CONCAT", s, s), input+input)
	}
}

func TestStringInvalidUTF8(t *testing.T) {
	for _, malformed := range []string{"\x80", "a\xc0\x80", "\xed\xa0\x80", "x\xf0\x9f", strings.Repeat("\x80", 8192), strings.Repeat("a", 4095) + "\xf0\x9fX\x80"} {
		bad := callText(malformed)
		for _, expr := range []*Expression{
			callExpr("LOWER", bad), callExpr("UPPER", bad), callExpr("LENGTH", bad), callExpr("TRIM", bad),
			callExpr("TRIM", bad, callText("")), callExpr("TRIM", callText(""), bad),
			callExpr("SUBSTR", bad, expressionInt(1), expressionInt(0)), callExpr("SUBSTR", bad, expressionInt(1), expressionInt(1)),
			callExpr("CONCAT", callNull(), callText("prefix"), bad),
		} {
			src, _ := textCallSource([]string{""})
			ctx, op := startCallOperator(t, src, nil, callPlan(expr))
			_, err := op.NextBatch(ctx)
			require.ErrorIs(t, err, ErrInvalidExpression)
			require.ErrorContains(t, err, "UTF-8")
			require.Equal(t, 1, src.closes)
		}
	}
}

func TestStringDynamicArguments(t *testing.T) {
	defs := []vectorized.ColumnDef{
		{Name: "s", Role: vectorized.RoleField, Type: vectorized.ColumnTypeString},
		{Name: "chars", Role: vectorized.RoleField, Type: vectorized.ColumnTypeString},
		{Name: "start", Role: vectorized.RoleField, Type: vectorized.ColumnTypeInt64},
		{Name: "length", Role: vectorized.RoleField, Type: vectorized.ColumnTypeInt64},
	}
	schema := vectorized.NewBatchSchema(defs)
	batch := &vectorized.RecordBatch{Schema: schema, Len: 4, Selection: []uint16{3, 0, 2}, Columns: []vectorized.Column{
		vectorized.NewColumnFromSlice(vectorized.ColumnTypeString, []string{"xé😀x", "\xff", " abc ", "猫猫xy猫"}),
		vectorized.NewColumnFromSlice(vectorized.ColumnTypeString, []string{"x", "\xff", "", "猫"}),
		vectorized.NewColumnFromSlice(vectorized.ColumnTypeInt64, []int64{2, 1, 0, -1}),
		vectorized.NewColumnFromSlice(vectorized.ColumnTypeInt64, []int64{2, -1, 3, 4}),
	}}
	column := func(i int) *Expression { return &Expression{Op: "column", Source: defs[i]} }
	plan := callPlan(callExpr("TRIM", column(0), column(1)), callExpr("SUBSTR", column(0), column(2), column(3)))
	src := &rawSource{schema: schema, batches: []*vectorized.RecordBatch{batch}}
	ctx, op := startCallOperator(t, src, nil, plan)
	result, err := op.NextBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, batch.Selection, result.Selection)
	require.Equal(t, []string{"é😀", "", " abc ", "xy"}, result.Columns[0].(*vectorized.TypedColumn[string]).Data())
	require.Equal(t, []string{"é😀", "", " a", "猫猫"}, result.Columns[1].(*vectorized.TypedColumn[string]).Data())
}

func TestStringSizeOverflow(t *testing.T) {
	size, err := checkedStringSize(math.MaxInt-1, 1)
	require.NoError(t, err)
	require.Equal(t, math.MaxInt, size)
	_, err = checkedStringSize(size, 1)
	require.ErrorIs(t, err, ErrInvalidExpression)
}

func TestStringParallelConstColumns(t *testing.T) {
	_, text := textCallSource()
	invalid := callExpr("UPPER", callText("\xff"))
	fallback := &Expression{Op: "coalesce", Args: []*Expression{callExpr("TRIM", text.Args[0]), invalid}}
	plan := callPlan(callExpr("LOWER", fallback))
	for _, prefix := range []string{"API", "ÉCHO", "Ⱥ", "服务"} {
		t.Run(prefix, func(t *testing.T) {
			t.Parallel()
			src, _ := textCallSource([]string{""}, []string{""})
			values := []string{prefix, prefix + "Z"}
			for i, value := range values {
				src.batches[i].Columns[0] = vectorized.NewConstString(" "+value+" ", 1)
			}
			ctx, op := startCallOperator(t, src, nil, plan)
			for _, value := range values {
				batch, err := op.NextBatch(ctx)
				require.NoError(t, err)
				require.Equal(t, strings.ToLower(value), batch.Columns[0].(*vectorized.TypedColumn[string]).Data()[0])
			}
			stats, _ := ExpressionStatistics(op)
			require.Zero(t, stats.ScalarEvaluations)
		})
	}
}
