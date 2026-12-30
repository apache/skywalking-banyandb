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
	"strings"
	"testing"
	"unicode/utf8"
	"unsafe"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

func TestStringPayloadLifetime(t *testing.T) {
	src, text := textCallSource([]string{"Ⱥ", "AB"}, []string{"unchanged", "Z"})
	cached := callExpr("CONCAT", callExpr("UPPER", callText("hi")), callNull(), callText("!"))
	ctx, op := startCallOperator(t, src, nil, callPlan(callExpr("LOWER", text.Args[0]), cached))
	tracker := vectorized.QueryMemoryTracker(ctx, 0)
	compiled := tracker.Used()
	// Both constant nodes retain their results. Their first evaluation must
	// preserve the preceding, nonconstant output's batch charge.
	for _, payload := range []string{"ⱥab", "z", ""} {
		batch, err := op.NextBatch(ctx)
		require.NoError(t, err)
		stats, _ := ExpressionStatistics(op)
		require.EqualValues(t, 2, stats.ScalarEvaluations)
		require.EqualValues(t, len(payload), op.(*expressionOperator).payloadBytes)
		require.Equal(t, compiled+int64(stats.BufferBytes)+int64(len("HI")+len("HI!")+len(payload)), tracker.Used())
		if payload == "" {
			require.Nil(t, batch)
			continue
		}
		require.Equal(t, "HI!", batch.Columns[1].(*vectorized.ConstColumn).Str())
	}
}

func TestStringSliceOwnership(t *testing.T) {
	padding := strings.Repeat(" ", 1<<20)
	for _, want := range []string{"api", strings.Repeat("猫", 4096)} {
		input := padding + want + padding
		src, text := textCallSource([]string{input})
		part := callExpr("SUBSTR", text.Args[0], expressionInt(int64(len(padding)+1)), expressionInt(int64(utf8.RuneCountInString(want))))
		ctx, op := startCallOperator(t, src, nil, callPlan(callExpr("TRIM", text.Args[0]), part))
		batch, err := op.NextBatch(ctx)
		require.NoError(t, err)
		require.EqualValues(t, 2*len(want), op.(*expressionOperator).payloadBytes)
		for _, col := range batch.Columns {
			got := col.(*vectorized.TypedColumn[string]).Data()[0]
			require.Equal(t, want, got)
			// Compare to the only matching interior slice, not the base of the padding.
			require.NotSame(t, unsafe.StringData(input[len(padding):]), unsafe.StringData(got))
		}
	}
}

func TestStringBorrowedAllocations(t *testing.T) {
	var cutset strings.Builder
	for r := '一'; r < '一'+100; r++ {
		cutset.WriteRune(r)
	}
	input := strings.Repeat("hé😀", 1024)
	_, text := textCallSource()
	s := text.Args[0]
	for _, expr := range []*Expression{
		callExpr("LENGTH", s), callExpr("LOWER", s), callExpr("SUBSTR", s, expressionInt(1)),
		callExpr("TRIM", s), callExpr("TRIM", s, callText("xy")), callExpr("TRIM", s, callText("猫")), callExpr("TRIM", s, callText(cutset.String())),
	} {
		t.Run(string(expr.Function), func(t *testing.T) {
			// Measure the compiled expression separately from the output column wrapper.
			src, _ := textCallSource([]string{input})
			ctx, op := startCallOperator(t, src, nil, callPlan(expr))
			node := op.(*expressionOperator).outputs[0]
			var value *expressionVector
			allocs := testing.AllocsPerRun(100, func() {
				var err error
				value, err = node.eval(ctx, src.batches[0], nil)
				if err != nil {
					t.Fatal(err)
				}
			})
			require.Zero(t, allocs)
			require.Zero(t, op.(*expressionOperator).payloadBytes)
			if expr.Function == "LENGTH" {
				require.EqualValues(t, utf8.RuneCountInString(input), value.intAt(0))
				return
			}
			require.Same(t, unsafe.StringData(input), unsafe.StringData(value.stringAt(0)))
		})
	}
}

func TestStringPayloadBudget(t *testing.T) {
	_, text := textCallSource()
	s := text.Args[0]
	for _, tc := range []struct {
		expr          *Expression
		input, output string
	}{
		{callExpr("LOWER", s), "Ⱥ", "ⱥ"},
		{callExpr("UPPER", s), "ɐ", "Ɐ"},
		{callExpr("CONCAT", s, callNull(), s), strings.Repeat("中", 1<<14), strings.Repeat("中", 1<<15)},
		{callExpr("SUBSTR", s, expressionInt(2)), "xab", "ab"},
		{callExpr("TRIM", s), " ab ", "ab"},
	} {
		t.Run(string(tc.expr.Function), func(t *testing.T) {
			plan := callPlan(callExpr("UPPER", callText("cache")), tc.expr)
			src, _ := textCallSource([]string{"", ""})
			ctx, op := startCallOperator(t, src, nil, plan)
			_, err := op.NextBatch(ctx)
			require.NoError(t, err)
			base := vectorized.QueryMemoryTracker(ctx, 0).Used()
			exact := base + 2*int64(len(tc.output))
			rows := []string{tc.input, tc.input}
			checkStringBudget(vectorized.WithQueryMemoryTracker(t.Context(), exact), t, plan, rows, false)
			limited := vectorized.WithQueryMemoryTracker(t.Context(), exact-1)
			checkStringBudget(limited, t, plan, rows, true)
			require.Equal(t, base+int64(len(tc.output)), vectorized.QueryMemoryTracker(limited, 0).Peak())
			checkStringBudget(limited, t, plan, []string{tc.input, ""}, false)
		})
	}
}

func checkStringBudget(ctx context.Context, t *testing.T, plan *ExpressionPlan, rows []string, reject bool) {
	t.Helper()
	src, _ := textCallSource(rows)
	op, err := WrapExpressions(ctx, src, plan)
	require.NoError(t, err)
	require.NoError(t, op.Init(ctx))
	_, err = op.NextBatch(ctx)
	if reject {
		require.ErrorIs(t, err, vectorized.ErrMemoryBudgetExceeded)
		require.NotErrorIs(t, err, ErrInvalidExpression)
		require.Equal(t, 1, src.closes)
	} else {
		require.NoError(t, err)
	}
	checkCallClosed(ctx, t, src, op)
	require.Zero(t, op.(*expressionOperator).payloadBytes)
}

func TestStringLeaseRejection(t *testing.T) {
	lease := callLease{rejection: errors.New("lease exhausted")}
	ctx := vectorized.WithQueryMemoryTracker(query.WithBudgetLease(t.Context(), lease), 1<<20)
	src, text := textCallSource([]string{"abc"})
	op, err := WrapExpressions(ctx, src, callPlan(callExpr("CONCAT", text.Args[0], callText("defg"))))
	require.NoError(t, err)
	require.NoError(t, op.Init(ctx))
	_, err = op.NextBatch(ctx)
	require.ErrorIs(t, err, lease.rejection)
	require.NotErrorIs(t, err, ErrInvalidExpression)
	checkCallClosed(ctx, t, src, op)
}

// Cancel deterministically during a long single-row scan or after the
// output reservation, when a copy must check cancellation on its own.
type stringCancelContext struct {
	context.Context
	op        *expressionOperator
	cancel    context.CancelFunc
	remaining int
	writing   bool
}

func (c *stringCancelContext) Err() error {
	if (c.op.payloadBytes > 0) == c.writing {
		c.remaining--
		if c.remaining == 0 {
			c.cancel()
		}
	}
	return c.Context.Err()
}

func TestStringLongRowCancellation(t *testing.T) {
	input := " " + strings.Repeat("Ab猫", 1<<15) + " "
	_, text := textCallSource()
	s := text.Args[0]
	for _, expr := range []*Expression{
		callExpr("LENGTH", s), callExpr("LOWER", s), callExpr("UPPER", s),
		callExpr("TRIM", s), callExpr("SUBSTR", s, expressionInt(2)), callExpr("CONCAT", s, callText("!")),
	} {
		t.Run(string(expr.Function), func(t *testing.T) {
			src, _ := textCallSource([]string{input})
			ctx, op := startCallOperator(t, src, nil, callPlan(expr))
			active, cancel := context.WithCancel(ctx)
			defer cancel()
			stop := &stringCancelContext{Context: active, op: op.(*expressionOperator), cancel: cancel, writing: expr.Function != "LENGTH", remaining: 12}
			_, err := op.NextBatch(stop)
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, 1, src.closes)
			require.Zero(t, stop.op.payloadBytes)
			require.Zero(t, vectorized.QueryMemoryTracker(ctx, 0).Used())
		})
	}
}
