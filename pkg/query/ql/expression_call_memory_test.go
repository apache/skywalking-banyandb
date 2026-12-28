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
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

func textCallSource(values ...[]string) (*rawSource, *Expression) {
	def := vectorized.ColumnDef{Name: "s", Role: vectorized.RoleField, Type: vectorized.ColumnTypeString}
	schema := vectorized.NewBatchSchema([]vectorized.ColumnDef{def})
	source := &rawSource{schema: schema}
	for _, rows := range values {
		column := vectorized.NewColumnFromSlice(vectorized.ColumnTypeString, rows)
		source.batches = append(source.batches, &vectorized.RecordBatch{Schema: schema, Columns: []vectorized.Column{column}, Len: len(rows)})
	}
	return source, callExpr("FN_TEXT", &Expression{Op: "column", Source: def})
}

func TestCallPayloadOwnership(t *testing.T) {
	rows := []string{"first", "borrowed"}
	src, expr := textCallSource(rows, []string{"a", "b"})
	constant := callExpr("FN_TEXT", callText("cached"))
	ctx, op := startCallOperator(t, src, testCallRegistry(t), callPlan(constant, expr))
	tracker := vectorized.QueryMemoryTracker(ctx, 0)
	initial := tracker.Used()
	batch, err := op.NextBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, "first", batch.Columns[1].(*vectorized.TypedColumn[string]).Data()[0])
	stats, _ := ExpressionStatistics(op)
	base := initial + int64(stats.BufferBytes)
	require.Equal(t, base+int64(len("cachedfirstborrowed")), tracker.Used())
	batch, err = op.NextBatch(ctx)
	require.NoError(t, err)
	require.Equal(t, "cached", batch.Columns[0].(*vectorized.ConstColumn).Str())
	require.Equal(t, base+int64(len("cachedab")), tracker.Used())
	require.Equal(t, []string{"first", "borrowed"}, rows)
	batch, err = op.NextBatch(ctx)
	require.NoError(t, err)
	require.Nil(t, batch)
	require.Equal(t, base+int64(len("cached")), tracker.Used())
	stats, _ = ExpressionStatistics(op)
	require.EqualValues(t, 1, stats.ScalarEvaluations)
	require.Nil(t, op.(*expressionOperator).outputs[1].inputs[0])
}

func TestCallBudgetFailures(t *testing.T) {
	registry := testCallRegistry(t)
	initial, expr := textCallSource([]string{"", ""})
	plan := callPlan(expr)
	ctx, op := startCallOperator(t, initial, registry, plan)
	tracker := vectorized.QueryMemoryTracker(ctx, 0)
	compiled := tracker.Used()
	_, err := op.NextBatch(ctx)
	require.NoError(t, err)
	buffered := tracker.Used()
	require.NoError(t, op.Close())
	for _, limit := range []int64{1, compiled - 1, buffered - 1, buffered + 4} {
		src, _ := textCallSource([]string{"abc", strings.Repeat("x", 4096)})
		limited := vectorized.WithQueryMemoryTracker(t.Context(), limit)
		budget := vectorized.QueryMemoryTracker(limited, 0)
		operator, wrapErr := WrapExpressionsWithRegistry(limited, src, plan, registry)
		if limit < compiled {
			require.ErrorIs(t, wrapErr, vectorized.ErrMemoryBudgetExceeded)
			require.Zero(t, src.pulls)
		} else {
			require.NoError(t, wrapErr)
			_, pullErr := operator.NextBatch(limited)
			require.ErrorIs(t, pullErr, vectorized.ErrMemoryBudgetExceeded)
			require.Equal(t, 1, src.closes)
			checkCallClosed(t, limited, src, operator)
		}
		require.Equal(t, 1, src.closes)
		require.Zero(t, budget.Used())
		require.LessOrEqual(t, budget.Peak(), limit)
	}
	// A query aborted during payload construction must not exhaust the next one.
	limited := vectorized.WithQueryMemoryTracker(t.Context(), buffered+4)
	for _, text := range []string{"oversized", "ok"} {
		src, _ := textCallSource([]string{text, ""})
		operator, wrapErr := WrapExpressionsWithRegistry(limited, src, plan, registry)
		require.NoError(t, wrapErr)
		_, pullErr := operator.NextBatch(limited)
		if text == "ok" {
			require.NoError(t, pullErr)
		} else {
			require.ErrorIs(t, pullErr, vectorized.ErrMemoryBudgetExceeded)
		}
		checkCallClosed(t, limited, src, operator)
	}
}

func TestCallBufferReplacementBudget(t *testing.T) {
	large := make([]string, 64)
	source, expr := textCallSource(large)
	registry := testCallRegistry(t)
	plan := callPlan(expr)
	ctx, op := startCallOperator(t, source, registry, plan)
	_, err := op.NextBatch(ctx)
	require.NoError(t, err)
	exact := vectorized.QueryMemoryTracker(ctx, 0).Used()
	require.NoError(t, op.Close())
	// The final capacity fits, but growing must also pay for the old buffer.
	small, _ := textCallSource([]string{""}, large)
	limited := vectorized.WithQueryMemoryTracker(t.Context(), exact)
	growing, err := WrapExpressionsWithRegistry(limited, small, plan, registry)
	require.NoError(t, err)
	_, err = growing.NextBatch(limited)
	require.NoError(t, err)
	_, err = growing.NextBatch(limited)
	require.ErrorIs(t, err, vectorized.ErrMemoryBudgetExceeded)
	checkCallClosed(t, limited, small, growing)
}

func TestCallCancellation(t *testing.T) {
	src, _ := rawFixture()
	plan := callPlan(callExpr("NUM", expressionValueColumn()))
	ctx, cancel := context.WithDeadline(t.Context(), time.Unix(0, 0))
	defer cancel()
	_, err := WrapExpressionsWithRegistry(ctx, src, plan, testCallRegistry(t))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 1, src.closes)

	d := testCallDescriptors()[0]
	active, stop := context.WithCancel(t.Context())
	defer stop()
	calls := 0
	d.NewKernel = testKernel(func(_ context.Context, row FunctionRow) error {
		calls++
		stop()
		row.SetInt64(row.Int64(0))
		return nil
	})
	functions, err := NewFunctionRegistry(d)
	require.NoError(t, err)
	src, _ = rawFixture()
	src.batches[0].Len = 4096
	src.batches[0].Columns[4] = vectorized.NewConstInt64(1, 4096)
	active = vectorized.WithQueryMemoryTracker(active, 1<<20)
	op, err := WrapExpressionsWithRegistry(active, src, plan, functions)
	require.NoError(t, err)
	_, err = op.NextBatch(active)
	require.ErrorIs(t, err, context.Canceled)
	require.Positive(t, calls)
	require.LessOrEqual(t, calls, 1024)
	require.Equal(t, 1, src.closes)
	checkCallClosed(t, active, src, op)
}

type callLease struct {
	query.BudgetLease
	rejection error
}

func (l callLease) Charge(bytes uint64) error {
	if bytes == 7 {
		return l.rejection
	}
	return nil
}

func TestCallLeaseRejection(t *testing.T) {
	lease := callLease{rejection: errors.New("lease exhausted")}
	ctx := vectorized.WithQueryMemoryTracker(query.WithBudgetLease(t.Context(), lease), 1<<20)
	src, expr := textCallSource([]string{"payload"})
	op, err := WrapExpressionsWithRegistry(ctx, src, callPlan(expr), testCallRegistry(t))
	require.NoError(t, err)
	require.NoError(t, op.Init(ctx))
	_, err = op.NextBatch(ctx)
	require.ErrorIs(t, err, lease.rejection)
	require.NotErrorIs(t, err, ErrInvalidExpression)
	checkCallClosed(t, ctx, src, op)
}
