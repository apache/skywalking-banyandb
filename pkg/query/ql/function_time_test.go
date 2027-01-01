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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

func timeLiteral(nanos int64) *Expression {
	return &Expression{Op: "literal", Type: ExpressionTimestamp, Literal: ExpressionScalar{Int64: nanos}}
}

func instantNanos(t *testing.T, text string) int64 {
	t.Helper()
	instant, err := time.Parse(time.RFC3339Nano, text)
	require.NoError(t, err)
	return instant.UnixNano()
}

func timeScalar(t *testing.T, expr *Expression, typ ExpressionType) *vectorized.ConstColumn {
	t.Helper()
	resolved, err := ResolveExpression(expr)
	require.NoError(t, err)
	require.Equal(t, typ, resolved.Type)
	src, _ := rawFixture()
	ctx, op := startCallOperator(t, src, nil, callPlan(resolved))
	batch, err := op.NextBatch(ctx)
	require.NoError(t, err)
	column, ok := vectorized.AsConst(batch.Columns[0])
	require.True(t, ok)
	return column
}

func TestDateTruncCalendar(t *testing.T) {
	for _, tc := range []struct{ unit, want string }{
		{"second", "2024-02-29T23:59:59Z"},
		{"MiNuTe", "2024-02-29T23:59:00Z"},
		{"hour", "2024-02-29T23:00:00Z"},
		{"day", "2024-02-29T00:00:00Z"},
		{"week", "2024-02-26T00:00:00Z"},
		{"month", "2024-02-01T00:00:00Z"},
		{"YEAR", "2024-01-01T00:00:00Z"},
	} {
		ts := timeLiteral(instantNanos(t, "2024-02-29T23:59:59.987654321Z"))
		result := timeScalar(t, callExpr("date_trunc", callText(tc.unit), ts), ExpressionTimestamp)
		require.Equal(t, instantNanos(t, tc.want), result.Int64(), tc.unit)
	}
}

func TestDateTruncZonedBoundaries(t *testing.T) {
	const ny = "America/New_York"
	for _, tc := range []struct{ unit, zone, input, want string }{
		{"hour", ny, "2024-03-10T06:30:00Z", "2024-03-10T06:00:00Z"},
		{"hour", ny, "2024-03-10T07:30:00Z", "2024-03-10T07:00:00Z"},
		{"hour", ny, "2024-11-03T05:30:00Z", "2024-11-03T05:00:00Z"},
		{"hour", ny, "2024-11-03T06:30:00Z", "2024-11-03T06:00:00Z"},
		{"minute", ny, "2024-11-03T06:30:42.75Z", "2024-11-03T06:30:00Z"},
		{"second", ny, "2024-11-03T05:30:42.75Z", "2024-11-03T05:30:42Z"},
		{"day", ny, "2024-03-10T18:00:00Z", "2024-03-10T05:00:00Z"},
		{"day", ny, "2024-03-11T18:00:00Z", "2024-03-11T04:00:00Z"},
		{"day", ny, "2024-11-03T18:00:00Z", "2024-11-03T04:00:00Z"},
		{"day", ny, "2024-11-04T18:00:00Z", "2024-11-04T05:00:00Z"},
		{"week", ny, "2024-03-10T18:00:00Z", "2024-03-04T05:00:00Z"},
		{"week", ny, "2024-03-11T04:00:00Z", "2024-03-11T04:00:00Z"},
		{"month", ny, "2024-03-31T20:00:00Z", "2024-03-01T05:00:00Z"},
		{"year", "Asia/Shanghai", "2023-12-31T20:00:00Z", "2023-12-31T16:00:00Z"},
		{"hour", "Asia/Kolkata", "2026-01-01T00:15:00Z", "2025-12-31T23:30:00Z"},
		{"hour", "Asia/Kathmandu", "2026-01-01T00:30:00Z", "2026-01-01T00:15:00Z"},
		{"hour", "Australia/Lord_Howe", "2024-04-06T15:15:00Z", "2024-04-06T14:30:00Z"},
	} {
		ts := timeLiteral(instantNanos(t, tc.input))
		expr := callExpr("DATE_TRUNC", callText(tc.unit), ts, callText(tc.zone))
		require.Equal(t, instantNanos(t, tc.want), timeScalar(t, expr, ExpressionTimestamp).Int64(), tc)
	}
}

func TestDateTruncMidnightTransitions(t *testing.T) {
	for _, tc := range []struct{ unit, zone, input, want string }{
		{"day", "America/Santiago", "2024-09-08T15:00:00Z", "2024-09-08T04:00:00Z"},
		{"week", "America/Asuncion", "1990-10-04T12:00:00Z", "1990-10-01T04:00:00Z"},
		{"month", "America/Asuncion", "2023-10-15T15:00:00Z", "2023-10-01T04:00:00Z"},
		{"year", "America/Lima", "1994-06-01T12:00:00Z", "1994-01-01T05:00:00Z"},
		{"year", "Asia/Kathmandu", "1986-06-01T12:00:00Z", "1985-12-31T18:30:00Z"},
		{"day", "Asia/Amman", "2021-10-28T21:30:00Z", "2021-10-28T21:00:00Z"},
		{"day", "Asia/Amman", "2021-10-28T22:30:00Z", "2021-10-28T21:00:00Z"},
	} {
		t.Run(tc.unit+"/"+tc.zone+"/"+tc.input, func(t *testing.T) {
			input := instantNanos(t, tc.input)
			truncate := func(nanos int64) int64 {
				expr := callExpr("DATE_TRUNC", callText(tc.unit), timeLiteral(nanos), callText(tc.zone))
				return timeScalar(t, expr, ExpressionTimestamp).Int64()
			}
			got := truncate(input)
			require.Equal(t, instantNanos(t, tc.want), got)
			require.LessOrEqual(t, got, input)
			require.Equal(t, got, truncate(got))
		})
	}
}

func TestDatePartFields(t *testing.T) {
	ts := timeLiteral(instantNanos(t, "2024-02-29T23:59:59.987654321Z"))
	for _, tc := range []struct {
		field         string
		utc, shanghai int64
	}{
		{"YEAR", 2024, 2024},
		{"quarter", 1, 1},
		{"month", 2, 3},
		{"week", 9, 9},
		{"day", 29, 1},
		{"doy", 60, 61},
		{"dow", 4, 5},
		{"hour", 23, 7},
		{"minute", 59, 59},
		{"second", 59, 59},
		{"milliSecond", 59987, 59987},
		{"epoch", 1709251199, 1709251199},
	} {
		utc := callExpr("DATE_PART", callText(tc.field), ts)
		zoned := callExpr("date_part", callText(tc.field), ts, callText("Asia/Shanghai"))
		require.Equal(t, tc.utc, timeScalar(t, utc, ExpressionInt).Int64(), tc.field)
		require.Equal(t, tc.shanghai, timeScalar(t, zoned, ExpressionInt).Int64(), tc.field)
	}
	for _, tc := range []struct {
		field, date string
		want        int64
	}{
		{"year", "2021-01-01", 2021},
		{"week", "2021-01-01", 53},
		{"week", "2021-01-04", 1},
		{"dow", "2024-03-02", 6},
		{"dow", "2024-03-03", 0},
		{"doy", "2024-12-31", 366},
		{"quarter", "2024-04-01", 2},
		{"quarter", "2024-07-01", 3},
		{"quarter", "2024-10-01", 4},
	} {
		value := timeLiteral(instantNanos(t, tc.date+"T00:00:00Z"))
		expr := callExpr("DATE_PART", callText(tc.field), value, callText("UTC"))
		require.Equal(t, tc.want, timeScalar(t, expr, ExpressionInt).Int64(), tc)
	}
	require.EqualValues(t, -1, timeScalar(t, callExpr("DATE_PART", callText("epoch"), timeLiteral(-1)), ExpressionInt).Int64())
	require.EqualValues(t, 59999, timeScalar(t, callExpr("DATE_PART", callText("millisecond"), timeLiteral(-1)), ExpressionInt).Int64())
}

func TestDateTruncFixedBucketEquivalence(t *testing.T) {
	for _, tc := range []struct {
		unit  string
		width time.Duration
	}{{"second", time.Second}, {"minute", time.Minute}, {"hour", time.Hour}, {"day", 24 * time.Hour}} {
		width := int64(tc.width)
		values := []int64{-width - 1, -width, -1, 0, 1, width - 1, width, math.MaxInt64}
		batch := timeBenchBatch(len(values), false)
		batch.Columns[0] = vectorized.NewColumnFromSlice(vectorized.ColumnTypeInt64, values)
		src := &rawSource{schema: batch.Schema, batches: []*vectorized.RecordBatch{batch}}
		ts := &Expression{Op: "column", Source: src.schema.Columns[0]}
		expr := callExpr("DATE_TRUNC", callText(tc.unit), ts)
		bucket := &Expression{Op: "time_bucket", Args: []*Expression{ts}, Literal: ExpressionScalar{Int64: width}}
		ctx, op := startCallOperator(t, src, nil, callPlan(expr, bucket))
		out, err := op.NextBatch(ctx)
		require.NoError(t, err)
		require.Equal(t, out.Columns[1].(*vectorized.TypedColumn[int64]).Data(), out.Columns[0].(*vectorized.TypedColumn[int64]).Data(), tc.unit)
	}
}

func TestDateTruncUnderflow(t *testing.T) {
	for _, unit := range []string{"second", "minute", "hour", "day", "week", "month", "year"} {
		expr := callExpr("DATE_TRUNC", callText(unit), timeLiteral(math.MinInt64))
		src, _ := rawFixture()
		ctx, op := startCallOperator(t, src, nil, callPlan(expr))
		_, err := op.NextBatch(ctx)
		require.ErrorIs(t, err, ErrInvalidExpression, unit)
	}
}

func TestTimeFunctionBindingErrors(t *testing.T) {
	ts := timeLiteral(0)
	for _, expr := range []*Expression{
		callExpr("DATE_TRUNC", callText("hour")), callExpr("TZ", ts), callExpr("TZ", ts, callText("UTC"), callNull()),
		callExpr("DATE_PART", callText("day"), expressionInt(1)), callExpr("DATE_PART", callText("epoch"), ts, callText("Unknown/Name")),
		callExpr("DATE_TRUNC", callNull(), callNull(), callText("Local")), callExpr("DATE_TRUNC", callText("week "), ts),
		callExpr("DATE_PART", callText(""), callNull()), callExpr("TZ", ts, callText("utc")), callExpr("TZ", ts, callText("")),
		callExpr("TZ", ts, &Expression{Op: "literal", Type: ExpressionStringArray}),
		callExpr("DATE_TRUNC", callText("day"), callExpr("TZ", ts, callText("UTC"))),
	} {
		_, err := ResolveExpression(expr)
		require.ErrorIs(t, err, ErrInvalidExpression, expr.Function)
	}
}

func TestTimeFunctionStrictNulls(t *testing.T) {
	for _, tc := range []struct {
		expr *Expression
		typ  ExpressionType
	}{
		{callExpr("DATE_TRUNC", callNull(), timeLiteral(0)), ExpressionTimestamp},
		{callExpr("DATE_TRUNC", callText("day"), callNull()), ExpressionTimestamp},
		{callExpr("DATE_TRUNC", callText("day"), timeLiteral(0), callNull()), ExpressionTimestamp},
		{callExpr("DATE_PART", callNull(), timeLiteral(0)), ExpressionInt},
		{callExpr("DATE_PART", callText("epoch"), callNull()), ExpressionInt},
		{callExpr("DATE_PART", callText("epoch"), timeLiteral(0), callNull()), ExpressionInt},
		{callExpr("TZ", callNull(), callText("UTC")), ExpressionString},
		{callExpr("TZ", timeLiteral(0), callNull()), ExpressionString},
	} {
		require.True(t, timeScalar(t, tc.expr, tc.typ).IsNull(0))
	}
}

func TestTimeZoneFormatAndSelection(t *testing.T) {
	for _, tc := range []struct{ zone, want string }{
		{"UTC", "2026-01-01T00:00:00Z"},
		{"Asia/Shanghai", "2026-01-01T08:00:00+08:00"},
		{"Asia/Kolkata", "2026-01-01T05:30:00+05:30"},
	} {
		ts := timeLiteral(instantNanos(t, "2026-01-01T00:00:00Z"))
		require.Equal(t, tc.want, timeScalar(t, callExpr("tz", ts, callText(tc.zone)), ExpressionString).Str())
	}
	src, _ := rawFixture()
	col := src.batches[0].Columns[0].(*vectorized.TypedColumn[int64])
	col.SetAt(0, instantNanos(t, "1900-01-01T00:00:00Z"))
	col.MarkNullAt(2)
	src.batches[0].Selection = []uint16{2, 1}
	ts := &Expression{Op: "column", Source: src.schema.Columns[0]}
	expr := callExpr("TZ", ts, callText("Europe/Paris"))
	guard := &Expression{Op: "coalesce", Args: []*Expression{callText("ok"), expr}}
	second := *src.batches[0]
	second.Selection = nil
	src.batches = append(src.batches, &second)
	ctx, op := startCallOperator(t, src, nil, callPlan(guard, expr))
	batch, err := op.NextBatch(ctx)
	require.NoError(t, err)
	require.True(t, batch.Columns[1].IsNull(2))
	require.Equal(t, "1970-01-01T01:00:01+01:00", batch.Columns[1].(*vectorized.TypedColumn[string]).Data()[1])
	_, err = op.NextBatch(ctx)
	require.ErrorIs(t, err, ErrInvalidExpression)
	require.ErrorContains(t, err, "561 seconds")
}
