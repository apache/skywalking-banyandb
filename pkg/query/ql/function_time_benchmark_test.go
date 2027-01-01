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
	"testing"
	"time"

	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

// The first two instants fall in the repeated hour in Newfoundland, with
// different half-hour offsets. Include a negative instant and an ISO year boundary.
func timeBenchBatch(size int, selected bool) *vectorized.RecordBatch {
	instants := [...]int64{1730607300_123456789, 1730610900_000000000, -1, 1609459200_000000000, 1709251199_000000000}
	def := vectorized.ColumnDef{Name: "time", Type: vectorized.ColumnTypeInt64, Role: vectorized.RoleTimestamp}
	batch := vectorized.NewRecordBatch(vectorized.NewBatchSchema([]vectorized.ColumnDef{def}), size)
	column := batch.Columns[0].(*vectorized.TypedColumn[int64])
	for row := range size {
		if selected && row%2 == 0 {
			batch.Selection = append(batch.Selection, uint16(row))
		}
		if selected && row%4 == 2 {
			column.AppendNull()
		} else {
			column.Append(instants[row%len(instants)])
		}
	}
	batch.Len = size
	return batch
}

func timeBenchFixtures(tb testing.TB, size int) []expressionBenchFixture {
	tb.Helper()
	zone, err := time.LoadLocation("America/St_Johns")
	if err != nil {
		tb.Fatal(err)
	}
	dense := timeBenchBatch(size, false)
	ts := &Expression{Op: "column", Source: dense.Schema.Columns[0]}
	first := dense.Columns[0].(*vectorized.TypedColumn[int64]).Data()[0]
	literal := &Expression{Op: "literal", Type: ExpressionTimestamp, Literal: ExpressionScalar{Int64: first}}
	z := callText(zone.String())
	fixtures := []expressionBenchFixture{
		{kind: "date_trunc_utc_hour", expression: callExpr("DATE_TRUNC", callText("hour"), ts), zone: time.UTC, resultType: ExpressionTimestamp},
		{kind: "date_trunc_utc_month", expression: callExpr("DATE_TRUNC", callText("month"), ts), zone: time.UTC, resultType: ExpressionTimestamp},
		{kind: "date_trunc_zoned_hour", expression: callExpr("DATE_TRUNC", callText("hour"), ts, z), zone: zone, resultType: ExpressionTimestamp},
		{
			kind: "date_trunc_selected_nulls", expression: callExpr("DATE_TRUNC", callText("hour"), ts, z),
			batch: timeBenchBatch(size, true), zone: zone, resultType: ExpressionTimestamp,
		},
		{kind: "date_part_epoch", expression: callExpr("DATE_PART", callText("epoch"), ts), zone: time.UTC, resultType: ExpressionInt},
		{kind: "date_part_iso_week", expression: callExpr("DATE_PART", callText("week"), ts), zone: time.UTC, resultType: ExpressionInt},
		{kind: "date_part_zoned_hour", expression: callExpr("DATE_PART", callText("hour"), ts, z), zone: zone, resultType: ExpressionInt},
		{kind: "tz_repeated_zone", expression: callExpr("TZ", ts, z), zone: zone, resultType: ExpressionString},
		{kind: "tz_constant", expression: callExpr("TZ", literal, z), zone: zone, resultType: ExpressionString, scalars: 1},
	}
	for i := range fixtures {
		fixtures[i].functions = DefaultFunctionRegistry()
		if fixtures[i].batch == nil {
			fixtures[i].batch = dense
		}
	}
	return fixtures
}

// Keep IANA lookup outside the scalar timing loop, just like the compiled path.
func evalTimeBenchCall(expr *Expression, batch *vectorized.RecordBatch, row int, zone *time.Location) expressionBenchCell {
	index := 1
	if expr.Function == "TZ" {
		index = 0
	}
	cell := evalExpressionBenchScalar(expr.Args[index], batch, row)
	if cell.null {
		return cell
	}
	instant := time.Unix(0, cell.integer).In(zone)
	switch expr.Function {
	case "TZ":
		return expressionBenchCell{text: instant.Format(time.RFC3339Nano), typ: ExpressionString}
	case "DATE_TRUNC":
		if expr.Args[0].Literal.String == "month" {
			start := time.Date(instant.Year(), instant.Month(), 1, 0, 0, 0, 0, zone)
			return expressionBenchCell{integer: start.UnixNano(), typ: ExpressionTimestamp}
		}
		_, offset := instant.Zone()
		shift := time.Duration(offset) * time.Second
		start := instant.Add(shift).Truncate(time.Hour).Add(-shift)
		return expressionBenchCell{integer: start.UnixNano(), typ: ExpressionTimestamp}
	default:
		return expressionBenchCell{integer: timeBenchPart(expr.Args[0].Literal.String, instant), typ: ExpressionInt}
	}
}

func timeBenchPart(field string, instant time.Time) int64 {
	switch field {
	case "epoch":
		return instant.Unix()
	case "week":
		_, week := instant.ISOWeek()
		return int64(week)
	case "hour":
		return int64(instant.Hour())
	default:
		panic("unknown benchmark time field")
	}
}

// Check both implementations against fixed answers, retaining nanosecond precision.
func timeBenchInteger(kind string, row int) int64 {
	i := row % 5
	switch kind {
	case "date_trunc_utc_hour":
		return [...]int64{1730606400, 1730610000, -3600, 1609459200, 1709247600}[i] * 1e9
	case "date_trunc_utc_month":
		return [...]int64{1730419200, 1730419200, -2678400, 1609459200, 1706745600}[i] * 1e9
	case "date_trunc_zoned_hour", "date_trunc_selected_nulls":
		return [...]int64{1730604600, 1730608200, -1800, 1609457400, 1709249400}[i] * 1e9
	case "date_part_epoch":
		return [...]int64{1730607300, 1730610900, -1, 1609459200, 1709251199}[i]
	case "date_part_iso_week":
		return [...]int64{44, 44, 1, 53, 9}[i]
	case "date_part_zoned_hour":
		return [...]int64{1, 1, 20, 20, 20}[i]
	default:
		panic("unknown benchmark time call")
	}
}

func timeBenchMatches(kind string, column vectorized.Column, row int) bool {
	if column.Type() == vectorized.ColumnTypeInt64 {
		return column.(*vectorized.TypedColumn[int64]).Data()[row] == timeBenchInteger(kind, row)
	}
	expected := [...]string{
		"2024-11-03T01:45:00.123456789-02:30", "2024-11-03T01:45:00-03:30", "1969-12-31T20:29:59.999999999-03:30",
		"2020-12-31T20:30:00-03:30", "2024-02-29T20:29:59-03:30",
	}
	if constant, ok := vectorized.AsConst(column); ok {
		return kind == "tz_constant" && constant.Str() == expected[0]
	}
	i := row % len(expected)
	if kind == "tz_constant" {
		i = 0
	}
	return column.(*vectorized.TypedColumn[string]).Data()[row] == expected[i]
}

func validateTimeBench(tb testing.TB, fixture expressionBenchFixture, column vectorized.Column) {
	tb.Helper()
	expectedType := vectorized.ColumnTypeInt64
	if fixture.resultType == ExpressionString {
		expectedType = vectorized.ColumnTypeString
	}
	if column.Type() != expectedType || column.Len() != fixture.batch.Len {
		tb.Fatal("unexpected date/time output type or length")
	}
	for pos := range fixture.batch.ActiveLen() {
		row := pos
		if fixture.batch.Selection != nil {
			row = int(fixture.batch.Selection[pos])
		}
		if column.IsNull(row) != fixture.batch.Columns[0].IsNull(row) {
			tb.Fatalf("row %d has unexpected NULL status", row)
		}
		if !column.IsNull(row) && !timeBenchMatches(fixture.kind, column, row) {
			tb.Fatalf("row %d has unexpected result for %s", row, fixture.kind)
		}
	}
}

func TestTimeBenchmarkFixtures(t *testing.T) {
	for _, fixture := range timeBenchFixtures(t, 1024) {
		t.Run(fixture.kind, func(t *testing.T) {
			resolved, err := ResolveExpression(fixture.expression)
			if err != nil {
				t.Fatal(err)
			}
			if resolved.Type != fixture.resultType {
				t.Fatalf("result type %d, want %d", resolved.Type, fixture.resultType)
			}
			startExpressionBench(t, fixture)
			result := newExpressionBenchResult(fixture.resultType, fixture.batch.Len)
			validateTimeBench(t, fixture, runExpressionBenchScalar(fixture, result))
		})
	}
}
