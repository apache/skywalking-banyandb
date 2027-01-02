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
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package bydbql

import (
	"context"
	"strings"
	"testing"

	"github.com/apache/skywalking-banyandb/bydbctl/internal/tui/session"
)

func TestSemanticValidatorRequiresTimeClause(t *testing.T) {
	validator := NewSemanticValidator()
	schema := &session.SchemaSnapshot{Type: session.ResourceTypeMeasure}
	report, validateErr := validator.Validate(context.Background(), "SELECT * FROM MEASURE service_latency IN production LIMIT 10", schema)
	if validateErr != nil {
		t.Fatalf("Validate returned error: %v", validateErr)
	}
	if report.Valid {
		t.Fatal("expected missing TIME clause to be invalid")
	}
	if !strings.Contains(report.Message, "TIME clause") {
		t.Fatalf("unexpected message: %s", report.Message)
	}
}

func TestSemanticValidatorRequiresLimitClause(t *testing.T) {
	validator := NewSemanticValidator()
	schema := &session.SchemaSnapshot{Type: session.ResourceTypeMeasure}
	report, validateErr := validator.Validate(context.Background(), "SELECT * FROM MEASURE service_latency IN production TIME > '-30m'", schema)
	if validateErr != nil {
		t.Fatalf("Validate returned error: %v", validateErr)
	}
	if report.Valid {
		t.Fatal("expected missing LIMIT clause to be invalid")
	}
	if !strings.Contains(report.Message, "LIMIT clause") {
		t.Fatalf("unexpected message: %s", report.Message)
	}
}

func TestSemanticValidatorQueryBounds(t *testing.T) {
	const (
		wantTime  = "TIME clause is required for MEASURE, STREAM, TRACE, and SHOW TOP queries"
		wantLimit = "LIMIT clause is required for SELECT queries"
		measure   = "SELECT * FROM MEASURE m IN g "
		stream    = "SELECT * FROM STREAM s IN g "
		trace     = "SELECT * FROM TRACE sw_trace IN sw_trace "
		property  = "SELECT * FROM PROPERTY p IN g "
		showTop   = "SHOW TOP 5 FROM MEASURE m IN g "
		selectTop = "SELECT TOP 5 latency DESC FROM MEASURE m IN g "
		recent    = "TIME > '-1h' "
	)
	noActiveSchema := &session.SchemaSnapshot{}
	metrics := &session.SchemaSnapshot{Type: session.ResourceTypeMeasure, Tags: []string{"service_id"}, Fields: []string{"latency"}}
	logs := &session.SchemaSnapshot{
		Type:    session.ResourceTypeStream,
		Tags:    []string{"service_id", "time"},
		Columns: []session.SchemaColumn{{Name: "service_id", Kind: session.SchemaColumnTag}, {Name: "time", Kind: session.SchemaColumnTag}},
	}
	traces := traceSchema()
	properties := &session.SchemaSnapshot{Type: session.ResourceTypeProperty}
	top := &session.SchemaSnapshot{
		Type:       session.ResourceTypeTopN,
		Tags:       []string{"service_id"},
		EntityTags: []string{"service_id"},
		Columns:    []session.SchemaColumn{{Name: "service_id", Kind: session.SchemaColumnEntityTag}},
	}
	validator := NewSemanticValidator()
	for _, tc := range []struct {
		schema           *session.SchemaSnapshot
		query, wantError string
	}{
		{noActiveSchema, measure + "WHERE time >= '2026-01-01T00:00:00Z' LIMIT 10", ""},
		{noActiveSchema, "select * from measure m in g where time >= ? limit ?", ""},
		{noActiveSchema, "SELECT * FROM g.m WHERE time >= ? AND latency::FIELD > 1 LIMIT 10", ""},
		{noActiveSchema, measure + "WHERE time >= ?", wantLimit},
		{noActiveSchema, measure + "WHERE service_id = 'TIME' LIMIT 10", wantTime},
		{noActiveSchema, selectTop + "WHERE time >= ? LIMIT 10", wantTime},
		{noActiveSchema, stream + "WHERE time >= ? LIMIT 10", wantTime},
		{metrics, measure + recent + "LIMIT ?", ""},
		{metrics, measure + "WHERE time >= ? LIMIT ?", ""},
		{metrics, measure + "WHERE time >= ? AND latency::FIELD > 1 LIMIT ?", ""},
		{metrics, measure + "WHERE DATE_PART('hour', time) >= 9 LIMIT 10", wantTime},
		{metrics, measure + "WHERE DATE_PART('hour', time) >= 9 AND time >= ? AND time < ? LIMIT 10", ""},
		{metrics, measure + recent + "WHERE DATE_PART('hour', time) >= 9 LIMIT 10", ""},
		{metrics, measure + recent + "WHERE DATE_PART('hour', time) >= 9", wantLimit},
		{metrics, measure + recent + "WHERE service_id = 'LIMIT 10'", wantLimit},
		{metrics, measure + recent + "LIMIT 0", ""},
		{metrics, measure + recent + "OFFSET ?", wantLimit},
		{metrics, measure + "WHERE missing = 'TIME'", wantTime},
		{metrics, measure + recent + "WHERE missing = 'LIMIT 10'", wantLimit},
		{metrics, measure + `WHERE "time" >= 100 LIMIT 10`, wantTime},
		{metrics, selectTop + recent + "LIMIT ?", ""},
		{metrics, selectTop + recent, wantLimit},
		{metrics, selectTop + "WHERE time >= 100 LIMIT 5", wantTime},
		{logs, stream + recent + "LIMIT ?", ""},
		{logs, stream + "TIME BETWEEN ? AND ? LIMIT ? OFFSET ?", ""},
		{logs, stream + recent + "WHERE service_id = 'LIMIT 10'", wantLimit},
		{logs, stream + "WHERE service_id = 'TIME' LIMIT 10", wantTime},
		{logs, stream + "WHERE service_id = 'TIME LIMIT 10'", wantTime},
		{logs, stream + recent + "WHERE service_id = 'TIME LIMIT 10' LIMIT 5", ""},
		{logs, "SELECT time FROM STREAM s IN g LIMIT 10", wantTime},
		{logs, `SELECT "time" FROM STREAM s IN g LIMIT 10`, wantTime},
		{logs, stream + "ORDER BY TIME DESC LIMIT 10", wantTime},
		{logs, stream + "WHERE time >= 100 LIMIT 10", wantTime},
		{logs, stream + recent + "OFFSET 10", wantLimit},
		{logs, stream + recent + "LIMIT 0", ""},
		{logs, stream + recent + "LIMIT -1", ""}, // The core transformer checks the numeric range.
		{logs, stream + "time >= ?\nLiMiT 10 OFFSET 5", ""},
		{traces, trace + recent + "ORDER BY start_time DESC LIMIT ?", ""},
		{traces, trace + recent + "ORDER BY start_time DESC LIMIT 0", ""},
		{traces, trace + "WHERE trace_id = 'TIME' LIMIT 10", wantTime},
		{traces, trace + recent + "WHERE trace_id = 'LIMIT 10'", wantLimit},
		{properties, property + "LIMIT ?", ""},
		{properties, property + "LIMIT 0", ""},
		{properties, property + "WHERE ID = 'LIMIT 10'", wantLimit},
		{top, showTop + recent + "ORDER BY DESC", ""},
		{top, "SHOW TOP ? FROM MEASURE m IN g TIME >= ?", ""},
		{top, showTop + "ORDER BY DESC", wantTime},
		{top, showTop + "WHERE service_id = 'TIME' ORDER BY DESC", wantTime},
		{logs, measure + "LIMIT 10", "query resource type MEASURE does not match schema type STREAM"},
		{nil, stream, ""},
	} {
		t.Run(tc.query, func(t *testing.T) {
			report, err := validator.Validate(context.Background(), tc.query, tc.schema)
			if err != nil {
				t.Fatal(err)
			}
			if report.Valid != (tc.wantError == "") || !report.Valid && report.Message != tc.wantError {
				t.Fatalf("valid=%t, message=%q, want error %q", report.Valid, report.Message, tc.wantError)
			}
		})
	}
}

func TestSemanticValidatorPreservesBoundsSyntaxErrors(t *testing.T) {
	validator := NewSemanticValidator()
	for _, query := range []string{
		"SELECT * FROM STREAM s IN g TIME",
		"SELECT * FROM MEASURE m IN g TIME > '-1h' LIMIT",
		"SHOW TOP 5 FROM MEASURE m IN g TIME > '-1h' LIMIT 10",
	} {
		t.Run(query, func(t *testing.T) {
			_, syntax := validator.parser.parse(query)
			report, err := validator.Validate(context.Background(), query, &session.SchemaSnapshot{})
			if err != nil {
				t.Fatal(err)
			}
			if syntax.Valid || report.Valid || report.Message != syntax.Message {
				t.Fatalf("expected syntax error %q, got %+v", syntax.Message, report)
			}
		})
	}
}

func TestSemanticValidatorRejectsNonIndexedOrderBy(t *testing.T) {
	validator := NewSemanticValidator()
	schema := &session.SchemaSnapshot{
		Type:            session.ResourceTypeTrace,
		SortableIndexes: []session.SortableIndex{{RuleName: "timestamp_rule", Tags: []string{"timestamp_millis"}}},
	}
	report, validateErr := validator.Validate(
		context.Background(),
		"SELECT * FROM TRACE zipkin_span IN default TIME > '-30m' ORDER BY start_time DESC LIMIT 10",
		schema,
	)
	if validateErr != nil {
		t.Fatalf("Validate returned error: %v", validateErr)
	}
	if report.Valid {
		t.Fatal("expected non-indexed ORDER BY to be invalid")
	}
	if !strings.Contains(report.Message, "not sortable") {
		t.Fatalf("unexpected message: %s", report.Message)
	}
}

func TestSemanticValidatorAcceptsIndexedOrderBy(t *testing.T) {
	validator := NewSemanticValidator()
	schema := &session.SchemaSnapshot{
		Type:            session.ResourceTypeTrace,
		SortableIndexes: []session.SortableIndex{{RuleName: "timestamp_rule", Tags: []string{"timestamp_millis"}}},
	}
	report, validateErr := validator.Validate(
		context.Background(),
		"SELECT * FROM TRACE zipkin_span IN default TIME > '-30m' ORDER BY timestamp_rule DESC LIMIT 10",
		schema,
	)
	if validateErr != nil {
		t.Fatalf("Validate returned error: %v", validateErr)
	}
	if !report.Valid {
		t.Fatalf("expected valid report, got %q", report.Message)
	}
}

func TestMeasureCoreSQL(t *testing.T) {
	schema := &session.SchemaSnapshot{
		Type:   session.ResourceTypeMeasure,
		Name:   "endpoint_cpm",
		Groups: []string{"sw_metric"},
		Tags:   []string{"service_id", "endpoint"},
		Fields: []string{"latency"},
		Columns: []session.SchemaColumn{
			{Name: "service_id", Kind: session.SchemaColumnEntityTag},
			{Name: "endpoint", Kind: session.SchemaColumnTag},
			{Name: "latency", Kind: session.SchemaColumnField},
		},
		SortableIndexes: []session.SortableIndex{{RuleName: "service_index", Tags: []string{"service_id"}}},
	}
	const source = " FROM sw_metric.endpoint_cpm "
	const bounded = source + "TIME > '-30m' "
	const recent = "WHERE time >= now() - INTERVAL '1h' "
	validator := NewSemanticValidator()
	for _, tc := range []struct {
		name, query, wantError string
	}{
		{"time projection", "SELECT time, latency" + bounded, ""},
		{"time filter", "SELECT latency" + source + recent, ""},
		{"field filter", "SELECT service_id" + bounded + "WHERE latency > 100", ""},
		{"field order", "SELECT service_id" + bounded + "ORDER BY latency DESC", ""},
		{"combined", "SELECT time, service_id, latency" + source + recent + "AND latency > 100 ORDER BY latency DESC", ""},
		{"explicit source", "SELECT TiMe AS observed FROM MEASURE endpoint_cpm IN sw_metric " + recent + "ORDER BY observed", ""},
		{"typed filter", "SELECT latency" + source + "WHERE (time >= ? AND latency::FIELD > 100) OR endpoint = 'api'", ""},
		{"computed alias", "SELECT latency + 1 AS cost" + bounded + "ORDER BY cost DESC NULLS LAST, endpoint ASC", ""},
		{"aggregate alias", "SELECT service_id, SUM(latency) AS total" + bounded + "GROUP BY service_id HAVING SUM(latency) > 1 ORDER BY total", ""},
		{"index rule", "SELECT *" + bounded + "ORDER BY service_index DESC", ""},
		{"ordinal", "SELECT time, latency" + bounded + "ORDER BY 2 DESC", ""},
		{"missing time", "SELECT time" + source, "TIME clause"},
		{"literal time", "SELECT latency" + source + "WHERE endpoint = 'time'", "TIME clause"},
		{"qualified time", "SELECT time::FIELD" + bounded, "time"},
		{"unknown expression", "SELECT COALESCE(missing, 0)" + bounded, "missing"},
		{"unknown filter", "SELECT time" + source + recent + "AND missing > 1", "missing"},
		{"unknown typed filter", "SELECT latency" + source + recent + "AND latency::FIELD > missing", "missing"},
		{"filter alias", "SELECT latency AS cost" + bounded + "WHERE cost > 1", "cost"},
		{"having alias", "SELECT SUM(latency) AS total" + bounded + "HAVING total > 1", "total"},
		{"unknown order", "SELECT latency" + bounded + "ORDER BY missing", "missing"},
		{"unknown second key", "SELECT latency" + bounded + "ORDER BY latency, missing + 1", "missing"},
		{"tag like", "SELECT latency" + bounded + "WHERE endpoint LIKE 'api%'", ""},
		{"field like", "SELECT latency" + bounded + "WHERE latency LIKE '1%'", "is not a schema TAG"},
		{"tag ilike", "SELECT latency" + bounded + "WHERE endpoint ILIKE 'API%'", ""},
		{"field ilike", "SELECT latency" + bounded + "WHERE latency ILIKE '1%'", "is not a schema TAG"},
		{"tag match", "SELECT latency" + bounded + "WHERE endpoint MATCH('api')", ""},
		{"field match", "SELECT latency" + bounded + "WHERE latency MATCH('1')", "is not a schema TAG"},
		{"tag-only membership", "SELECT latency" + bounded + "WHERE latency CONTAINS 1", "latency"},
		{"typed contains", "SELECT latency" + bounded + "WHERE latency::FIELD > 1 AND latency CONTAINS 1", "is not a schema TAG"},
		{"typed not contains", "SELECT latency" + bounded + "WHERE latency::FIELD > 1 AND endpoint NOT CONTAINS 'api'", ""},
		{"unknown aggregate input", "SELECT SUM(missing + 1)" + bounded, "missing"},
		{"group alias", "SELECT endpoint AS node, SUM(latency)" + bounded + "GROUP BY node", "node"},
		{"bad ordinal", "SELECT latency" + bounded + "ORDER BY 2", "ordinal"},
		{"negative ordinal", "SELECT latency" + bounded + "ORDER BY -1", "ordinal -1"},
		{"invalid alias", `SELECT latency AS "bad name"` + bounded, "bad name"},
		{"first error", `SELECT missing, latency AS "bad name"` + bounded, "missing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			report, err := validator.Validate(context.Background(), tc.query+" LIMIT 10", schema)
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantError == "" && !report.Valid {
				t.Fatalf("expected valid query, got %q", report.Message)
			}
			if tc.wantError != "" && (report.Valid || !strings.Contains(report.Message, tc.wantError)) {
				t.Fatalf("valid=%t, message=%q, want error containing %q", report.Valid, report.Message, tc.wantError)
			}
		})
	}
}

func TestMeasureScalarCalls(t *testing.T) {
	schema := &session.SchemaSnapshot{
		Type:   session.ResourceTypeMeasure,
		Tags:   []string{"endpoint", "chars", "lower"},
		Fields: []string{"latency", "digits", "pos", "size"},
	}
	validator := NewSemanticValidator()
	for _, expr := range []string{
		"ABS(latency)", "CEIL(latency)", "CeIlInG(latency)", "FLOOR(latency)", "ROUND(latency, digits)",
		"POWER(latency, 2)", "pow(latency, 2)", "SQRT(latency)",
		"LoWeR(lower)", "UPPER(endpoint)", "LENGTH(endpoint)", "TRIM(endpoint, chars)",
		"SUBSTR(endpoint, pos, size)", "CONCAT('route:', LOWER(TRIM(endpoint)))",
		"DATE_TRUNC('hour', time, 'Asia/Shanghai')", "DATE_PART('dow', time, 'UTC')", "TZ(time, 'Asia/Kolkata')",
		"DATE_TRUNC(?, time, ?)", "DATE_PART(NULL, time)", "TZ(time, ?)",
	} {
		t.Run(expr, func(t *testing.T) {
			query := "SELECT " + expr + " AS result FROM g.m WHERE time >= ? LIMIT 10"
			report, err := validator.Validate(t.Context(), query, schema)
			if err != nil || !report.Valid {
				t.Fatalf("Validate(%q): %v, %s", query, err, report.Message)
			}
			if !IsReadOnly(query) {
				t.Fatalf("expected a read-only query: %s", query)
			}
		})
	}
}

func TestMeasureScalarCallIdentifiers(t *testing.T) {
	schema := &session.SchemaSnapshot{Type: session.ResourceTypeMeasure, Tags: []string{"endpoint"}, Fields: []string{"latency"}}
	validator := NewSemanticValidator()
	const source = " FROM g.m TIME > '-30m' "
	const unknown = "SELECT identifier \"missing_col\" is not in schema tags or fields"
	for _, tc := range []struct{ query, message string }{
		{"SELECT ABS(missing_col)" + source, unknown},
		{"SELECT ROUND(missing_col, 2)" + source, unknown},
		{"SELECT DATE_TRUNC('hour', missing_col)" + source, unknown},
		{"SELECT ROUND(latency, missing_col)" + source, unknown},
		{"SELECT TRIM(endpoint, missing_col)" + source, unknown},
		{"SELECT SUBSTR(endpoint, missing_col, 3)" + source, unknown},
		{"SELECT UPPER(SUBSTR(endpoint, 1, missing_col))" + source, unknown},
		{"SELECT LOWER(lower)" + source, "SELECT identifier \"lower\" is not in schema tags or fields"},
		{"SELECT LOWER(endpoint)" + source, ""},
		{"SELECT SUM(ABS(missing_col))" + source, "SUM identifier \"missing_col\" is not in schema tags or fields"},
		{"SELECT latency" + source + "WHERE ABS(missing_col) > 0", "WHERE identifier \"missing_col\" is not in schema tags or fields"},
		{"SELECT LOWER(endpoint) AS route, ROUND(AVG(latency), 2) AS avg_latency" + source +
			"GROUP BY LOWER(endpoint) HAVING ABS(AVG(latency)) > 0 ORDER BY avg_latency", ""},
	} {
		t.Run(tc.query, func(t *testing.T) {
			report, err := validator.Validate(t.Context(), tc.query+" LIMIT 10", schema)
			if err != nil || report.Valid != (tc.message == "") || !report.Valid && report.Message != tc.message {
				t.Fatalf("expected %q, got valid=%t message=%q err=%v", tc.message, report.Valid, report.Message, err)
			}
		})
	}
}

func TestMeasureSelectTopRequiresTagFilter(t *testing.T) {
	schema := &session.SchemaSnapshot{
		Type:    session.ResourceTypeMeasure,
		Fields:  []string{"latency"},
		Columns: []session.SchemaColumn{{Name: "latency", Kind: session.SchemaColumnField}},
	}
	const query = "SELECT TOP 5 latency DESC FROM MEASURE m IN g TIME > '-1h' WHERE latency > 1 LIMIT 5"
	report, err := NewSemanticValidator().Validate(context.Background(), query, schema)
	if err != nil {
		t.Fatal(err)
	}
	if report.Valid || report.Message != `filter identifier "latency" must be a tag` {
		t.Fatalf("unexpected SELECT TOP validation: %+v", report)
	}
}

func TestNonMeasureSemantics(t *testing.T) {
	const stream = " FROM STREAM s IN g TIME > '-1h' "
	const unknownProjection = `identifier "missing" is not in schema tags or fields: service_id, default.endpoint`
	const unknownGroup = `GROUP BY identifier "missing" is not in schema tags: service_id, default.endpoint`
	const notSortable = `ORDER BY index rule "latency" is not sortable; omit ORDER BY or choose one of: service_index`
	const top = "SHOW TOP 5 FROM MEASURE m IN g TIME > '-1h' WHERE "
	validator := NewSemanticValidator()
	for _, tc := range []struct {
		resource         session.ResourceType
		query, wantError string
	}{
		{session.ResourceTypeStream, "SELECT service_id" + stream + "LIMIT 5", ""},
		{session.ResourceTypeStream, "SELECT missing" + stream + "LIMIT 5", unknownProjection},
		{session.ResourceTypeStream, "SELECT endpoint" + stream + "LIMIT 5", ""},
		{session.ResourceTypeStream, "SELECT service_id" + stream + "GROUP BY missing LIMIT 5", unknownGroup},
		{session.ResourceTypeStream, "SELECT *" + stream + "WHERE latency > 1 LIMIT 5", `filter identifier "latency" must be a tag`},
		{session.ResourceTypeStream, "SELECT *" + stream + "ORDER BY latency LIMIT 5", notSortable},
		{session.ResourceTypeTrace, "SELECT * FROM TRACE t IN g TIME > '-1h' ORDER BY latency LIMIT 5", notSortable},
		{session.ResourceTypeProperty, "SELECT * FROM PROPERTY p IN g WHERE ID = 'x' LIMIT 5", ""},
		{session.ResourceTypeProperty, "SELECT * FROM PROPERTY p IN g ORDER BY latency LIMIT 5", notSortable},
		{session.ResourceTypeTopN, top + "service_id = 'x' ORDER BY DESC", ""},
		{session.ResourceTypeTopN, top + "latency > 1 ORDER BY DESC", `TOPN filter identifier "latency" is not an entity tag: service_id`},
	} {
		t.Run(tc.query, func(t *testing.T) {
			schema := &session.SchemaSnapshot{
				Type:       tc.resource,
				Tags:       []string{"service_id", "default.endpoint"},
				EntityTags: []string{"service_id"},
				Columns: []session.SchemaColumn{
					{Name: "service_id", Kind: session.SchemaColumnEntityTag},
					{Name: "latency", Kind: session.SchemaColumnField},
				},
				SortableIndexes: []session.SortableIndex{{RuleName: "service_index"}},
			}
			report, err := validator.Validate(context.Background(), tc.query, schema)
			if err != nil {
				t.Fatal(err)
			}
			if report.Valid != (tc.wantError == "") || !report.Valid && report.Message != tc.wantError {
				t.Fatalf("valid=%t, message=%q, want error %q", report.Valid, report.Message, tc.wantError)
			}
		})
	}
}
