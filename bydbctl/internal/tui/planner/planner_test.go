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

package planner

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/bydbctl/internal/tui/session"
	corebydbql "github.com/apache/skywalking-banyandb/pkg/bydbql"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

func TestCompileBuildsTypedMeasureQuery(t *testing.T) {
	schema := session.SchemaSnapshot{
		Type:   session.ResourceTypeMeasure,
		Name:   "service_latency",
		Groups: []string{"production"},
		Loaded: true,
		Columns: []session.SchemaColumn{
			{Name: "endpoint", Kind: session.SchemaColumnTag, Type: session.SchemaValueTypeString, Indexed: true},
			{Name: "status", Kind: session.SchemaColumnTag, Type: session.SchemaValueTypeInt},
			{Name: "latency", Kind: session.SchemaColumnField, Type: session.SchemaValueTypeFloat},
		},
	}
	plan := QueryPlan{
		Resource: Resource{Type: session.ResourceTypeMeasure, Name: "service_latency", Groups: []string{"production"}},
		Projection: []Projection{
			{Column: "endpoint"},
			{Aggregate: &Aggregate{Function: AggregateMean, Column: "latency"}},
		},
		Filter:    &Predicate{Column: "status", Operator: OperatorEqual, Value: 500},
		GroupBy:   []string{"endpoint"},
		OrderBy:   &Order{IndexRule: "endpoint", Direction: OrderAscending},
		TimeRange: TimeRange{Start: "-30m"},
		Limit:     10,
	}

	compiled, compileErr := Compile(plan, schema)
	if compileErr != nil {
		t.Fatalf("Compile returned error: %v", compileErr)
	}
	expected := "SELECT endpoint, MEAN(latency) FROM MEASURE service_latency IN production TIME > '-30m' " +
		"WHERE status = 500 GROUP BY endpoint::TAG ORDER BY endpoint ASC LIMIT 10"
	if compiled.Query != expected {
		t.Fatalf("unexpected query:\nwant: %s\n got: %s", expected, compiled.Query)
	}
}

func TestCompileMeasureScalarNames(t *testing.T) {
	schema := goldenMeasureSchema()
	schema.Columns = append(schema.Columns, session.SchemaColumn{Name: "lower", Kind: session.SchemaColumnTag, Type: session.SchemaValueTypeString})
	resource := Resource{Type: schema.Type, Name: schema.Name, Groups: schema.Groups}
	compiled, err := Compile(QueryPlan{Resource: resource, Projection: []Projection{{Column: "lower"}}}, schema)
	if err != nil || !strings.HasPrefix(compiled.Query, "SELECT lower FROM ") {
		t.Fatalf("expected the column named lower, got %q, err=%v", compiled.Query, err)
	}

	cases := []struct {
		name, message string
		plan          QueryPlan
	}{
		{"projection", "invalid column name", QueryPlan{Projection: []Projection{{Column: "LOWER(lower)"}}}},
		{"aggregate argument", "invalid column name", QueryPlan{Aggregate: &Aggregate{Function: AggregateSum, Column: "ABS(latency)"}}},
		{"aggregate name", "unsupported aggregation", QueryPlan{Aggregate: &Aggregate{Function: "ROUND", Column: "latency"}}},
		{"filter", "invalid column name", QueryPlan{Filter: &Predicate{Column: "DATE_PART('hour', time)", Operator: OperatorGreaterEqual, Value: 9}}},
		{"group", "invalid column name", QueryPlan{
			GroupBy: []string{"DATE_TRUNC('day', time)"}, Aggregate: &Aggregate{Function: AggregateCount, Column: "latency"},
		}},
		{"order", "requires TIME", QueryPlan{OrderBy: &Order{IndexRule: "ROUND(latency, 2)", Direction: OrderDescending}}},
	}
	for i := range cases {
		tc := &cases[i]
		t.Run(tc.name, func(t *testing.T) {
			tc.plan.Resource = resource
			result, compileErr := Compile(tc.plan, schema)
			if compileErr == nil || !strings.Contains(compileErr.Error(), tc.message) || result.Query != "" {
				t.Fatalf("expected rejection containing %q, got query %q, err=%v", tc.message, result.Query, compileErr)
			}
		})
	}
}

func TestCompileRejectsTypedFilterWithoutSchemaMetadata(t *testing.T) {
	plan := QueryPlan{
		Resource:  Resource{Type: session.ResourceTypeMeasure, Name: "service_latency", Groups: []string{"production"}},
		Filter:    &Predicate{Column: "status", Operator: OperatorEqual, Value: 500},
		TimeRange: TimeRange{Start: "-30m"},
		Limit:     10,
	}

	_, compileErr := Compile(plan, session.SchemaSnapshot{Type: session.ResourceTypeMeasure, Name: "service_latency"})
	if compileErr == nil {
		t.Fatal("expected typed filter to require schema metadata")
	}
	if !strings.Contains(compileErr.Error(), "typed schema metadata") {
		t.Fatalf("unexpected error: %v", compileErr)
	}
}

func TestCompileRejectsUnsupportedPlanShapes(t *testing.T) {
	measure := session.SchemaSnapshot{
		Type:   session.ResourceTypeMeasure,
		Name:   "service_latency",
		Groups: []string{"production"},
		Columns: []session.SchemaColumn{
			{Name: "endpoint", Kind: session.SchemaColumnTag, Type: session.SchemaValueTypeString},
			{Name: "latency", Kind: session.SchemaColumnField, Type: session.SchemaValueTypeFloat},
			{Name: "cpm", Kind: session.SchemaColumnField, Type: session.SchemaValueTypeInt},
		},
	}
	stream := session.SchemaSnapshot{
		Type:    session.ResourceTypeStream,
		Name:    "logs",
		Groups:  []string{"production"},
		Columns: []session.SchemaColumn{{Name: "service", Kind: session.SchemaColumnTag, Type: session.SchemaValueTypeString}},
	}
	topN := session.SchemaSnapshot{
		Type:   session.ResourceTypeTopN,
		Name:   "service_latency_topn",
		Groups: []string{"production"},
	}
	cases := []struct {
		name   string
		schema session.SchemaSnapshot
		plan   QueryPlan
	}{
		{
			name:   "stream group by",
			plan:   QueryPlan{Resource: Resource{Type: session.ResourceTypeStream, Name: "logs", Groups: []string{"production"}}, GroupBy: []string{"service"}},
			schema: stream,
		},
		{
			name: "two aggregates",
			plan: QueryPlan{
				Resource: Resource{Type: session.ResourceTypeMeasure, Name: "service_latency", Groups: []string{"production"}},
				Projection: []Projection{
					{Aggregate: &Aggregate{Function: AggregateMean, Column: "latency"}},
					{Aggregate: &Aggregate{Function: AggregateSum, Column: "cpm"}},
				},
			},
			schema: measure,
		},
		{
			name: "topn ignored projection",
			plan: QueryPlan{
				Resource:   Resource{Type: session.ResourceTypeTopN, Name: "service_latency_topn", Groups: []string{"production"}},
				Projection: []Projection{{Column: "endpoint"}},
			},
			schema: topN,
		},
		{
			name: "topn ignored aggregate column",
			plan: QueryPlan{
				Resource:  Resource{Type: session.ResourceTypeTopN, Name: "service_latency_topn", Groups: []string{"production"}},
				Aggregate: &Aggregate{Function: AggregateSum, Column: "latency"},
			},
			schema: topN,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if _, compileErr := Compile(testCase.plan, testCase.schema); compileErr == nil {
				t.Fatal("expected unsupported plan shape to be rejected")
			}
		})
	}
}

func TestCompileDisplayDraftRendersResourceSkeleton(t *testing.T) {
	draft := CompileDisplayDraft(QueryPlan{
		Resource: Resource{Type: session.ResourceTypeMeasure, Name: "instance_jvm_cpu_hour", Groups: []string{"sw_metricsHour"}},
		Limit:    5,
	})
	if !strings.Contains(draft, "SELECT * FROM MEASURE instance_jvm_cpu_hour IN sw_metricsHour") {
		t.Fatalf("unexpected display draft: %s", draft)
	}
	if !strings.Contains(draft, "LIMIT 5") {
		t.Fatalf("expected limit in display draft: %s", draft)
	}
}

func TestCompileMeasureFieldFilters(t *testing.T) {
	schema := goldenMeasureSchema()
	schema.Columns = append(schema.Columns, session.SchemaColumn{Name: "state", Kind: session.SchemaColumnField, Type: session.SchemaValueTypeString})
	resource := Resource{Type: schema.Type, Name: schema.Name, Groups: schema.Groups}
	for _, tc := range []struct {
		filter *Predicate
		want   string
	}{
		{equal("cpm", 100), "cpm = 100"},
		{notEqual("cpm", 100), "cpm != 100"},
		{comparison("latency", OperatorGreaterThan, 100), "latency > 100"},
		{comparison("latency", OperatorGreaterEqual, json.Number("100.25")), "latency >= 100.25"},
		{comparison("latency", OperatorLessThan, -0.5), "latency < -0.5"},
		{comparison("cpm", OperatorLessEqual, json.Number("500")), "cpm <= 500"},
		{in("cpm", OperatorIn, 100, 200), "cpm IN (100, 200)"},
		{in("cpm", OperatorNotIn, 100, 200), "cpm NOT IN (100, 200)"},
		{in("latency", OperatorIn, 0.5, json.Number("1.25e-3")), "latency IN (0.5, 1.25e-3)"},
		{equal("state", "healthy"), "state = 'healthy'"},
		{in("state", OperatorNotIn, "ok", "error"), "state NOT IN ('ok', 'error')"},
		{
			and(equal("service", "checkout"), or(equal("status", 500), comparison("latency", OperatorGreaterThan, 100))),
			"(service = 'checkout') AND ((status = 500) OR (latency > 100))",
		},
	} {
		t.Run(tc.want, func(t *testing.T) {
			plan := QueryPlan{Resource: resource, Filter: tc.filter}
			assertCompiledMeasure(t, plan, schema, "WHERE "+tc.want)
		})
	}
}

func TestCompileMeasureRejectsInvalidFieldFilters(t *testing.T) {
	schema := goldenMeasureSchema()
	schema.Columns = append(schema.Columns,
		session.SchemaColumn{Name: "payload", Kind: session.SchemaColumnField, Type: session.SchemaValueTypeBinary},
		session.SchemaColumn{Name: "state", Kind: session.SchemaColumnField, Type: session.SchemaValueTypeString},
	)
	resource := Resource{Type: schema.Type, Name: schema.Name, Groups: schema.Groups}
	for _, operator := range []Operator{"MATCH", "HAVING", "NOT HAVING", "CONTAINS", "NOT CONTAINS", "LIKE", "ILIKE"} {
		t.Run(string(operator), func(t *testing.T) {
			_, err := Compile(QueryPlan{Resource: resource, Filter: comparison("latency", operator, "value")}, schema)
			if err == nil || !strings.Contains(err.Error(), "unsupported filter operator") {
				t.Fatalf("expected unsupported operator, got %v", err)
			}
		})
	}
	for _, tc := range []struct {
		filter *Predicate
		want   string
	}{
		{equal("unknown", 1), "typed schema metadata"},
		{equal("Latency", 1), "typed schema metadata"},
		{equal("cpm", 1.25), "must be an integer"},
		{equal("latency", "1.25"), "must be numeric"},
		{equal("state", 1), "must be a string"},
		{equal("payload", "data"), "not supported for deterministic filters"},
		{comparison("cpm", OperatorIn, 1), "non-empty value array"},
		{in("cpm", OperatorNotIn), "non-empty value array"},
		{in("latency", OperatorIn, 1, "bad"), "must be numeric"},
	} {
		_, err := Compile(QueryPlan{Resource: resource, Filter: tc.filter}, schema)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("filter %+v: want %q, got %v", tc.filter, tc.want, err)
		}
	}
}

func assertCompiledMeasure(t *testing.T, plan QueryPlan, schema session.SchemaSnapshot, clauses string) {
	t.Helper()
	compiled, err := Compile(plan, schema)
	if err != nil {
		t.Fatalf("%s with sortable indexes %v: %v", clauses, schema.SortableIndexes, err)
	}
	want := "SELECT * FROM MEASURE service_latency IN production TIME > '-30m' " + clauses + " LIMIT 10"
	if compiled.Query != want {
		t.Fatalf("want %q, got %q", want, compiled.Query)
	}
	if _, parseErr := corebydbql.ParseQuery(compiled.Query); parseErr != nil {
		t.Fatalf("cannot parse %q: %v", compiled.Query, parseErr)
	}
}

func TestCompileMeasureOrderByColumns(t *testing.T) {
	schema := goldenMeasureSchema()
	schema.Columns = append(schema.Columns,
		session.SchemaColumn{Name: "default.service_id", Kind: session.SchemaColumnEntityTag, Type: session.SchemaValueTypeString},
		session.SchemaColumn{Name: "labels", Kind: session.SchemaColumnTag, Type: session.SchemaValueTypeStringArray},
	)
	resource := Resource{Type: schema.Type, Name: schema.Name, Groups: schema.Groups}
	rules := []session.SortableIndex{{RuleName: "service_index"}}
	for _, indexes := range [][]session.SortableIndex{rules, nil} {
		schema.SortableIndexes = indexes
		for _, tc := range []struct {
			order Order
			want  string
		}{
			{Order{IndexRule: "latency", Direction: OrderDescending}, "latency DESC"},
			{Order{IndexRule: "service", Direction: OrderAscending}, "service ASC"},
			{Order{IndexRule: "service_id", Direction: OrderAscending}, "default.service_id ASC"},
			{Order{IndexRule: "endpoint", Direction: OrderAscending}, "endpoint ASC"},
			{Order{IndexRule: "TIME", Direction: OrderDescending}, "TIME DESC"},
			{Order{Direction: OrderAscending}, "ASC"},
		} {
			assertCompiledMeasure(t, QueryPlan{Resource: resource, OrderBy: &tc.order}, schema, "ORDER BY "+tc.want)
		}
		for _, key := range []string{"missing", "Latency", "labels", "latency DESC"} {
			plan := QueryPlan{Resource: resource, OrderBy: &Order{IndexRule: key, Direction: OrderDescending}}
			_, err := Compile(plan, schema)
			if err == nil || DescribeError(err).Code != "ORDER_INDEX_NOT_SORTABLE" || DescribeError(err).Path != "/order_by/index_rule" {
				t.Errorf("expected order diagnostic for %q with rules %v, got %v", key, indexes, err)
			}
		}
	}
	schema.SortableIndexes = rules
	plan := QueryPlan{Resource: resource, OrderBy: &Order{IndexRule: "service_index", Direction: OrderDescending}}
	assertCompiledMeasure(t, plan, schema, "ORDER BY service_index DESC")
	plan.OrderBy = &Order{IndexRule: "latency", Direction: "invalid"}
	if _, err := Compile(plan, schema); err == nil || !strings.Contains(err.Error(), "unsupported order direction") {
		t.Fatalf("expected invalid direction rejection, got %v", err)
	}
}

func TestCompileMeasureFieldFilterAndOrder(t *testing.T) {
	schema := goldenMeasureSchema()
	schema.SortableIndexes = []session.SortableIndex{{RuleName: "service_index"}}
	plan := QueryPlan{
		Resource:   Resource{Type: schema.Type, Name: schema.Name, Groups: schema.Groups},
		Projection: []Projection{{Column: "service"}},
		Filter:     comparison("latency", OperatorGreaterThan, 100),
		OrderBy:    &Order{IndexRule: "latency", Direction: OrderDescending},
	}
	compiled, err := Compile(plan, schema)
	if err != nil {
		t.Fatal(err)
	}
	want := "SELECT service FROM MEASURE service_latency IN production TIME > '-30m' WHERE latency > 100 ORDER BY latency DESC LIMIT 10"
	if compiled.Query != want {
		t.Fatalf("want %q, got %q", want, compiled.Query)
	}

	// Bind against a local schema to verify that the hidden field reaches both liaison operators.
	statement, err := corebydbql.Prepare(compiled.Query)
	if err != nil {
		t.Fatal(err)
	}
	schemas := map[corebydbql.MeasureSource]*databasev1.Measure{
		{Group: "production", Name: "service_latency"}: {
			TagFamilies: []*databasev1.TagFamilySpec{
				{Name: "default", Tags: []*databasev1.TagSpec{{Name: "service", Type: databasev1.TagType_TAG_TYPE_STRING}}},
			},
			Fields: []*databasev1.FieldSpec{{Name: "latency", FieldType: databasev1.FieldType_FIELD_TYPE_FLOAT}},
		},
	}
	template, err := corebydbql.NewTransformer(nil).CompileMeasureWithSchemas(t.Context(), statement, schemas)
	if err != nil {
		t.Fatal(err)
	}
	execution, err := template.BindParams(nil, time.Unix(3600, 0))
	if err != nil {
		t.Fatal(err)
	}
	if execution.Plan == nil || execution.Plan.Filter == nil || execution.Plan.Sort == nil {
		t.Fatalf("expected liaison filtering and ordering, got %+v", execution.Plan)
	}
	filter := execution.Plan.Filter
	if filter.Op != ">" || len(filter.Args) != 2 || filter.Args[0].Op != "column" ||
		filter.Args[0].Source.Name != "latency" || filter.Args[0].Source.Role != vectorized.RoleField {
		t.Fatalf("expected liaison filter on latency field, got %+v", filter)
	}
	if len(execution.Plan.Sort.Keys) != 1 {
		t.Fatalf("expected 1 sort key, got %d", len(execution.Plan.Sort.Keys))
	}
	sortKey := execution.Plan.Sort.Keys[0]
	if !sortKey.Descending || sortKey.Expr == nil || sortKey.Expr.Op != "column" {
		t.Fatalf("expected descending liaison sort expression, got %+v", sortKey)
	}
	foundSortLatency := false
	for _, slot := range execution.Plan.Slots {
		if slot.Output.Name == sortKey.Expr.Source.Name &&
			slot.Source.Name == "latency" && slot.Source.Role == vectorized.RoleField {
			foundSortLatency = true
			break
		}
	}
	if !foundSortLatency {
		t.Fatalf("expected liaison sort key %q to bind hidden latency field, got slots %+v", sortKey.Expr.Source.Name, execution.Plan.Slots)
	}
}

func TestCompileNonMeasureColumnRestrictions(t *testing.T) {
	timeOrder := &Order{IndexRule: "TIME", Direction: OrderAscending}
	tagOrder := &Order{IndexRule: "service", Direction: OrderAscending}
	fieldFilter := equal("latency", 1)
	for _, tc := range []struct {
		filter   *Predicate
		order    *Order
		resource session.ResourceType
		want     string
	}{
		{fieldFilter, nil, session.ResourceTypeStream, "FILTER_COLUMN_NOT_TAG"},
		{fieldFilter, timeOrder, session.ResourceTypeTrace, "FILTER_COLUMN_NOT_TAG"},
		{fieldFilter, nil, session.ResourceTypeProperty, "FILTER_COLUMN_NOT_TAG"},
		{fieldFilter, nil, session.ResourceTypeTopN, "FILTER_COLUMN_NOT_TAG"},
		{nil, tagOrder, session.ResourceTypeStream, "ORDER_INDEX_NOT_SORTABLE"},
		{nil, tagOrder, session.ResourceTypeTrace, "ORDER_INDEX_NOT_SORTABLE"},
		{nil, tagOrder, session.ResourceTypeProperty, "ORDER_INDEX_NOT_SORTABLE"},
		{nil, nil, session.ResourceTypeTrace, "TRACE_SCAN_UNBOUNDED"},
		{equal("service", "checkout"), nil, session.ResourceTypeTopN, "TOPN_FILTER_NOT_ENTITY_TAG"},
	} {
		t.Run(tc.resource.String()+"/"+tc.want, func(t *testing.T) {
			schema := session.SchemaSnapshot{
				Type: tc.resource,
				Columns: []session.SchemaColumn{
					{Name: "latency", Kind: session.SchemaColumnField, Type: session.SchemaValueTypeFloat},
					{Name: "service", Kind: session.SchemaColumnTag, Type: session.SchemaValueTypeString},
				},
			}
			resource := Resource{Type: tc.resource, Name: "example", Groups: []string{"production"}}
			plan := QueryPlan{Resource: resource, Filter: tc.filter, OrderBy: tc.order}
			if tc.resource == session.ResourceTypeTopN {
				plan.TopN = 5
			}
			if _, err := Compile(plan, schema); err == nil || DescribeError(err).Code != tc.want {
				t.Fatalf("expected %s, got %v", tc.want, err)
			}
		})
	}
}

func TestCompileRejectsTagAggregation(t *testing.T) {
	schema := goldenMeasureSchema()
	resource := Resource{Type: schema.Type, Name: schema.Name, Groups: schema.Groups}
	_, aggregateErr := Compile(QueryPlan{
		Resource:   resource,
		Projection: []Projection{{Aggregate: &Aggregate{Function: AggregateCount, Column: "service"}}},
		TimeRange:  TimeRange{Start: "-30m"},
	}, schema)
	if aggregateErr == nil || DescribeError(aggregateErr).Code != "AGGREGATE_COLUMN_NOT_FIELD" {
		t.Fatalf("expected tag-aggregation diagnostic, got %v", aggregateErr)
	}
}

func countDistinctSchema() session.SchemaSnapshot {
	return session.SchemaSnapshot{
		Type:   session.ResourceTypeMeasure,
		Name:   "service_latency",
		Groups: []string{"production"},
		Columns: []session.SchemaColumn{
			{Name: "service", Kind: session.SchemaColumnTag, Type: session.SchemaValueTypeString},
			{Name: "tags", Kind: session.SchemaColumnTag, Type: session.SchemaValueTypeStringArray},
			{Name: "latency", Kind: session.SchemaColumnField, Type: session.SchemaValueTypeFloat},
			{Name: "payload", Kind: session.SchemaColumnField, Type: session.SchemaValueTypeBinary},
		},
	}
}

func TestCompileCountDistinctOverTag_RendersCountDistinctSyntax(t *testing.T) {
	resource := Resource{Type: session.ResourceTypeMeasure, Name: "service_latency", Groups: []string{"production"}}
	compiled, compileErr := Compile(QueryPlan{
		Resource:   resource,
		Projection: []Projection{{Aggregate: &Aggregate{Function: AggregateCountDistinct, Column: "service"}}},
		TimeRange:  TimeRange{Start: "-30m"},
	}, countDistinctSchema())
	if compileErr != nil {
		t.Fatalf("Compile returned error: %v", compileErr)
	}
	// COUNT(DISTINCT service), not the generic "%s(%s)" shape (which would
	// render the invalid COUNT_DISTINCT(service)).
	if !strings.Contains(compiled.Query, "COUNT(DISTINCT service)") {
		t.Fatalf("expected COUNT(DISTINCT service) in query, got: %s", compiled.Query)
	}
}

// TestCompileCountDistinctOverNumericField_RendersCountDistinctSyntax pins the
// design §6 matrix cell "Field INT / FLOAT x COUNT_DISTINCT": the server
// analyzer accepts a field-targeted COUNT_DISTINCT (translateAgg routes it
// through validateAggField, which does not gate on the function), so the
// planner must compile it rather than insist on a tag.
func TestCompileCountDistinctOverNumericField_RendersCountDistinctSyntax(t *testing.T) {
	resource := Resource{Type: session.ResourceTypeMeasure, Name: "service_latency", Groups: []string{"production"}}
	compiled, compileErr := Compile(QueryPlan{
		Resource:   resource,
		Projection: []Projection{{Aggregate: &Aggregate{Function: AggregateCountDistinct, Column: "latency"}}},
		TimeRange:  TimeRange{Start: "-30m"},
	}, countDistinctSchema())
	if compileErr != nil {
		t.Fatalf("Compile returned error: %v", compileErr)
	}
	if !strings.Contains(compiled.Query, "COUNT(DISTINCT latency)") {
		t.Fatalf("expected COUNT(DISTINCT latency) in query, got: %s", compiled.Query)
	}
}

// TestCompileCountDistinctOverNonNumericField_Rejects keeps the field arm
// bounded by the same numeric rule every other field aggregation obeys.
func TestCompileCountDistinctOverNonNumericField_Rejects(t *testing.T) {
	resource := Resource{Type: session.ResourceTypeMeasure, Name: "service_latency", Groups: []string{"production"}}
	_, compileErr := Compile(QueryPlan{
		Resource:   resource,
		Projection: []Projection{{Aggregate: &Aggregate{Function: AggregateCountDistinct, Column: "payload"}}},
		TimeRange:  TimeRange{Start: "-30m"},
	}, countDistinctSchema())
	if compileErr == nil || DescribeError(compileErr).Code != "AGGREGATE_FIELD_NOT_NUMERIC" {
		t.Fatalf("expected AGGREGATE_FIELD_NOT_NUMERIC diagnostic, got %v", compileErr)
	}
}

func TestCompileCountDistinctOverArrayTag_Rejects(t *testing.T) {
	resource := Resource{Type: session.ResourceTypeMeasure, Name: "service_latency", Groups: []string{"production"}}
	_, compileErr := Compile(QueryPlan{
		Resource:   resource,
		Projection: []Projection{{Aggregate: &Aggregate{Function: AggregateCountDistinct, Column: "tags"}}},
		TimeRange:  TimeRange{Start: "-30m"},
	}, countDistinctSchema())
	if compileErr == nil || DescribeError(compileErr).Code != "AGGREGATE_TAG_TYPE_UNSUPPORTED" {
		t.Fatalf("expected AGGREGATE_TAG_TYPE_UNSUPPORTED diagnostic, got %v", compileErr)
	}
}

func TestCompileTopNRejectsCountDistinct(t *testing.T) {
	schema := session.SchemaSnapshot{
		Type:   session.ResourceTypeTopN,
		Name:   "service_latency_topn",
		Groups: []string{"production"},
	}
	resource := Resource{Type: session.ResourceTypeTopN, Name: "service_latency_topn", Groups: []string{"production"}}
	_, compileErr := Compile(QueryPlan{
		Resource:  resource,
		Aggregate: &Aggregate{Function: AggregateCountDistinct},
		TimeRange: TimeRange{Start: "-30m"},
		TopN:      5,
	}, schema)
	if compileErr == nil || !strings.Contains(compileErr.Error(), "COUNT_DISTINCT") {
		t.Fatalf("expected a COUNT_DISTINCT rejection, got %v", compileErr)
	}
}

func TestCompileGroupByTimeBucket_RendersLeadingGroupKey(t *testing.T) {
	resource := Resource{Type: session.ResourceTypeMeasure, Name: "service_latency", Groups: []string{"production"}}
	compiled, compileErr := Compile(QueryPlan{
		Resource:   resource,
		Projection: []Projection{{Aggregate: &Aggregate{Function: AggregateSum, Column: "latency"}}},
		TimeBucket: &GroupByTimeBucket{Width: "5m"},
		TimeRange:  TimeRange{Start: "-30m"},
	}, countDistinctSchema())
	if compileErr != nil {
		t.Fatalf("Compile returned error: %v", compileErr)
	}
	if !strings.Contains(compiled.Query, "GROUP BY TIME_BUCKET('5m')") {
		t.Fatalf("expected a leading TIME_BUCKET('5m') group key, got: %s", compiled.Query)
	}
}

func TestCompileGroupByTimeBucketNoWidth_RendersEmptyArgs(t *testing.T) {
	resource := Resource{Type: session.ResourceTypeMeasure, Name: "service_latency", Groups: []string{"production"}}
	compiled, compileErr := Compile(QueryPlan{
		Resource:   resource,
		Projection: []Projection{{Aggregate: &Aggregate{Function: AggregateSum, Column: "latency"}}},
		TimeBucket: &GroupByTimeBucket{},
		TimeRange:  TimeRange{Start: "-30m"},
	}, countDistinctSchema())
	if compileErr != nil {
		t.Fatalf("Compile returned error: %v", compileErr)
	}
	if !strings.Contains(compiled.Query, "GROUP BY TIME_BUCKET()") {
		t.Fatalf("expected a leading TIME_BUCKET() group key, got: %s", compiled.Query)
	}
}

func TestCompileGroupByTimeBucketAndTag_OrdersTimeBucketFirst(t *testing.T) {
	resource := Resource{Type: session.ResourceTypeMeasure, Name: "service_latency", Groups: []string{"production"}}
	compiled, compileErr := Compile(QueryPlan{
		Resource:   resource,
		Projection: []Projection{{Column: "service"}, {Aggregate: &Aggregate{Function: AggregateSum, Column: "latency"}}},
		GroupBy:    []string{"service"},
		TimeBucket: &GroupByTimeBucket{Width: "1h"},
		TimeRange:  TimeRange{Start: "-30m"},
	}, countDistinctSchema())
	if compileErr != nil {
		t.Fatalf("Compile returned error: %v", compileErr)
	}
	if !strings.Contains(compiled.Query, "GROUP BY TIME_BUCKET('1h'), service::TAG") {
		t.Fatalf("expected TIME_BUCKET to lead the group list, got: %s", compiled.Query)
	}
}

func TestCompileGroupByTimeBucketWithoutAggregate_Rejects(t *testing.T) {
	resource := Resource{Type: session.ResourceTypeMeasure, Name: "service_latency", Groups: []string{"production"}}
	_, compileErr := Compile(QueryPlan{
		Resource:   resource,
		TimeBucket: &GroupByTimeBucket{Width: "5m"},
		TimeRange:  TimeRange{Start: "-30m"},
	}, countDistinctSchema())
	if compileErr == nil || !strings.Contains(compileErr.Error(), "GROUP BY requires exactly one aggregate") {
		t.Fatalf("expected a missing-aggregate rejection, got %v", compileErr)
	}
}

func TestCompileGroupByTimeBucketOnNonMeasure_Rejects(t *testing.T) {
	stream := session.SchemaSnapshot{Type: session.ResourceTypeStream, Name: "logs", Groups: []string{"production"}}
	resource := Resource{Type: session.ResourceTypeStream, Name: "logs", Groups: []string{"production"}}
	_, compileErr := Compile(QueryPlan{
		Resource:   resource,
		TimeBucket: &GroupByTimeBucket{Width: "5m"},
		TimeRange:  TimeRange{Start: "-30m"},
	}, stream)
	if compileErr == nil || !strings.Contains(compileErr.Error(), "GROUP BY is supported only for MEASURE queries") {
		t.Fatalf("expected a MEASURE-only rejection, got %v", compileErr)
	}
}

func TestCompileUsesIndexRuleNameForOrderBy(t *testing.T) {
	schema := session.SchemaSnapshot{
		Type:            session.ResourceTypeStream,
		Name:            "logs",
		Groups:          []string{"production"},
		Columns:         []session.SchemaColumn{{Name: "service", Kind: session.SchemaColumnTag, Type: session.SchemaValueTypeString, Indexed: true}},
		SortableIndexes: []session.SortableIndex{{RuleName: "service_sort", Tags: []string{"service"}}},
	}
	resource := Resource{Type: session.ResourceTypeStream, Name: "logs", Groups: []string{"production"}}
	compiled, compileErr := Compile(QueryPlan{
		Resource:  resource,
		OrderBy:   &Order{IndexRule: "service_sort", Direction: OrderDescending},
		TimeRange: TimeRange{Start: "-30m"},
	}, schema)
	if compileErr != nil {
		t.Fatalf("Compile returned error: %v", compileErr)
	}
	if !strings.Contains(compiled.Query, "ORDER BY service_sort DESC") {
		t.Fatalf("expected index rule in query, got %s", compiled.Query)
	}
	_, tagOrderErr := Compile(QueryPlan{
		Resource:  resource,
		OrderBy:   &Order{IndexRule: "service", Direction: OrderDescending},
		TimeRange: TimeRange{Start: "-30m"},
	}, schema)
	if tagOrderErr == nil || DescribeError(tagOrderErr).Code != "ORDER_INDEX_NOT_SORTABLE" {
		t.Fatalf("expected tag name to be rejected as an index rule, got %v", tagOrderErr)
	}
}

func TestCompileRejectsIdentifierCaseChanges(t *testing.T) {
	schema := session.SchemaSnapshot{
		Type:            session.ResourceTypeStream,
		Name:            "logs",
		Groups:          []string{"production"},
		Columns:         []session.SchemaColumn{{Name: "service", Kind: session.SchemaColumnTag, Type: session.SchemaValueTypeString}},
		SortableIndexes: []session.SortableIndex{{RuleName: "service_sort", Tags: []string{"service"}}},
	}
	resource := Resource{Type: session.ResourceTypeStream, Name: "logs", Groups: []string{"production"}}
	_, projectionErr := Compile(QueryPlan{
		Resource:   resource,
		Projection: []Projection{{Column: "Service"}},
	}, schema)
	if projectionErr == nil || !strings.Contains(projectionErr.Error(), `column "Service"`) {
		t.Fatalf("expected case-sensitive column rejection, got %v", projectionErr)
	}
	_, orderErr := Compile(QueryPlan{
		Resource: resource,
		OrderBy:  &Order{IndexRule: "Service_sort", Direction: OrderDescending},
	}, schema)
	if orderErr == nil || DescribeError(orderErr).Code != "ORDER_INDEX_NOT_SORTABLE" {
		t.Fatalf("expected case-sensitive index rule rejection, got %v", orderErr)
	}
}

func TestCompileSupportsPropertyIDAndEmptyTraceProjection(t *testing.T) {
	propertySchema := session.SchemaSnapshot{
		Type:    session.ResourceTypeProperty,
		Name:    "metadata",
		Groups:  []string{"production"},
		Columns: []session.SchemaColumn{{Name: "region", Kind: session.SchemaColumnTag, Type: session.SchemaValueTypeString}},
	}
	propertyQuery, propertyErr := Compile(QueryPlan{
		Resource: Resource{Type: session.ResourceTypeProperty, Name: "metadata", Groups: []string{"production"}},
		Filter:   &Predicate{Column: "ID", Operator: OperatorEqual, Value: "server-1"},
	}, propertySchema)
	if propertyErr != nil || !strings.Contains(propertyQuery.Query, "WHERE ID = 'server-1'") {
		t.Fatalf("unexpected property ID query: query=%q err=%v", propertyQuery.Query, propertyErr)
	}
	traceSchema := session.SchemaSnapshot{
		Type:    session.ResourceTypeTrace,
		Name:    "traces",
		Groups:  []string{"production"},
		Columns: []session.SchemaColumn{{Name: "trace_id", Kind: session.SchemaColumnTag, Type: session.SchemaValueTypeString}},
	}
	traceQuery, traceErr := Compile(QueryPlan{
		Resource:       Resource{Type: session.ResourceTypeTrace, Name: "traces", Groups: []string{"production"}},
		ProjectionMode: ProjectionModeNone,
		Filter:         &Predicate{Column: "trace_id", Operator: OperatorEqual, Value: "abc123"},
		TimeRange:      TimeRange{Start: "-30m"},
	}, traceSchema)
	if traceErr != nil || !strings.HasPrefix(traceQuery.Query, "SELECT () FROM TRACE") {
		t.Fatalf("unexpected empty trace projection: query=%q err=%v", traceQuery.Query, traceErr)
	}
}

func TestCompileValidatesTimeAndResultBounds(t *testing.T) {
	schema := session.SchemaSnapshot{
		Type:    session.ResourceTypeStream,
		Name:    "logs",
		Groups:  []string{"production"},
		Columns: []session.SchemaColumn{{Name: "service", Kind: session.SchemaColumnTag, Type: session.SchemaValueTypeString}},
	}
	resource := Resource{Type: session.ResourceTypeStream, Name: "logs", Groups: []string{"production"}}
	for testName, plan := range map[string]QueryPlan{
		"invalid time": {Resource: resource, TimeRange: TimeRange{Start: "yesterday"}},
		"large limit":  {Resource: resource, TimeRange: TimeRange{Start: "-30m"}, Limit: maximumLimit + 1},
	} {
		t.Run(testName, func(t *testing.T) {
			if _, compileErr := Compile(plan, schema); compileErr == nil {
				t.Fatal("expected invalid bounded plan to be rejected")
			}
		})
	}
}

func TestCompileTopNUsesRealAggregationCapabilities(t *testing.T) {
	schema := session.SchemaSnapshot{
		Type:           session.ResourceTypeTopN,
		Name:           "service_latency_topn",
		Groups:         []string{"production"},
		Loaded:         true,
		EntityTags:     []string{"service_id"},
		SourceMeasure:  "service_latency",
		FieldValueSort: "SORT_DESC",
		Columns:        []session.SchemaColumn{{Name: "service_id", Kind: session.SchemaColumnTag, Type: session.SchemaValueTypeString}},
	}
	resource := Resource{Type: session.ResourceTypeTopN, Name: "service_latency_topn", Groups: []string{"production"}}
	compiled, compileErr := Compile(QueryPlan{
		Resource:  resource,
		Filter:    &Predicate{Column: "service_id", Operator: OperatorEqual, Value: "checkout"},
		Aggregate: &Aggregate{Function: AggregateMean},
		OrderBy:   &Order{Direction: OrderDescending},
		TimeRange: TimeRange{Start: "-30m"},
		TopN:      10,
	}, schema)
	if compileErr != nil {
		t.Fatalf("Compile returned error: %v", compileErr)
	}
	wantFragment := "FROM MEASURE service_latency_topn IN production TIME > '-30m' WHERE service_id = 'checkout' AGGREGATE BY MEAN ORDER BY DESC"
	if !strings.Contains(compiled.Query, wantFragment) {
		t.Fatalf("unexpected TopN query: %s", compiled.Query)
	}
	_, namedOrderErr := Compile(QueryPlan{
		Resource: resource,
		OrderBy:  &Order{IndexRule: "service_id", Direction: OrderDescending},
		TopN:     10,
	}, schema)
	if namedOrderErr == nil || !strings.Contains(namedOrderErr.Error(), "TOPN order cannot select an index rule") {
		t.Fatalf("expected TOPN named order rejection, got %v", namedOrderErr)
	}
	_, directionErr := Compile(QueryPlan{
		Resource:  resource,
		OrderBy:   &Order{Direction: OrderAscending},
		TimeRange: TimeRange{Start: "-30m"},
		TopN:      10,
	}, schema)
	if directionErr == nil {
		t.Fatal("expected schema-restricted TopN direction to be rejected")
	}
	_, orErr := Compile(QueryPlan{
		Resource: resource,
		Filter: &Predicate{Operator: OperatorOr, Children: []Predicate{
			{Column: "service_id", Operator: OperatorEqual, Value: "checkout"},
			{Column: "service_id", Operator: OperatorEqual, Value: "payment"},
		}},
		TimeRange: TimeRange{Start: "-30m"},
		TopN:      10,
	}, schema)
	if orErr == nil {
		t.Fatal("expected OR in TopN filter to be rejected")
	}
	_, operatorErr := Compile(QueryPlan{
		Resource:  resource,
		Filter:    &Predicate{Column: "service_id", Operator: OperatorIn, Value: []any{"checkout", "payment"}},
		TimeRange: TimeRange{Start: "-30m"},
		TopN:      10,
	}, schema)
	if operatorErr == nil || DescribeError(operatorErr).Code != "TOPN_FILTER_OPERATOR_UNSUPPORTED" {
		t.Fatalf("expected non-equality TopN filter rejection, got %v", operatorErr)
	}
}

// TestCompileTimeBucketWidthValidation pins that a width is checked with the
// same duration rule the server applies (plan.resolveTimeBucket) instead of
// being interpolated into the rendered literal unchecked. A quote-bearing
// width is the case that would otherwise emit BYDBQL the parser rejects.
func TestCompileTimeBucketWidthValidation(t *testing.T) {
	resource := Resource{Type: session.ResourceTypeMeasure, Name: "service_latency", Groups: []string{"production"}}
	plan := func(width string) QueryPlan {
		return QueryPlan{
			Resource:   resource,
			Projection: []Projection{{Column: "service"}, {Aggregate: &Aggregate{Function: AggregateCountDistinct, Column: "service"}}},
			GroupBy:    []string{"service"},
			TimeBucket: &GroupByTimeBucket{Width: width},
			TimeRange:  TimeRange{Start: "-30m"},
		}
	}
	for _, width := range []string{"nonsense", "0s", "-5m", "1m') OR '"} {
		_, compileErr := Compile(plan(width), countDistinctSchema())
		if compileErr == nil || DescribeError(compileErr).Code != "GROUP_BY_TIME_BUCKET_WIDTH_INVALID" {
			t.Fatalf("width %q: expected GROUP_BY_TIME_BUCKET_WIDTH_INVALID, got %v", width, compileErr)
		}
	}
	compiled, compileErr := Compile(plan("5m"), countDistinctSchema())
	if compileErr != nil {
		t.Fatalf("valid width rejected: %v", compileErr)
	}
	if !strings.Contains(compiled.Query, "TIME_BUCKET('5m')") {
		t.Fatalf("expected TIME_BUCKET('5m') in query, got: %s", compiled.Query)
	}
}

// TestCompileBucketedOrderingRejected mirrors the server's own
// validateBucketableOrdering: a bucketed query may not name an index rule and
// may not order descending. Compiling either would produce a query that only
// fails once it reaches the server.
func TestCompileBucketedOrderingRejected(t *testing.T) {
	resource := Resource{Type: session.ResourceTypeMeasure, Name: "service_latency", Groups: []string{"production"}}
	plan := func(order *Order) QueryPlan {
		return QueryPlan{
			Resource:   resource,
			Projection: []Projection{{Column: "service"}, {Aggregate: &Aggregate{Function: AggregateCountDistinct, Column: "service"}}},
			GroupBy:    []string{"service"},
			TimeBucket: &GroupByTimeBucket{Width: "5m"},
			OrderBy:    order,
			TimeRange:  TimeRange{Start: "-30m"},
		}
	}
	if _, compileErr := Compile(plan(&Order{IndexRule: "latency_index", Direction: OrderAscending}), countDistinctSchema()); compileErr == nil {
		t.Fatal("expected an index-rule order on a bucketed query to be rejected")
	}
	if _, compileErr := Compile(plan(&Order{Direction: OrderDescending}), countDistinctSchema()); compileErr == nil {
		t.Fatal("expected a descending order on a bucketed query to be rejected")
	}
	if _, compileErr := Compile(plan(&Order{Direction: OrderAscending}), countDistinctSchema()); compileErr != nil {
		t.Fatalf("ascending time order on a bucketed query must compile: %v", compileErr)
	}
}

// TestCompileTopNRejectsTimeBucket pins that a TOPN plan cannot carry a
// time_bucket, which compileTopN has no way to render and would drop.
func TestCompileTopNRejectsTimeBucket(t *testing.T) {
	_, compileErr := Compile(QueryPlan{
		Resource:   Resource{Type: session.ResourceTypeTopN, Name: "service_latency_topn", Groups: []string{"production"}},
		TopN:       5,
		TimeBucket: &GroupByTimeBucket{Width: "5m"},
		TimeRange:  TimeRange{Start: "-30m"},
	}, countDistinctSchema())
	if compileErr == nil {
		t.Fatal("expected a TOPN plan carrying time_bucket to be rejected")
	}
}
