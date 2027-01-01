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

package bydbql_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/bydbql"
	"github.com/apache/skywalking-banyandb/pkg/query/ql"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

const dateTimeSource = " FROM g.m WHERE host = 'a' AND time >= '1970-01-01T00:00:00Z' AND time < '1970-01-01T00:00:06Z'"

func TestMeasureDateTruncNativeBuckets(t *testing.T) {
	for _, tc := range []struct {
		args, width string
		duration    time.Duration
	}{
		{"'second', time", "1s", time.Second},
		{"'MINUTE', time, 'UTC'", "1m", time.Minute},
		{"'Hour', time", "1h", time.Hour},
		{"'day', time, 'UTC'", "1d", 24 * time.Hour},
	} {
		t.Run(tc.width, func(t *testing.T) {
			call := "DATE_TRUNC(" + tc.args + ")"
			query := "SELECT " + call + " AS bucket, COUNT(v) AS n" + dateTimeSource + " GROUP BY host, " + call
			plan := nativeAggregateExecution(t, query, nativeAggregateSchema()).Plan
			aggregate := plan.Aggregate
			require.True(t, aggregate.SuppressBucketTimestamp)
			require.Equal(t, tc.width, aggregate.TimeBucketWidth)
			require.Equal(t, 1, aggregate.TimeBucketIndex)
			require.Len(t, aggregate.GroupExpressions.Outputs, 1)
			key := aggregate.GroupExpressions.Outputs[0].Expr
			require.Equal(t, "time_bucket", key.Op)
			require.Equal(t, ql.ExpressionTimestamp, key.Type)
			require.Equal(t, int64(tc.duration), key.Literal.Int64)
			require.Len(t, key.Args, 1)
			require.Equal(t, vectorized.RoleTimestamp, key.Args[0].Source.Role)
			require.Equal(t, vectorized.RoleField, aggregate.GroupBy[1].Role)
			require.True(t, aggregate.Outputs[0].Timestamp)
			require.Equal(t, "__ql", aggregate.Outputs[0].Column.TagFamily)
			require.NotNil(t, plan.NativeAggregate)
			require.True(t, plan.NativeAggregate.Aggregate.SuppressBucketTimestamp)
			require.Equal(t, vectorized.RoleTimestamp, plan.NativeAggregate.Aggregate.GroupBy[1].Role)
			require.Len(t, plan.NativeAggregate.Leaves, 1)
			require.Equal(t, tc.width, plan.NativeAggregate.Leaves[0].Request.GetGroupBy().GetTimeBucket().GetWidth())
		})
	}
}

func TestMeasureDateTruncComputedGroups(t *testing.T) {
	schema := nativeAggregateSchema()
	schema.TagFamilies[0].Tags = append(schema.TagFamilies[0].Tags, &databasev1.TagSpec{Name: "created", Type: databasev1.TagType_TAG_TYPE_TIMESTAMP})
	for _, args := range []string{
		"'week', time", "'month', time", "'year', time", "'day', time, 'Asia/Kolkata'", "'hour', time, 'Etc/UTC'",
		"'day', CAST(time AS TIMESTAMP)", "'hour', created::TAG", "'hour', DATE_TRUNC('minute', time)",
		"NULL, time", "'day', time, NULL", "'day', NULL",
	} {
		query := "SELECT DATE_TRUNC(" + args + ") AS bucket, COUNT(v) AS n" + dateTimeSource + " GROUP BY 1"
		plan := nativeAggregateExecution(t, query, schema).Plan
		require.Equal(t, "call", plan.Aggregate.GroupExpressions.Outputs[0].Expr.Op, args)
		require.Empty(t, plan.Aggregate.TimeBucketWidth, args)
		require.False(t, plan.Aggregate.SuppressBucketTimestamp, args)
		require.Nil(t, plan.NativeAggregate, args)
	}
}

func TestMeasureDateTruncBucketPrecedence(t *testing.T) {
	for _, tc := range []struct {
		keys     string
		width    string
		index    int
		suppress bool
	}{
		{"DATE_TRUNC('day', time), DATE_TRUNC('minute', time)", "1d", 0, true},
		{"DATE_TRUNC('week', time), DATE_TRUNC('hour', time)", "1h", 1, true},
		{"TIME_BUCKET('2s'), DATE_TRUNC('day', time)", "2s", 0, false},
		{"DATE_TRUNC('day', time), TIME_BUCKET('2s')", "2s", 1, false},
	} {
		plan := nativeAggregateExecution(t, "SELECT COUNT(v) AS n"+dateTimeSource+" GROUP BY "+tc.keys, nativeAggregateSchema()).Plan
		require.Nil(t, plan.NativeAggregate, tc.keys)
		require.Equal(t, tc.width, plan.Aggregate.TimeBucketWidth)
		require.Equal(t, tc.index, plan.Aggregate.TimeBucketIndex)
		require.Equal(t, tc.suppress, plan.Aggregate.SuppressBucketTimestamp)
		keys := plan.Aggregate.GroupExpressions.Outputs
		require.Len(t, keys, 2)
		require.Equal(t, "time_bucket", keys[tc.index].Expr.Op)
		require.Equal(t, "call", keys[1-tc.index].Expr.Op)
	}
}

func TestMeasureDateTruncRegistryIdentity(t *testing.T) {
	custom, err := ql.NewFunctionRegistry(ql.FunctionDescriptor{
		ID: "DATE_TRUNC", MinArgs: 2, MaxArgs: 2,
		Parameters: []ql.FunctionParameter{{Type: ql.ExpressionString, Static: true}, {Type: ql.ExpressionTimestamp}},
		Resolve:    func([]*ql.Expression) (ql.ExpressionType, error) { return ql.ExpressionTimestamp, nil },
		NewKernel: func(*ql.Expression) (ql.FunctionKernel, error) {
			return func(_ context.Context, row ql.FunctionRow) error {
				row.SetInt64(42)
				return nil
			}, nil
		},
	})
	require.NoError(t, err)
	for _, registry := range []*ql.FunctionRegistry{custom, ql.DefaultFunctionRegistry()} {
		transformer := typedTransformer().WithFunctionRegistry(registry)
		ps, prepareErr := bydbql.Prepare("SELECT DATE_TRUNC('day', time) AS bucket FROM g.m GROUP BY 1")
		require.NoError(t, prepareErr)
		template, compileErr := transformer.CompileMeasure(t.Context(), ps)
		require.NoError(t, compileErr)
		bound, bindErr := ps.Bind(nil)
		require.NoError(t, bindErr)
		execution, bindErr := transformer.BindMeasure(template, bound, time.Time{})
		require.NoError(t, bindErr)
		require.Equal(t, registry != custom, execution.Plan.Aggregate.SuppressBucketTimestamp)
		points := executeMeasureSort(t, execution.Plan)
		require.Len(t, points, 1)
		want := int64(0)
		if registry == custom {
			want = 42
		}
		require.Equal(t, want, points[0].TagFamilies[0].Tags[0].Value.GetTimestamp().AsTime().UnixNano())
	}
}

func TestMeasureDateTimeAggregationTypes(t *testing.T) {
	const day = "DATE_TRUNC('day', time)"
	for _, expr := range []string{"SUM(" + day + ")", "AVG(" + day + ")", "MIN(" + day + ")", "MAX(" + day + ")", "SUM(DECIMAL_FROM_SCALED(" + day + ", 2))"} {
		ps, err := bydbql.Prepare("SELECT " + expr + " FROM g.m")
		require.NoError(t, err)
		template, err := typedTransformer().CompileMeasure(t.Context(), ps)
		require.NoError(t, err)
		_, err = template.BindParams(nil, time.Time{})
		require.ErrorIs(t, err, bydbql.ErrInvalidMeasureQuery, expr)
		require.ErrorIs(t, err, ql.ErrInvalidExpression, expr)
		require.ErrorContains(t, err, "TIMESTAMP")
	}
	plan := typedExecution(t, "SELECT COUNT("+day+") AS n, COUNT(DISTINCT "+day+") AS d, SUM(CAST("+day+" AS INT)) AS total, "+
		"SUM(DATE_PART('second', time)) AS s, SUM(date_part('second', time)) AS again FROM g.m").Plan
	require.Len(t, plan.Aggregate.GroupExpressions.Outputs, 4)
	points := executeMeasureSort(t, plan)
	require.Len(t, points, 1)
	for index, want := range []int64{6, 1, 0, 15, 15} {
		require.Equal(t, want, points[0].Fields[index].Value.GetInt().Value)
	}
}

func TestMeasureDateTimeBindingBeforeEmptyScan(t *testing.T) {
	const empty = " FROM g.m WHERE time >= '1970-01-01T00:00:05Z' AND time < '1970-01-01T00:00:01Z'"
	for _, expr := range []string{
		"DATE_TRUNC('century', time)", "DATE_PART('timezone', time)", "DATE_TRUNC('day', time, '')",
		"DATE_PART('epoch', time, 'Local')", "TZ(time, 'Unknown/Zone')", "DATE_TRUNC(NULL, NULL, 'Local')",
		"DATE_PART('invalid', time, NULL)", "DATE_PART(host, time)", "DATE_TRUNC('day', time, host)", "TZ(time, CAST('UTC' AS STRING))",
		"DATE_PART('day', TZ(time, 'UTC'))", "CASE WHEN FALSE THEN TZ(time, 'Local') ELSE 'skip' END",
	} {
		ps, err := bydbql.Prepare("SELECT " + expr + empty)
		require.NoError(t, err, expr)
		template, err := typedTransformer().CompileMeasure(t.Context(), ps)
		require.NoError(t, err, expr)
		_, err = template.BindParams(nil, time.Time{})
		require.ErrorIs(t, err, bydbql.ErrInvalidMeasureQuery, expr)
		require.ErrorIs(t, err, ql.ErrInvalidExpression, expr)
	}
}

func TestMeasureDateTimeRawProjectionAndFilter(t *testing.T) {
	projection := typedExecution(t, "SELECT DATE_TRUNC('day', time) AS bucket, DATE_PART('second', time) AS s, TZ(time, 'UTC') AS stamp FROM g.m")
	require.Equal(t, "call", projection.Plan.Expressions.Outputs[0].Expr.Op)
	points := executeMeasureSort(t, projection.Plan)
	require.Len(t, points, 6)
	for i, point := range points {
		require.NotNil(t, point.Timestamp)
		require.Equal(t, int64(i), point.Timestamp.AsTime().Unix())
		require.Zero(t, point.TagFamilies[0].Tags[0].Value.GetTimestamp().AsTime().Unix())
		require.Equal(t, int64(i), point.Fields[0].Value.GetInt().Value)
		require.Equal(t, point.Timestamp.AsTime().Format(time.RFC3339Nano), point.Fields[1].Value.GetStr().Value)
	}
	filtered := nativeAggregateExecution(t, "SELECT COUNT(v) AS n"+dateTimeSource+
		" AND DATE_TRUNC('day', time) = CAST(0 AS TIMESTAMP)", nativeAggregateSchema())
	require.NotNil(t, filtered.Plan.Filter)
	require.NotNil(t, filtered.Request.Criteria)
	require.Nil(t, filtered.Plan.NativeAggregate)
	require.Empty(t, filtered.Plan.Aggregate.TimeBucketWidth)
	require.Equal(t, []ql.MillisRange{{Begin: 0, End: 6000}}, filtered.Plan.Ranges)
	require.False(t, filtered.Plan.CanScanSeries())
}

func TestMeasureDateTruncTemplateParallelBinding(t *testing.T) {
	query := "SELECT DISTINCT DATE_TRUNC(?, time, ?) AS bucket, COUNT(v) AS n" + dateTimeSource +
		" GROUP BY 1 HAVING COUNT(v) > 0 ORDER BY bucket"
	ps, err := bydbql.Prepare(query)
	require.NoError(t, err)
	transformer := bydbql.NewTransformerWithSource(nil, typedSource{schema: nativeAggregateSchema()})
	template, err := transformer.CompileMeasure(t.Context(), ps)
	require.NoError(t, err)
	syntaxSize, templateSize := ps.EstimatedSize(), template.EstimatedSize()
	t.Cleanup(func() {
		require.Equal(t, syntaxSize, ps.EstimatedSize())
		require.Equal(t, templateSize, template.EstimatedSize())
	})
	for _, tc := range []struct {
		unit, zone, width string
		start             int64
	}{
		{"hour", "UTC", "1h", 0},
		{"day", "UTC", "1d", 0},
		{"day", "Asia/Shanghai", "", -8 * 3600},
		{"hour", "Asia/Kolkata", "", -1800},
		{"week", "UTC", "", -3 * 86400},
		{"month", "UTC", "", 0},
	} {
		t.Run(tc.unit+"_"+tc.zone, func(t *testing.T) {
			t.Parallel()
			_, bindErr := template.BindParams([]*modelv1.TagValue{strParam(tc.unit), strParam("Local")}, time.Time{})
			require.ErrorIs(t, bindErr, ql.ErrInvalidExpression)
			execution, bindErr := template.BindParams([]*modelv1.TagValue{strParam(tc.unit), strParam(tc.zone)}, time.Time{})
			require.NoError(t, bindErr)
			plan := execution.Plan
			require.Equal(t, tc.width, plan.Aggregate.TimeBucketWidth)
			require.Equal(t, tc.width != "", plan.Aggregate.SuppressBucketTimestamp)
			require.Equal(t, tc.width != "", plan.NativeAggregate != nil)
			points := executeMeasureSort(t, plan)
			require.Len(t, points, 1)
			point := points[0]
			require.Nil(t, point.Timestamp)
			require.Len(t, point.TagFamilies, 1)
			family := point.TagFamilies[0]
			require.Equal(t, "__ql", family.Name)
			require.Len(t, family.Tags, 1)
			require.Equal(t, "bucket", family.Tags[0].Key)
			instant := family.Tags[0].Value.GetTimestamp()
			require.NotNil(t, instant)
			require.Equal(t, tc.start, instant.AsTime().Unix())
		})
	}
}

func TestMeasureDateTimeParameterIdentity(t *testing.T) {
	const query = "SELECT DATE_TRUNC(?, time) AS bucket, COUNT(v) AS n" + dateTimeSource + " GROUP BY "
	transformer := bydbql.NewTransformerWithSource(nil, typedSource{schema: nativeAggregateSchema()})
	ps, err := bydbql.Prepare(query + "DATE_TRUNC(?, time)")
	require.NoError(t, err)
	_, err = transformer.CompileMeasure(t.Context(), ps)
	require.ErrorIs(t, err, bydbql.ErrInvalidMeasureQuery)
	ps, err = bydbql.Prepare(query + "1")
	require.NoError(t, err)
	template, err := transformer.CompileMeasure(t.Context(), ps)
	require.NoError(t, err)
	for _, value := range []*modelv1.TagValue{strParam("century"), intParam(1)} {
		_, err = template.BindParams([]*modelv1.TagValue{value}, time.Time{})
		require.ErrorIs(t, err, ql.ErrInvalidExpression)
	}
	for _, tc := range []struct {
		param *modelv1.TagValue
		width string
	}{{strParam("minute"), "1m"}, {nullParam(), ""}, {strParam("year"), ""}, {strParam("SECOND"), "1s"}} {
		execution, bindErr := template.BindParams([]*modelv1.TagValue{tc.param}, time.Time{})
		require.NoError(t, bindErr)
		require.Equal(t, tc.width, execution.Plan.Aggregate.TimeBucketWidth)
		require.Equal(t, tc.width != "", execution.Plan.NativeAggregate != nil)
	}
}
