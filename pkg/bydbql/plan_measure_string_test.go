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
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/bydbql"
	"github.com/apache/skywalking-banyandb/pkg/query/ql"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

func measureStringSource() *computedGroupSource {
	schema := vectorized.NewBatchSchema([]vectorized.ColumnDef{
		{Name: "host", TagFamily: "default", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeString},
		{Name: "v", Role: vectorized.RoleField, Type: vectorized.ColumnTypeInt64},
		{Name: "time", Role: vectorized.RoleTimestamp, Type: vectorized.ColumnTypeInt64},
	})
	hosts := vectorized.NewColumnFromSlice(vectorized.ColumnTypeString, []string{" API ", "api", "Api", "worker", " WORKER ", "Aé😀", ""})
	hosts.MarkNullAt(6)
	batch := &vectorized.RecordBatch{Schema: schema, Len: hosts.Len(), Columns: []vectorized.Column{
		hosts,
		vectorized.NewColumnFromSlice(vectorized.ColumnTypeInt64, []int64{1, 2, 3, 4, 5, 6, 7}),
		vectorized.NewColumnFromSlice(vectorized.ColumnTypeInt64, []int64{0, 1e9, 2e9, 3e9, 4e9, 5e9, 6e9}),
	}}
	return &computedGroupSource{schema: schema, batch: batch}
}

func executeStringPlan(t *testing.T, plan *ql.RawPlan) []*measurev1.DataPoint {
	t.Helper()
	source := measureStringSource()
	ctx := vectorized.WithQueryMemoryTracker(t.Context(), 2<<20)
	op, err := ql.WrapRaw(ctx, source, plan)
	require.NoError(t, err)
	iterator, err := ql.RawIterator(ctx, op)
	require.NoError(t, err)
	var points []*measurev1.DataPoint
	for iterator.Next() {
		for _, row := range iterator.Current() {
			points = append(points, row.DataPoint)
		}
	}
	require.NoError(t, iterator.Close())
	require.Equal(t, 1, source.closes)
	require.Zero(t, vectorized.QueryMemoryTracker(ctx, 0).Used())
	return points
}

func TestMeasureStringGrouping(t *testing.T) {
	for _, key := range []string{"LOWER(TRIM(host))", "1"} {
		execution := typedExecution(t, "SELECT lower(trim(host)) AS node, SUM(v) AS total FROM g.m GROUP BY "+key+" ORDER BY node ASC NULLS LAST")
		require.Nil(t, execution.Plan.NativeAggregate)
		require.Equal(t, ql.FunctionID("LOWER"), execution.Plan.Aggregate.GroupExpressions.Outputs[0].Expr.Function)
		points := executeStringPlan(t, execution.Plan)
		require.Len(t, points, 4)
		for i, value := range []string{"api", "aé😀", "worker"} {
			require.Equal(t, value, points[i].Fields[0].Value.GetStr().Value)
		}
		require.NotNil(t, points[3].Fields[0].Value.GetNull())
		for i, total := range []int64{6, 6, 9, 7} {
			require.Equal(t, total, points[i].Fields[1].Value.GetInt().Value)
		}
	}
}

func TestMeasureStringFilterAndProjection(t *testing.T) {
	execution := typedExecution(t, "SELECT CONCAT(UPPER(SUBSTR(host, 1, 2)), NULL, '/', CAST(v AS STRING)) AS label, "+
		"LENGTH(host) AS size FROM g.m WHERE LENGTH(host) > 5 ORDER BY v LIMIT 2")
	require.Equal(t, []string{"host"}, execution.Request.TagProjection.TagFamilies[0].Tags)
	require.Equal(t, uint32(math.MaxUint32), execution.Request.Limit)
	require.Nil(t, execution.Request.Criteria)
	require.NotNil(t, execution.Plan.Filter)
	require.False(t, execution.Plan.CanScanSeries())
	points := executeStringPlan(t, execution.Plan)
	require.Len(t, points, 2)
	for i, label := range []string{"WO/4", " W/5"} {
		require.Len(t, points[i].Fields, 2)
		require.Equal(t, "label", points[i].Fields[0].Name)
		require.Equal(t, label, points[i].Fields[0].Value.GetStr().Value)
		require.Equal(t, int64(6+2*i), points[i].Fields[1].Value.GetInt().Value)
	}
}

func TestMeasureStringAggregateInputAndDistinct(t *testing.T) {
	execution := typedExecution(t, "SELECT SUM(LENGTH(host)) AS total, SUM(length(host)) AS copy FROM g.m")
	require.Nil(t, execution.Plan.NativeAggregate)
	require.Len(t, execution.Plan.Aggregate.Calls, 1)
	points := executeStringPlan(t, execution.Plan)
	require.Len(t, points, 1)
	require.EqualValues(t, 28, points[0].Fields[0].Value.GetInt().Value)
	require.EqualValues(t, 28, points[0].Fields[1].Value.GetInt().Value)

	execution = typedExecution(t, "SELECT LOWER(TRIM(host)) AS node FROM g.m GROUP BY 1 HAVING LENGTH(LOWER(TRIM(host))) > 3")
	points = executeStringPlan(t, execution.Plan)
	require.Len(t, points, 1)
	require.Equal(t, "worker", points[0].Fields[0].Value.GetStr().Value)

	execution = typedExecution(t, "SELECT DISTINCT LOWER(TRIM(host)) AS node FROM g.m ORDER BY lower(trim(host)) LIMIT 1 OFFSET 1")
	require.Equal(t, "node", execution.Plan.Sort.Keys[0].Expr.Source.Name)
	points = executeStringPlan(t, execution.Plan)
	require.Len(t, points, 1)
	require.Equal(t, "aé😀", points[0].Fields[0].Value.GetStr().Value)
}

func TestMeasureStringSignedLengthParameters(t *testing.T) {
	execution := typedExecution(t, "SELECT SUBSTR(TRIM(host), 1, --?) AS prefix, SUBSTR(host, 1, -+?) AS missing FROM g.m ORDER BY v LIMIT 1",
		intParam(2), nullParam())
	points := executeStringPlan(t, execution.Plan)
	require.Len(t, points, 1)
	require.Equal(t, "AP", points[0].Fields[0].Value.GetStr().Value)
	require.NotNil(t, points[0].Fields[1].Value.GetNull())
}

func TestMeasureStringInvalidBindBeforeEmptyScan(t *testing.T) {
	const empty = " FROM g.m WHERE time >= '1970-01-01T00:00:05Z' AND time < '1970-01-01T00:00:01Z'"
	for _, tc := range []struct {
		expr   string
		params []*modelv1.TagValue
	}{
		{"LOWER(v)", nil},
		{"UPPER()", nil},
		{"LENGTH(host, host)", nil},
		{"TRIM(NULL, v)", nil},
		{"CONCAT(host)", nil},
		{"CONCAT(NULL, v)", nil},
		{"CONCAT(host, ?)", []*modelv1.TagValue{strArrayParam("a", "b")}},
		{"SUBSTR(host, f)", nil},
		{"SUBSTR(NULL, 1, -1)", nil},
		{"SUBSTR(host, 1, -9223372036854775808)", nil},
		{"SUBSTR(host, 1, ?)", []*modelv1.TagValue{intParam(-1)}},
		{"SUBSTR(host, 1, -?)", []*modelv1.TagValue{intParam(1)}},
		{"SUBSTR(host, 1, +?)", []*modelv1.TagValue{intParam(-1)}},
		{"SUBSTR(host, 1, --?)", []*modelv1.TagValue{intParam(-1)}},
		{"SUBSTR(host, 1, -?)", []*modelv1.TagValue{intParam(math.MinInt64)}},
		{"CASE WHEN FALSE THEN SUBSTR(host, 1, -1) ELSE host END", nil},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			ps, err := bydbql.Prepare("SELECT " + tc.expr + empty)
			require.NoError(t, err)
			template, err := typedTransformer().CompileMeasure(t.Context(), ps)
			require.NoError(t, err)
			_, err = template.BindParams(tc.params, time.Time{})
			require.ErrorIs(t, err, bydbql.ErrInvalidMeasureQuery)
			require.ErrorIs(t, err, ql.ErrInvalidExpression)
		})
	}
}

func TestMeasureStringLengthCheckedOnReachedRows(t *testing.T) {
	for _, length := range []string{"1 - 2", "CAST('-1' AS INT)", "CASE WHEN TRUE THEN -1 ELSE 1 END", "-LENGTH('x')", "v - 2"} {
		t.Run(length, func(t *testing.T) {
			expr := "SUBSTR(host, 1, " + length + ")"
			guarded := typedExecution(t, "SELECT CASE WHEN FALSE THEN "+expr+" ELSE host END AS text FROM g.m")
			require.Len(t, executeStringPlan(t, guarded.Plan), 7)
			reached := typedExecution(t, "SELECT "+expr+" AS text FROM g.m")
			ctx := vectorized.WithQueryMemoryTracker(t.Context(), 1<<20)
			src := measureStringSource()
			op, err := ql.WrapRaw(ctx, src, reached.Plan)
			require.NoError(t, err)
			require.NoError(t, op.Init(ctx))
			_, err = op.NextBatch(ctx)
			require.ErrorIs(t, err, ql.ErrInvalidExpression)
			require.NoError(t, op.Close())
			require.Equal(t, 1, src.closes)
			require.Zero(t, vectorized.QueryMemoryTracker(ctx, 0).Used())
		})
	}
	masked := typedExecution(t, "SELECT SUBSTR(host, 1, v - 2) AS prefix FROM g.m WHERE v > 1")
	points := executeStringPlan(t, masked.Plan)
	require.Len(t, points, 6)
	require.Equal(t, "", points[0].Fields[0].Value.GetStr().Value)
	require.Equal(t, "A", points[1].Fields[0].Value.GetStr().Value)
}

func TestMeasureStringTemplateParallelBinding(t *testing.T) {
	statement, err := bydbql.Prepare("SELECT SUBSTR(TRIM(host, ?), ?, -?) AS prefix FROM g.m ORDER BY v LIMIT 1")
	require.NoError(t, err)
	template, err := typedTransformer().CompileMeasure(t.Context(), statement)
	require.NoError(t, err)
	syntaxSize, templateSize := statement.EstimatedSize(), template.EstimatedSize()
	t.Cleanup(func() {
		require.Equal(t, syntaxSize, statement.EstimatedSize())
		require.Equal(t, templateSize, template.EstimatedSize())
	})
	for i := range 12 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			_, bindErr := template.BindParams([]*modelv1.TagValue{strParam(" "), intParam(1), intParam(1)}, time.Time{})
			require.ErrorIs(t, bindErr, ql.ErrInvalidExpression)
			cut := []string{" ", " A"}[i%2]
			start, length := i%3, i%2+1
			params := []*modelv1.TagValue{strParam(cut), intParam(int64(start + 1)), intParam(int64(-length))}
			execution, bindErr := template.BindParams(params, time.Time{})
			require.NoError(t, bindErr)
			points := executeStringPlan(t, execution.Plan)
			require.Len(t, points, 1)
			input := []string{"API", "PI"}[i%2]
			require.Equal(t, input[start:min(start+length, len(input))], points[0].Fields[0].Value.GetStr().Value)
		})
	}
}
