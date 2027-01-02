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

package plan

import (
	"context"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/query"
	logicalmeasure "github.com/apache/skywalking-banyandb/pkg/query/logical/measure"
)

func TestDispatchSeriesBatchesCompleteRawInput(t *testing.T) {
	schema, logicalSchema, metadata, ec := dispatchSchemaFixture(t)
	req := bareReq()
	req.Limit = math.MaxUint32
	before := proto.Clone(req)
	result, _, err := DispatchSeriesBatches(context.Background(), req, metadata, schema, logicalSchema, ec, dispatchCfg(), false, false)
	require.NoError(t, err)
	require.True(t, ec.called)
	require.NotNil(t, ec.lastOpts.Order)
	require.Equal(t, index.OrderByTypeSeries, ec.lastOpts.Order.Type)
	require.Equal(t, modelv1.Sort_SORT_ASC, ec.lastOpts.Order.Sort)
	require.True(t, proto.Equal(before, req), "dispatch must not mutate the bound request")
	require.NoError(t, result.Close())
	result, _, err = DispatchBatches(context.Background(), req, metadata, schema, logicalSchema, ec, dispatchCfg(), false, false)
	require.NoError(t, err)
	require.Nil(t, ec.lastOpts.Order)
	require.NoError(t, result.Close())
}

func TestDispatchSeriesBatchesRejectsOrderSensitiveInput(t *testing.T) {
	cases := []struct {
		mutate func(*measurev1.QueryRequest)
		name   string
	}{
		{name: "limited", mutate: func(r *measurev1.QueryRequest) { r.Limit = 10 }},
		{name: "offset", mutate: func(r *measurev1.QueryRequest) { r.Offset = 1 }},
		{name: "ordered", mutate: func(r *measurev1.QueryRequest) { r.OrderBy = &modelv1.QueryOrder{} }},
		{name: "grouped", mutate: func(r *measurev1.QueryRequest) { r.GroupBy = &measurev1.QueryRequest_GroupBy{} }},
		{name: "aggregate", mutate: func(r *measurev1.QueryRequest) { r.Agg = &measurev1.QueryRequest_Aggregation{} }},
		{name: "top", mutate: func(r *measurev1.QueryRequest) { r.Top = &measurev1.QueryRequest_Top{} }},
		{name: "multiple_groups", mutate: func(r *measurev1.QueryRequest) { r.Groups = append(r.Groups, "other") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			schema, logicalSchema, metadata, ec := dispatchSchemaFixture(t)
			req := bareReq()
			req.Limit = math.MaxUint32
			tc.mutate(req)
			_, _, err := DispatchSeriesBatches(context.Background(), req, metadata, schema, logicalSchema, ec, dispatchCfg(), false, false)
			require.Error(t, err)
			require.False(t, ec.called)
		})
	}
}

func TestDispatchSeriesBatchesRejectsNonlocalModes(t *testing.T) {
	for _, partial := range []bool{false, true} {
		schema, logicalSchema, metadata, ec := dispatchSchemaFixture(t)
		schema.IndexMode = !partial
		req := bareReq()
		req.Limit = math.MaxUint32
		_, _, err := DispatchSeriesBatches(context.Background(), req, metadata, schema, logicalSchema, ec, dispatchCfg(), partial, false)
		require.Error(t, err)
		require.False(t, ec.called)
	}
}

type monotonicLease struct{}

func (monotonicLease) Charge(uint64) error { return nil }
func (monotonicLease) Refund(uint64)       {}
func (monotonicLease) Limit() uint64       { return math.MaxInt64 }
func (monotonicLease) Used() uint64        { return 0 }
func (monotonicLease) Peak() uint64        { return 0 }
func (monotonicLease) Owner() any          { return nil }

// TestAggregationScansInSeriesOrder covers which aggregations may leave the time order.
func TestAggregationScansInSeriesOrder(t *testing.T) {
	tags := func(names ...string) *modelv1.TagProjection {
		return &modelv1.TagProjection{TagFamilies: []*modelv1.TagProjection_TagFamily{{Name: defaultName, Tags: names}}}
	}
	for _, tt := range []struct {
		mutate func(*measurev1.QueryRequest, *databasev1.Measure)
		name   string
		series bool
	}{
		{name: "the projected tags are the group keys", series: true},
		{name: "no projected tag", series: true, mutate: func(req *measurev1.QueryRequest, _ *databasev1.Measure) {
			req.GroupBy, req.TagProjection = nil, nil
		}},
		{name: "a criteria tag that is not projected", series: true, mutate: func(req *measurev1.QueryRequest, _ *databasev1.Measure) {
			req.GroupBy.TagProjection, req.TagProjection = tags("region"), tags("region")
			req.Criteria = &modelv1.Criteria{Exp: &modelv1.Criteria_Condition{Condition: &modelv1.Condition{
				Name: "svc", Op: modelv1.Condition_BINARY_OP_EQ,
				Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "a"}}},
			}}}
		}},
		{name: "a top, an offset and a limit", series: true, mutate: func(req *measurev1.QueryRequest, _ *databasev1.Measure) {
			req.Top = &measurev1.QueryRequest_Top{Number: 3, FieldName: fieldValue, FieldValueSort: modelv1.Sort_SORT_DESC}
			req.Offset, req.Limit = 1, 2
		}},
		{name: "a projected tag that is not a group key", mutate: func(req *measurev1.QueryRequest, _ *databasev1.Measure) {
			req.TagProjection = tags("svc", "region")
		}},
		{name: "an order by", mutate: func(req *measurev1.QueryRequest, _ *databasev1.Measure) {
			req.OrderBy = &modelv1.QueryOrder{Sort: modelv1.Sort_SORT_DESC}
		}},
		{name: "a time bucket", mutate: func(req *measurev1.QueryRequest, m *databasev1.Measure) {
			m.Interval = "1m"
			req.GroupBy.TimeBucket = &measurev1.QueryRequest_GroupBy_TimeBucket{Width: "1m"}
		}},
		{name: "a decimal field", mutate: func(_ *measurev1.QueryRequest, m *databasev1.Measure) {
			m.Fields[0].FieldType = databasev1.FieldType_FIELD_TYPE_FLOAT
		}},
		{name: "the mean of a tag", mutate: func(req *measurev1.QueryRequest, _ *databasev1.Measure) {
			req.Agg = &measurev1.QueryRequest_Aggregation{
				Function: modelv1.AggregationFunction_AGGREGATION_FUNCTION_MEAN, TagFamily: defaultName, TagName: tagCount,
			}
		}},
		{name: "an array key", mutate: func(req *measurev1.QueryRequest, _ *databasev1.Measure) {
			req.GroupBy.TagProjection, req.TagProjection = tags(tagIntArray), tags(tagIntArray)
		}},
		{name: "no aggregate", mutate: func(req *measurev1.QueryRequest, _ *databasev1.Measure) { req.Agg = nil }},
		{name: "index mode", mutate: func(_ *measurev1.QueryRequest, m *databasev1.Measure) { m.IndexMode = true }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			measureSchema, _, metadata, ec := dispatchSchemaFixture(t)
			measureSchema.Entity = &databasev1.Entity{TagNames: []string{"svc"}}
			req := bareReq()
			req.TagProjection = tags("svc")
			req.GroupBy = &measurev1.QueryRequest_GroupBy{TagProjection: tags("svc"), FieldName: fieldValue}
			req.Agg = &measurev1.QueryRequest_Aggregation{Function: modelv1.AggregationFunction_AGGREGATION_FUNCTION_SUM, FieldName: fieldValue}
			if tt.mutate != nil {
				tt.mutate(req, measureSchema)
			}
			logicalSchema, err := logicalmeasure.BuildSchema(measureSchema, nil)
			require.NoError(t, err)
			_, _, err = Dispatch(context.Background(), req, metadata, measureSchema, logicalSchema, ec, dispatchCfg(), false, false)
			require.NoError(t, err)
			require.True(t, ec.called)
			require.Equal(t, tt.series, ec.lastOpts.Order != nil && ec.lastOpts.Order.Type == index.OrderByTypeSeries)

			// A lease that takes no refunds keeps every aggregation in time order.
			lease := query.WithBudgetLease(context.Background(), monotonicLease{})
			_, _, err = Dispatch(lease, req, metadata, measureSchema, logicalSchema, ec, dispatchCfg(), false, false)
			require.NoError(t, err)
			require.False(t, ec.lastOpts.Order != nil && ec.lastOpts.Order.Type == index.OrderByTypeSeries)
		})
	}
}

// TestAggregationKeepsTheTimeOrderOfItsGroups gives the scan's rows series by series. The limit keeps the earliest groups.
func TestAggregationKeepsTheTimeOrderOfItsGroups(t *testing.T) {
	ec := &mgBatchEC{schema: testMeasureSchema(), batches: [][]mgRowSpec{
		{{tag: "late", sid: 1, ts: 30, value: 1}}, {{tag: "early", sid: 2, ts: 10, value: 1}}, {{tag: "middle", sid: 3, ts: 20, value: 1}},
	}}
	logicalSchema, err := logicalmeasure.BuildSchema(ec.schema, nil)
	require.NoError(t, err)
	req := bareReq()
	req.TagProjection = &modelv1.TagProjection{TagFamilies: []*modelv1.TagProjection_TagFamily{{Name: defaultName, Tags: []string{"svc"}}}}
	req.GroupBy = &measurev1.QueryRequest_GroupBy{TagProjection: req.TagProjection, FieldName: fieldValue}
	req.Agg = &measurev1.QueryRequest_Aggregation{Function: modelv1.AggregationFunction_AGGREGATION_FUNCTION_SUM, FieldName: fieldValue}
	req.Limit = 2
	iter, _, err := Dispatch(context.Background(), req, ec.schema.GetMetadata(), ec.schema, logicalSchema, ec, dispatchCfg(), false, false)
	require.NoError(t, err)
	defer iter.Close()
	var got []string
	for iter.Next() {
		got = append(got, iter.Current()[0].GetDataPoint().GetTagFamilies()[0].GetTags()[0].GetValue().GetStr().GetValue())
	}
	require.Equal(t, []string{"early", "middle"}, got)
}
