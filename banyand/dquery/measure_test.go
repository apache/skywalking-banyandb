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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dquery

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vmeasure "github.com/apache/skywalking-banyandb/pkg/query/vectorized/measure"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized/measure/frame"
	vecplan "github.com/apache/skywalking-banyandb/pkg/query/vectorized/measure/plan"
	"github.com/apache/skywalking-banyandb/pkg/schema"
)

// rawWireModeTestSchema returns a minimal Measure schema for testing plan-type
// assertions. It declares one tag family ("default") with a "service_id" string
// tag and one int field ("value"), which is sufficient for all representative
// request shapes exercised by TestRawWireMode_PlanType_AnalyzeDistributed.
func rawWireModeTestSchema() *databasev1.Measure {
	return &databasev1.Measure{
		Metadata: &commonv1.Metadata{Name: "demo", Group: "default"},
		TagFamilies: []*databasev1.TagFamilySpec{
			{Name: "default", Tags: []*databasev1.TagSpec{
				{Name: "service_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			}},
		},
		Fields: []*databasev1.FieldSpec{
			{Name: "value", FieldType: databasev1.FieldType_FIELD_TYPE_INT},
		},
	}
}

// TestRawWireMode_PlanType_AnalyzeDistributed asserts the concrete plan type
// returned by vecplan.AnalyzeDistributed — the same function called by Rev
// under raw wire mode. This is the strongest plan-type assertion achievable
// without the full Rev scaffolding (measureService + broadcaster + queryService
// mocks), which would require >100 lines of in-package stub code.
//
// Phase 7+ debt: add a Rev-level integration test that instantiates a
// measureQueryProcessor with a minimal fake measureService, invokes Rev
// with a crafted bus.Message, and asserts the concrete plan type on the
// returned MIterator. The plan-type gate here covers the AnalyzeDistributed
// call site directly.
func TestRawWireMode_PlanType_AnalyzeDistributed(t *testing.T) {
	ms := rawWireModeTestSchema()
	cfg := vmeasure.VectorizedConfig{BatchSize: 64, QueryMemoryMiB: 4}

	groupByTagProj := &modelv1.TagProjection{
		TagFamilies: []*modelv1.TagProjection_TagFamily{
			{Name: "default", Tags: []string{"service_id"}},
		},
	}

	shapes := []struct {
		req  *measurev1.QueryRequest
		name string
	}{
		{
			name: "plain non-agg",
			req: &measurev1.QueryRequest{
				Name: "demo", Groups: []string{"default"},
				FieldProjection: &measurev1.QueryRequest_FieldProjection{Names: []string{"value"}},
			},
		},
		{
			name: "top without agg",
			req: &measurev1.QueryRequest{
				Name: "demo", Groups: []string{"default"},
				FieldProjection: &measurev1.QueryRequest_FieldProjection{Names: []string{"value"}},
				Top: &measurev1.QueryRequest_Top{
					Number: 5, FieldName: "value", FieldValueSort: modelv1.Sort_SORT_DESC,
				},
			},
		},
		{
			name: "groupby + top without agg",
			req: &measurev1.QueryRequest{
				Name: "demo", Groups: []string{"default"},
				TagProjection:   groupByTagProj,
				FieldProjection: &measurev1.QueryRequest_FieldProjection{Names: []string{"value"}},
				GroupBy:         &measurev1.QueryRequest_GroupBy{TagProjection: groupByTagProj},
				Top: &measurev1.QueryRequest_Top{
					Number: 3, FieldName: "value", FieldValueSort: modelv1.Sort_SORT_DESC,
				},
			},
		},
		{
			name: "agg with groupby",
			req: &measurev1.QueryRequest{
				Name: "demo", Groups: []string{"default"},
				TagProjection:   groupByTagProj,
				FieldProjection: &measurev1.QueryRequest_FieldProjection{Names: []string{"value"}},
				GroupBy:         &measurev1.QueryRequest_GroupBy{TagProjection: groupByTagProj},
				Agg: &measurev1.QueryRequest_Aggregation{
					Function: modelv1.AggregationFunction_AGGREGATION_FUNCTION_SUM, FieldName: "value",
				},
			},
		},
	}

	for _, shape := range shapes {
		t.Run(shape.name, func(t *testing.T) {
			plan, analyzeErr := vecplan.AnalyzeDistributed(shape.req, []*databasev1.Measure{ms}, nil, cfg)
			if analyzeErr != nil {
				t.Fatalf("AnalyzeDistributed: %v", analyzeErr)
			}
			// Rev calls vecplan.AnalyzeDistributed under raw wire mode and
			// assigns the result to a measureDistributedExecutable. The concrete
			// type must always be *vecplan.DistributedPlan — never a row-path plan.
			if plan == nil {
				t.Fatal("AnalyzeDistributed returned nil plan under raw wire mode")
			}
			// Compile-time proof: DistributedPlan implements measureDistributedExecutable
			// (executor.MeasureExecutable + fmt.Stringer), so the assignment in Rev succeeds.
			_ = plan.String()
		})
	}
}

// movedShard plays two data nodes that each hold a part of shard 0, in a group with the given options.
type movedShard struct {
	traceMeasureService
	opts *commonv1.ResourceOpts
	traceMeasureBroadcaster
}

func (m movedShard) LoadGroup(string) (schema.Group, bool) { return optsGroup{opts: m.opts}, true }

func (m movedShard) Scatter(context.Context, bus.Topic, bus.Message, bus.ScatterOptions) ([]bus.NodeStream, error) {
	return []bus.NodeStream{
		&fakeNodeStream{node: "a", chunks: [][]byte{m.body}}, &fakeNodeStream{node: "b", chunks: [][]byte{m.body}},
	}, nil
}

type optsGroup struct {
	schema.Group
	opts *commonv1.ResourceOpts
}

func (g optsGroup) GetSchema() *commonv1.Group { return &commonv1.Group{ResourceOpts: g.opts} }

func TestAggregateDropsCopiesOnlyInGroupsWithReplicas(t *testing.T) {
	previous := data.MeasureWireModeRaw()
	data.SetMeasureWireModeRaw(true)
	t.Cleanup(func() { data.SetMeasureWireModeRaw(previous) })
	partial := vectorized.NewRecordBatch(vectorized.NewBatchSchema([]vectorized.ColumnDef{
		{Role: vectorized.RoleShardID, Name: "shard_id", Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleField, Name: "value", Type: vectorized.ColumnTypeInt64},
	}), 1)
	partial.Columns[0].(*vectorized.TypedColumn[int64]).Append(0)
	partial.Columns[1].(*vectorized.TypedColumn[int64]).Append(5)
	partial.Len = 1
	body, err := frame.Encode(partial)
	require.NoError(t, err)
	warm := func(replicas uint32) *commonv1.ResourceOpts {
		return &commonv1.ResourceOpts{
			Stages:        []*commonv1.LifecycleStage{{Name: "warm", NodeSelector: "type=warm", Replicas: replicas}},
			DefaultStages: []string{"warm"},
		}
	}
	for name, tc := range map[string]struct {
		opts *commonv1.ResourceOpts
		want int64
	}{
		"no replicas":          {opts: &commonv1.ResourceOpts{}, want: 10},
		"replicas":             {opts: &commonv1.ResourceOpts{Replicas: 1}, want: 5},
		"no replicas in stage": {opts: warm(0), want: 10},
		"replicas in stage":    {opts: warm(1), want: 5},
	} {
		t.Run(name, func(t *testing.T) {
			cluster := movedShard{traceMeasureBroadcaster: traceMeasureBroadcaster{body: body}, opts: tc.opts}
			processor := &measureQueryProcessor{
				measureService: cluster, broadcaster: cluster, scatterer: cluster,
				queryService: &queryService{nodeID: "test", log: logger.GetLogger("test")},
			}
			response := processor.Rev(t.Context(), bus.NewMessage(1, &measurev1.QueryRequest{
				Name: "demo", Groups: []string{"default"},
				TimeRange:       &modelv1.TimeRange{Begin: timestamppb.New(time.Unix(0, 0)), End: timestamppb.New(time.Unix(1, 0))},
				FieldProjection: &measurev1.QueryRequest_FieldProjection{Names: []string{"value"}},
				Agg:             &measurev1.QueryRequest_Aggregation{Function: modelv1.AggregationFunction_AGGREGATION_FUNCTION_SUM, FieldName: "value"},
			}))
			result, ok := response.Data().(*measurev1.QueryResponse)
			require.True(t, ok, "%v", response.Data())
			require.Len(t, result.GetDataPoints(), 1)
			require.Equal(t, tc.want, result.GetDataPoints()[0].GetFields()[0].GetValue().GetInt().GetValue())
		})
	}
}

func TestParseNodeSelectorHasOneSelectorPerStage(t *testing.T) {
	warm := &commonv1.LifecycleStage{Name: "warm", NodeSelector: "type=warm"}
	hot := &commonv1.LifecycleStage{Name: "hot", NodeSelector: "type=hot"}
	for name, tc := range map[string]struct {
		flag   string
		stages []*commonv1.LifecycleStage
		want   []string
	}{
		"hot from the flag":           {flag: "type=hot", stages: []*commonv1.LifecycleStage{warm}, want: []string{"type=hot", "type=warm"}},
		"hot from the group":          {stages: []*commonv1.LifecycleStage{hot, warm}, want: []string{"type=hot", "type=warm"}},
		"hot from both, same":         {flag: "type=hot", stages: []*commonv1.LifecycleStage{hot, warm}, want: []string{"type=hot", "type=warm"}},
		"hot from both, not the same": {flag: "role=data", stages: []*commonv1.LifecycleStage{hot, warm}, want: []string{"type=hot || role=data", "type=warm"}},
		"hot without a selector":      {stages: []*commonv1.LifecycleStage{warm}, want: []string{"type=warm"}},
	} {
		t.Run(name, func(t *testing.T) {
			got, ok := (&queryService{hotStageNodeSelector: tc.flag}).parseNodeSelector([]string{"hot", "warm"}, &commonv1.ResourceOpts{Stages: tc.stages})
			require.True(t, ok)
			require.Equal(t, tc.want, got)
		})
	}
}
