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
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/data"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vmeasure "github.com/apache/skywalking-banyandb/pkg/query/vectorized/measure"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized/measure/frame"
)

// multiGroupBucketedRequest is a time-bucketed sum grouped by svc over the groups of schemas, projecting tags.
func multiGroupBucketedRequest(schemas []*databasev1.Measure, tags ...string) *measurev1.QueryRequest {
	groups := make([]string, 0, len(schemas))
	for _, schema := range schemas {
		groups = append(groups, schema.GetMetadata().GetGroup())
	}
	return &measurev1.QueryRequest{
		Name: "demo", Groups: groups,
		TagProjection:   &modelv1.TagProjection{TagFamilies: []*modelv1.TagProjection_TagFamily{{Name: defaultName, Tags: tags}}},
		FieldProjection: &measurev1.QueryRequest_FieldProjection{Names: []string{fieldValue}},
		GroupBy: &measurev1.QueryRequest_GroupBy{
			TagProjection: projTagProj(),
			TimeBucket:    &measurev1.QueryRequest_GroupBy_TimeBucket{Width: "1s"},
		},
		Agg: &measurev1.QueryRequest_Aggregation{Function: modelv1.AggregationFunction_AGGREGATION_FUNCTION_SUM, FieldName: fieldValue},
	}
}

func multiGroupPlan(t *testing.T, req *measurev1.QueryRequest, schemas ...*databasev1.Measure) *DistributedPlan {
	t.Helper()
	plan, err := AnalyzeDistributed(req, schemas, nil, vmeasure.VectorizedConfig{BatchSize: 16, QueryMemoryMiB: 64})
	require.NoError(t, err)
	return plan
}

// twoGroups is the plan of a bucketed sum by svc over groupA and groupB; indexModeB makes groupB index-mode, which
// keeps the query on the path that reduces after the scan.
func twoGroups(t *testing.T, indexModeB bool) *DistributedPlan {
	t.Helper()
	a, b := testMeasureSchemaForGroup("groupA"), testMeasureSchemaForGroup("groupB")
	b.IndexMode = indexModeB
	return multiGroupPlan(t, multiGroupBucketedRequest([]*databasev1.Measure{a, b}, tagSvc), a, b)
}

func TestMultiGroupBucketsKeepGroupsApartAndDedupReplicasWithinAGroup(t *testing.T) {
	pins := vectorized.OutstandingOwnerPins()
	// Both groups report shard 0 for x: they are different data, not replicas, so 5 + 18 = 23. Within groupB, nodes
	// b0 and b1 hold replicas of the same shard and count once.
	replica := func(name string) *chunkStream {
		return nodeStreamOf(name, bucketPartialChunk(t, bucketPartial{svc: "x", shard: 0, bucket: 1000, sum: 18}))
	}
	cluster := groupedCluster(
		[]*chunkStream{nodeStreamOf("a0", bucketPartialChunk(t, bucketPartial{svc: "x", shard: 0, bucket: 1000, sum: 5}))},
		[]*chunkStream{replica("b0"), replica("b1")},
	)
	rows, _ := runBucketed(t, twoGroups(t, false), cluster)
	require.Equal(t, []bucketPartial{{bucket: 1000, svc: "x", sum: 23}}, rows)
	require.Equal(t, pins, vectorized.OutstandingOwnerPins())
}

func TestMultiGroupBucketsAreEmittedOnceEveryGroupHasPassedThem(t *testing.T) {
	// groupA runs ahead; a bucket must wait for groupB, the slow input, to pass it as well.
	cluster := groupedCluster(
		[]*chunkStream{nodeStreamOf("a0",
			bucketPartialChunk(t, bucketPartial{svc: "x", shard: 0, bucket: 1000, sum: 1}),
			bucketPartialChunk(t, bucketPartial{svc: "x", shard: 0, bucket: 2000, sum: 2}),
			bucketPartialChunk(t, bucketPartial{svc: "x", shard: 0, bucket: 3000, sum: 3}),
			bucketPartialChunk(t, bucketPartial{svc: "x", shard: 0, bucket: 4000, sum: 4}),
		)},
		[]*chunkStream{nodeStreamOf("b0",
			bucketPartialChunk(t, bucketPartial{svc: "x", shard: 0, bucket: 1000, sum: 10}),
			bucketPartialChunk(t, bucketPartial{svc: "y", shard: 0, bucket: 2000, sum: 20}),
			bucketPartialChunk(t, bucketPartial{svc: "x", shard: 0, bucket: 4000, sum: 40}),
		)},
	)
	rows, served := runBucketed(t, twoGroups(t, false), cluster)
	require.Equal(t, []bucketPartial{
		{bucket: 1000, svc: "x", sum: 11},
		{bucket: 2000, svc: "x", sum: 2},
		{bucket: 2000, svc: "y", sum: 20},
		{bucket: 3000, svc: "x", sum: 3},
		{bucket: 4000, svc: "x", sum: 44},
	}, rows)
	require.Equal(t, []int{2, 2}, served,
		"bucket 1000 is out once both groups have sent a later bucket, with two of groupA's four chunks still unread")
}

func TestMultiGroupBucketsMatchTheReductionAfterTheScan(t *testing.T) {
	input := func() *scriptedCluster {
		return groupedCluster(
			[]*chunkStream{
				nodeStreamOf("a0",
					bucketPartialChunk(t, bucketPartial{svc: "x", shard: 0, bucket: 1000, sum: 3}, bucketPartial{svc: "y", shard: 0, bucket: 1000, sum: 4}),
					bucketPartialChunk(t, bucketPartial{svc: "x", shard: 0, bucket: 3000, sum: 6}),
				),
				nodeStreamOf("a1", bucketPartialChunk(t, bucketPartial{svc: "x", shard: 1, bucket: 2000, sum: 7})),
			},
			[]*chunkStream{
				nodeStreamOf("b0",
					bucketPartialChunk(t, bucketPartial{svc: "x", shard: 0, bucket: 1000, sum: 30}),
					bucketPartialChunk(t, bucketPartial{svc: "z", shard: 0, bucket: 2000, sum: 8}, bucketPartial{svc: "x", shard: 0, bucket: 3000, sum: 9}),
				),
				nodeStreamOf("b1", bucketPartialChunk(t, bucketPartial{svc: "x", shard: 0, bucket: 1000, sum: 30})),
			},
		)
	}
	streamed, _ := runBucketed(t, twoGroups(t, false), input())
	afterScan, _ := runBucketed(t, twoGroups(t, true), input())
	byBucketAndKey := func(a, b bucketPartial) int {
		if a.bucket != b.bucket {
			return int(a.bucket - b.bucket)
		}
		return strings.Compare(a.svc, b.svc)
	}
	slices.SortFunc(afterScan, byBucketAndKey)
	require.Equal(t, afterScan, streamed)
	require.Equal(t, []bucketPartial{
		{bucket: 1000, svc: "x", sum: 33},
		{bucket: 1000, svc: "y", sum: 4},
		{bucket: 2000, svc: "x", sum: 7},
		{bucket: 2000, svc: "z", sum: 8},
		{bucket: 3000, svc: "x", sum: 15},
	}, streamed)
}

// plannedPartialChunk encodes rows in the partial layout the plan expects from the data nodes of schema's group.
func plannedPartialChunk(t *testing.T, req *measurev1.QueryRequest, schema *databasev1.Measure, rows ...map[string]any) []byte {
	t.Helper()
	nodeReq := proto.Clone(req).(*measurev1.QueryRequest)
	nodeReq.Groups = []string{schema.GetMetadata().GetGroup()}
	nodeReq.TagProjection = intersectTagProjection(nodeReq.GetTagProjection(), schema)
	nodeReq.FieldProjection = intersectFieldProjection(nodeReq.GetFieldProjection(), schema)
	layout, err := planGroupPartialSchema(nodeReq, schema)
	require.NoError(t, err)
	batch := vectorized.NewRecordBatch(layout, len(rows))
	for _, row := range rows {
		for i, def := range layout.Columns {
			var key string
			switch def.Role {
			case vectorized.RoleShardID:
				key = "shard"
			case vectorized.RoleTimestamp:
				key = "bucket"
			default:
				key = def.Name
			}
			value, ok := row[key]
			switch col := batch.Columns[i].(type) {
			case *vectorized.TypedColumn[int64]:
				require.True(t, ok, "row has no %s", key)
				col.Append(value.(int64))
			case *vectorized.TypedColumn[string]:
				require.True(t, ok, "row has no %s", key)
				col.Append(value.(string))
			default:
				t.Fatalf("unexpected partial column %s of type %T", key, col)
			}
		}
		batch.Len++
	}
	body, err := frame.Encode(batch)
	require.NoError(t, err)
	return body
}

func TestMultiGroupBucketsReshapeEachGroupOntoThePlannedLayout(t *testing.T) {
	previous := data.MeasureWireModeRaw()
	data.SetMeasureWireModeRaw(true)
	t.Cleanup(func() { data.SetMeasureWireModeRaw(previous) })
	withRegion := testMeasureSchemaForGroup("groupA")
	// groupB predates the region tag, so its data nodes send partials without it.
	withoutRegion := testMeasureSchemaForGroup("groupB")
	withoutRegion.TagFamilies[0].Tags = withoutRegion.TagFamilies[0].Tags[:1]
	req := multiGroupBucketedRequest([]*databasev1.Measure{withRegion, withoutRegion}, tagSvc, "region")
	cluster := groupedCluster(
		[]*chunkStream{nodeStreamOf("a0",
			plannedPartialChunk(t, req, withRegion, map[string]any{"shard": int64(0), "bucket": int64(1000), tagSvc: "a-svc", "region": "west", fieldValue: int64(2)}),
			plannedPartialChunk(t, req, withRegion, map[string]any{"shard": int64(0), "bucket": int64(2000), tagSvc: "a-svc", "region": "west", fieldValue: int64(3)}),
		)},
		[]*chunkStream{nodeStreamOf("b0",
			plannedPartialChunk(t, req, withoutRegion, map[string]any{"shard": int64(0), "bucket": int64(1000), tagSvc: "b-svc", fieldValue: int64(7)}),
			plannedPartialChunk(t, req, withoutRegion, map[string]any{"shard": int64(0), "bucket": int64(2000), tagSvc: "b-svc", fieldValue: int64(11)}),
		)},
	)
	ctx := executor.WithDistributedExecutionContext(t.Context(), cluster)
	result, err := multiGroupPlan(t, req, withRegion, withoutRegion).ExecuteBatches(ctx)
	require.NoError(t, err)
	var got []string
	for {
		batch, pullErr := result.NextBatch(ctx)
		require.NoError(t, pullErr)
		if batch == nil {
			break
		}
		tsCol := batch.Columns[batch.Schema.TimestampIndex()].(*vectorized.TypedColumn[int64])
		svcIdx, _ := batch.Schema.TagIndex(defaultName, tagSvc)
		regionIdx, ok := batch.Schema.TagIndex(defaultName, "region")
		require.True(t, ok, "the reduced layout keeps the region tag only groupA has")
		valIdx, _ := batch.Schema.FieldIndex(fieldValue)
		for row := range batch.ActiveLen() {
			region := "null"
			if !batch.Columns[regionIdx].IsNull(row) {
				region = batch.Columns[regionIdx].(*vectorized.TypedColumn[string]).Data()[row]
			}
			got = append(got, fmt.Sprintf("%d %s %s %d", tsCol.Data()[row],
				batch.Columns[svcIdx].(*vectorized.TypedColumn[string]).Data()[row], region,
				batch.Columns[valIdx].(*vectorized.TypedColumn[int64]).Data()[row]))
		}
	}
	require.NoError(t, result.Close())
	require.Equal(t, []string{"1000 a-svc west 2", "1000 b-svc null 7", "2000 a-svc west 3", "2000 b-svc null 11"}, got)
}

// reducePeak runs plan to the end, releasing each batch as it arrives, and returns the most memory the query's
// tracker held. A unary response would also keep every output row; that memory is not part of this number.
func reducePeak(t *testing.T, plan *DistributedPlan, cluster *scriptedCluster) int64 {
	t.Helper()
	previous := data.MeasureWireModeRaw()
	data.SetMeasureWireModeRaw(true)
	t.Cleanup(func() { data.SetMeasureWireModeRaw(previous) })
	ctx := vectorized.WithQueryMemoryTracker(executor.WithDistributedExecutionContext(t.Context(), cluster), 256*1024*1024)
	result, err := plan.ExecuteBatches(ctx)
	require.NoError(t, err)
	for {
		batch, pullErr := result.NextBatch(ctx)
		require.NoError(t, pullErr)
		if batch == nil {
			break
		}
		batch.ReleaseOwners()
	}
	require.NoError(t, result.Close())
	return vectorized.QueryMemoryTracker(ctx, 0).Peak()
}

// manyBuckets is one node per group sending one chunk per bucket, each with keys services.
func manyBuckets(t *testing.T, buckets, keys int) *scriptedCluster {
	t.Helper()
	stream := func(name string, shard int64) *chunkStream {
		var chunks [][]byte
		for bucket := range buckets {
			rows := make([]bucketPartial, 0, keys)
			for key := range keys {
				rows = append(rows, bucketPartial{svc: fmt.Sprintf("svc-%03d", key), shard: shard, bucket: int64(bucket+1) * 1000, sum: 1})
			}
			chunks = append(chunks, bucketPartialChunk(t, rows...))
		}
		return nodeStreamOf(name, chunks...)
	}
	return groupedCluster([]*chunkStream{stream("a0", 0)}, []*chunkStream{stream("b0", 0)})
}

func TestMultiGroupBucketReducerMemoryStaysFlatAsBucketsGrow(t *testing.T) {
	const keys = 32
	streamedFew := reducePeak(t, twoGroups(t, false), manyBuckets(t, 50, keys))
	streamedMany := reducePeak(t, twoGroups(t, false), manyBuckets(t, 400, keys))
	afterScanMany := reducePeak(t, twoGroups(t, true), manyBuckets(t, 400, keys))
	t.Logf("reducer peak: streamed 50 buckets %d B, streamed 400 buckets %d B, reduced after the scan 400 buckets %d B",
		streamedFew, streamedMany, afterScanMany)
	require.Less(t, streamedMany, streamedFew*2, "streaming holds only the open buckets, so 8x the buckets must not double the peak")
	require.Less(t, streamedMany*4, afterScanMany, "reducing after the scan holds every bucket at once")
}

func TestMultiGroupBucketsWaitForAnEmptyGroupToEnd(t *testing.T) {
	// groupB has no rows at all; its scan still holds the frontier until it ends, and then adds nothing.
	cluster := groupedCluster(
		[]*chunkStream{nodeStreamOf("a0",
			bucketPartialChunk(t, bucketPartial{svc: "x", shard: 0, bucket: 1000, sum: 1}),
			bucketPartialChunk(t, bucketPartial{svc: "x", shard: 0, bucket: 2000, sum: 2}),
		)},
		[]*chunkStream{nodeStreamOf("b0")},
	)
	rows, _ := runBucketed(t, twoGroups(t, false), cluster)
	require.Equal(t, []bucketPartial{{bucket: 1000, svc: "x", sum: 1}, {bucket: 2000, svc: "x", sum: 2}}, rows)
}

func TestMultiGroupBucketsCanceledMidStreamCloseEveryGroupsScan(t *testing.T) {
	previous := data.MeasureWireModeRaw()
	data.SetMeasureWireModeRaw(true)
	t.Cleanup(func() { data.SetMeasureWireModeRaw(previous) })
	pins := vectorized.OutstandingOwnerPins()
	chunk := func(bucket int64) []byte {
		return bucketPartialChunk(t, bucketPartial{svc: "x", shard: 0, bucket: bucket, sum: 1})
	}
	cluster := groupedCluster(
		[]*chunkStream{nodeStreamOf("a0", chunk(1000), chunk(2000), chunk(3000), chunk(4000))},
		[]*chunkStream{nodeStreamOf("b0", chunk(1000), chunk(2000), chunk(3000), chunk(4000))},
	)
	ctx, cancel := context.WithCancel(executor.WithDistributedExecutionContext(t.Context(), cluster))
	defer cancel()
	result, err := twoGroups(t, false).ExecuteBatches(ctx)
	require.NoError(t, err)
	first, err := result.NextBatch(ctx)
	require.NoError(t, err)
	require.NotNil(t, first, "bucket 1000 is out before the scans end")
	first.ReleaseOwners()
	cancel()
	for {
		batch, pullErr := result.NextBatch(ctx)
		if pullErr != nil {
			require.ErrorIs(t, pullErr, context.Canceled)
			break
		}
		require.NotNil(t, batch, "a canceled query must not end as if it were complete")
		batch.ReleaseOwners()
	}
	require.NoError(t, result.Close())
	for _, stream := range cluster.streams {
		require.True(t, stream.closed, "closing the result must close the scan of %s", stream.node)
	}
	require.Equal(t, pins, vectorized.OutstandingOwnerPins())
}
