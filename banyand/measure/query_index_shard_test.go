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

package measure

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/partition"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

func TestIndexModeQueryShardIDsMatchWriteRouting(t *testing.T) {
	const shardNum = 11
	db := openTestTSDBForRefTest(t, t.TempDir(), shardNum, nil)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	now := time.Now()
	segment, err := db.CreateSegmentIfNotExist(now)
	require.NoError(t, err)
	t.Cleanup(segment.DecRef)

	schema := exportIndexModeMeasure()
	measure := newExportTestMeasure(schema, exportIndexRules()[:2])
	measure.tsdb.Store(db)
	points := []exportIMPoint{
		{
			defaultTags: []*modelv1.TagValue{
				strTagValue("svc-a"), strTagValue("instance-1"), int64TagValue(-12),
				strArrTagValue([]string{"alpha", "", "beta"}), int64ArrTagValue([]int64{3, -1, 3}),
			},
			extraTags: []*modelv1.TagValue{strTagValue("west")},
			timestamp: now.UnixNano(),
		},
		{
			defaultTags: []*modelv1.TagValue{
				strTagValue("svc-b"), strTagValue("instance-2"), pbv1.NullTagValue,
				pbv1.NullTagValue, int64ArrTagValue(nil),
			},
			extraTags: []*modelv1.TagValue{pbv1.NullTagValue},
			timestamp: now.UnixNano(),
		},
	}
	docs := make(index.Documents, 0, len(points))
	for _, point := range points {
		docs = append(docs, indexModeDocFromWrite(t, measure, point))
	}
	require.NoError(t, segment.IndexDB().Update(docs))

	tr := timestamp.NewInclusiveTimeRange(now.Add(-time.Minute), now.Add(time.Minute))
	opts := model.MeasureQueryOptions{
		Name:          schema.GetMetadata().GetName(),
		TimeRange:     &tr,
		TagProjection: []model.TagProjection{{Family: "default", Names: []string{"inst"}}},
	}
	for _, tc := range []struct {
		name string
		tags []string
	}{
		{name: "entity"},
		{name: "entity subset", tags: []string{"svc"}},
		{name: "custom stored tags", tags: []string{"region", "code", "inst", "ids", "labels"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entityRouter := partition.NewEntityLocator(schema.GetTagFamilies(), schema.GetEntity(), 0)
			var shardRouter partition.Router
			if len(tc.tags) > 0 {
				schema.ShardingKey = &databasev1.ShardingKey{TagNames: tc.tags}
				shardRouter = partition.NewShardingKeyLocator(schema.GetTagFamilies(), schema.GetShardingKey())
			}

			want := make(map[common.SeriesID]common.ShardID, len(points))
			for i, point := range points {
				families := []*modelv1.TagFamilyForWrite{{Tags: point.defaultTags}, {Tags: point.extraTags}}
				_, shardID, locateErr := partition.ApplyLocators(opts.Name, families, entityRouter, shardRouter, shardNum)
				require.NoError(t, locateErr)
				want[common.SeriesID(docs[i].DocID)] = shardID
			}

			result, queryErr := measure.Query(t.Context(), opts)
			require.NoError(t, queryErr)
			require.NotNil(t, result)
			defer result.Release()
			rowShards := make(map[common.SeriesID]common.ShardID, len(points))
			for row := result.Pull(); row != nil; row = result.Pull() {
				require.NoError(t, row.Error)
				require.Len(t, row.ShardIDs, 1)
				rowShards[row.SID] = row.ShardIDs[0]
				require.Len(t, row.TagFamilies, 1)
				require.Len(t, row.TagFamilies[0].Tags, 1)
			}
			require.Equal(t, want, rowShards)

			batchResult, queryErr := measure.Query(t.Context(), opts)
			require.NoError(t, queryErr)
			require.NotNil(t, batchResult)
			defer batchResult.Release()
			batch, pullErr := batchResult.(model.MeasureBatchResult).PullBatch(t.Context())
			require.NoError(t, pullErr)
			require.NotNil(t, batch)
			defer batch.Release()
			require.Len(t, batch.Tags, 1)
			batchShards := make(map[common.SeriesID]common.ShardID, len(points))
			for i, seriesID := range batch.SeriesIDs {
				batchShards[seriesID] = batch.ShardIDs[i]
			}
			require.Equal(t, want, batchShards)
		})
	}
}
