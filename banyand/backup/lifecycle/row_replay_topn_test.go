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

package lifecycle

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/dump"
	dumpmeasure "github.com/apache/skywalking-banyandb/banyand/internal/dump/measure"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/node"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/schema/topnschema"
)

// TestReplayTopNKeepsSeries replays TopN results whose blocks have the rankings of each row. All of them must stay in the
// series of the group, whether the series index knows it or not, and keep their rankings for the next merge.
func TestReplayTopNKeepsSeries(t *testing.T) {
	const params = `{"limit":1000,"field_type":2}`
	entity := pbv1.EntityValues{stringTagValue("topn"), intTagValue(1), stringTagValue("group"), stringTagValue(params)}
	series := pbv1.Series{Subject: topnschema.Name, EntityValues: entity}
	require.NoError(t, series.Marshal())
	selector, err := node.NewPickFirstSelector()
	require.NoError(t, err)
	selector.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "data-0"}})
	schemas := map[string]*databasev1.Measure{topnschema.Name: topnschema.Measure(topnschema.Metadata("g"))}
	r := &measureRowReplayer{
		ctx: context.Background(), selector: selector, logger: logger.GetLogger("test-replay-topn"), group: "g", targetShardNum: 8,
		measureSchemas: schemas, schemaCache: make(map[string]*cachedMeasureSchema), rebuildIdx: buildEntityRebuildIndex(schemas),
	}
	wantShard := -1
	for _, rankings := range []string{"", `"rankings":[{"id":"liaison-0@1"}],`, `"rankings":[{"id":"liaison-1@2","version":3,"entries":4}],`} {
		stored := "{" + rankings + params[1:]
		for name, entityValues := range map[string][]byte{"indexed": series.Buffer, "index gap": nil} {
			t.Run(name+"/"+rankings, func(t *testing.T) {
				row := dumpmeasure.Row{
					SeriesID: series.ID, EntityValues: entityValues,
					Tags: map[string][]byte{
						"_topN.name": []byte("topn"), "_topN.direction": convert.Int64ToBytes(1),
						"_topN.group": []byte("group"), "_topN.parameters": []byte(stored),
					},
				}
				wr, iwr, buildErr := r.buildWriteRequest(&dump.IndexResolver{}, row)
				require.NoError(t, buildErr)
				require.Equal(t, entity.Encode(), iwr.EntityValues)
				families := wr.DataPoint.TagFamilies
				require.Equal(t, stored, families[0].Tags[3].GetStr().GetValue(), "the block keeps its rankings")
				if wantShard < 0 {
					wantShard = int(iwr.ShardId)
				}
				require.Equal(t, wantShard, int(iwr.ShardId))

				cached, schemaErr := r.loadSchema(topnschema.Name)
				require.NoError(t, schemaErr)
				shard, encoded, _, routeErr := r.routeColumnar(&measureBlockCtx{cached: cached, subject: topnschema.Name}, families)
				require.NoError(t, routeErr)
				require.Equal(t, iwr.EntityValues, encoded)
				require.Equal(t, iwr.ShardId, shard)
				require.Equal(t, stored, families[0].Tags[3].GetStr().GetValue())
			})
		}
	}
	// Other measures are not changed.
	other := []*modelv1.TagFamilyForWrite{{Tags: []*modelv1.TagValue{entity[0], entity[1], entity[2], stringTagValue(`{"rankings":[]}`)}}}
	require.Equal(t, other, entityTagFamilies("other", other))
}
