// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// A query reads the blocks of several series of one part. A block without a tag
// family, such as a TopN result of a group that one liaison ranks, must not get
// the family of the block read before it.
func TestPartIterDoesNotLeakTagFamiliesBetweenBlocks(t *testing.T) {
	tagged := func(value string) []nameValues {
		return []nameValues{{name: TopNTagFamily, values: []*nameValue{
			{name: topNParametersTag, valueType: pbv1.ValueTypeStr, value: []byte(value)},
		}}}
	}
	for _, tt := range []struct {
		name       string
		taggedRows int
	}{
		{name: "same row count returns the other series' values", taggedRows: 1},
		{name: "different row count panics while decoding", taggedRows: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			points := &dataPoints{}
			for i := 0; i < tt.taggedRows; i++ {
				points.seriesIDs = append(points.seriesIDs, 1)
				points.timestamps = append(points.timestamps, int64(i+1))
				points.versions = append(points.versions, 1)
				points.tagFamilies = append(points.tagFamilies, tagged("rankings of series 1"))
				points.fields = append(points.fields, nameValues{})
			}
			points.seriesIDs = append(points.seriesIDs, 2)
			points.timestamps = append(points.timestamps, 1)
			points.versions = append(points.versions, 1)
			points.tagFamilies = append(points.tagFamilies, nil)
			points.fields = append(points.fields, nameValues{})

			mp := &memPart{}
			mp.mustInitFromDataPoints(points)
			p := openMemPart(mp)

			pi := &partIter{}
			pi.init(partRef{p: p, cache: storage.NewShardCache("g", 0, 0)}, []common.SeriesID{1, 2}, 0, 10)
			opts := queryOptions{minTimestamp: 0, maxTimestamp: 10}
			opts.TagProjection = []model.TagProjection{{Family: TopNTagFamily, Names: []string{topNParametersTag}}}

			got := map[common.SeriesID][]string{}
			for pi.nextBlock() {
				bc := generateBlockCursor()
				bc.init(p, pi.curBlock, opts)
				tmp := generateBlock()
				require.True(t, bc.loadData(tmp, false))
				for _, v := range bc.tagFamilies[0].columns[0].values {
					got[bc.bm.seriesID] = append(got[bc.bm.seriesID], string(v))
				}
				bc.releaseLoadBlock(tmp)
				releaseBlockCursor(bc)
			}
			require.NoError(t, pi.error())
			want := make([]string, tt.taggedRows)
			for i := range want {
				want[i] = "rankings of series 1"
			}
			assert.Equal(t, want, got[common.SeriesID(1)], "series 1 keeps its tags")
			assert.Equal(t, []string{""}, got[common.SeriesID(2)], "series 2 has no tags")
		})
	}
}
