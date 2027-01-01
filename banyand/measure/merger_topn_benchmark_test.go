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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/partition"
)

// BenchmarkMergeTopNParts merges two parts whose rows all share their series and timestamps, the worst case.
// "covered" rows have no tags, as the ones of a rule that one liaison ranks. "split" rows have them, and
// the rows of each part come from another liaison.
func BenchmarkMergeTopNParts(b *testing.B) {
	const series, windows = 10, 10
	for _, entries := range []int{100, 1000} {
		for _, mode := range []string{"covered", "split"} {
			b.Run(fmt.Sprintf("%s/entries=%d", mode, entries), func(b *testing.B) {
				fileSystem := fs.NewLocalFileSystem()
				root := b.TempDir()
				parts := []*partWrapper{
					benchTopNPart(b, fileSystem, root, 1, series, windows, entries, mode == "split"),
					benchTopNPart(b, fileSystem, root, 2, series, windows, entries, mode == "split"),
				}
				defer func() {
					for _, p := range parts {
						p.decRef()
					}
				}()
				tst := &tsTable{pm: protector.Nop{}}
				b.ReportAllocs()
				b.ResetTimer()
				var size uint64
				for i := 0; i < b.N; i++ {
					id := uint64(i + 3)
					merged, err := tst.mergeParts(fileSystem, make(chan struct{}), parts, id, root)
					require.NoError(b, err)
					size = merged.p.partMetadata.CompressedSizeBytes
					merged.decRef()
					b.StopTimer()
					fileSystem.MustRMAll(partPath(root, id))
					b.StartTimer()
				}
				b.ReportMetric(float64(parts[0].p.partMetadata.CompressedSizeBytes), "input_bytes")
				b.ReportMetric(float64(size), "merged_bytes")
			})
		}
	}
}

func benchTopNPart(b *testing.B, fileSystem fs.FileSystem, root string, partID uint64, series, windows, entries int, withTags bool) *partWrapper {
	schema := GetTopNSchema(GetTopNSchemaMetadata("g"))
	locator, _ := partition.ParseIndexRuleLocators(schema.GetEntity(), schema.GetTagFamilies(), nil, false)
	params := (&TopNParameters{Limit: 1000, FieldType: databasev1.FieldType_FIELD_TYPE_INT}).String()
	dest := &dataPointsInTable{}
	str := func(s string) *modelv1.TagValue {
		return &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: s}}}
	}
	for s := 1; s <= series; s++ {
		for w := 1; w <= windows; w++ {
			value := &TopNValue[int64]{}
			value.setMetadata("value", []string{"entity_id"})
			for e := 0; e < entries; e++ {
				// Spread the values and names, so that they compress like real ones.
				h := (uint64(e)+1)*11400714819323198485 ^ partID*uint64(w)*2654435761
				value.addValue(int64(h%100000), []*modelv1.TagValue{str(fmt.Sprintf("svc-%d.1_%x", h%50, uint64(e)*6364136223846793005+partID))})
			}
			if withTags {
				value.sources = []topNSource{{id: partID, version: int64(partID), entries: entries}}
			}
			data, err := value.marshal(nil)
			require.NoError(b, err)
			families := []*modelv1.TagFamilyForWrite{{}}
			if withTags {
				families[0].Tags = []*modelv1.TagValue{
					str("endpoint_cpm"),
					{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: int64(modelv1.Sort_SORT_DESC)}}},
					str(fmt.Sprintf("group-%d", s)), str(params),
				}
			}
			appendDataPoints(dest, int64(w)*60_000_000_000, common.SeriesID(s), schema, &measurev1.WriteRequest{
				Metadata: &commonv1.Metadata{Name: TopNSchemaName, Group: "g"},
				DataPoint: &measurev1.DataPointValue{
					TagFamilies: families,
					Fields:      []*modelv1.FieldValue{{Value: &modelv1.FieldValue_BinaryData{BinaryData: data}}},
					Version:     int64(partID),
				},
			}, locator, nil)
		}
	}
	mp := generateMemPart()
	defer releaseMemPart(mp)
	mp.mustInitFromDataPoints(dest.dataPoints)
	mp.mustFlush(fileSystem, partPath(root, partID))
	pw := newPartWrapper(nil, mustOpenFilePart(partID, root, fileSystem))
	pw.p.partMetadata.ID = partID
	return pw
}
