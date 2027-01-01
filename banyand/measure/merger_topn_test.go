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
	"math"
	"math/rand"
	"reflect"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/partition"
	"github.com/apache/skywalking-banyandb/pkg/schema/topnschema"
	"github.com/apache/skywalking-banyandb/pkg/test"
)

// topNRow is the TopN result one liaison writes for a window.
type topNRow struct {
	entities  map[string]int64
	timestamp int64
	version   int64
}

// writeTopNPart writes the rows of one TopN series as a liaison does. Without tags, it is a part of a version that did
// not store them.
func writeTopNPart(t *testing.T, fileSystem fs.FileSystem, root string, partID uint64, limit int64, withTags bool, rows []topNRow) *partWrapper {
	schema := topnschema.Measure(topnschema.Metadata("g"))
	locator, _ := partition.ParseIndexRuleLocators(schema.GetEntity(), schema.GetTagFamilies(), nil, false)
	params := (&TopNParameters{Limit: limit, FieldType: databasev1.FieldType_FIELD_TYPE_INT}).String()
	dest := &dataPointsInTable{}
	for _, row := range rows {
		value := &TopNValue[int64]{}
		value.setMetadata("value", []string{"entity_id"})
		for entity, v := range row.entities {
			value.addValue(v, []*modelv1.TagValue{strTagValue(entity)})
		}
		data, err := value.marshal(nil)
		require.NoError(t, err)
		appendDataPoints(dest, row.timestamp, common.SeriesID(1), schema, &measurev1.WriteRequest{
			Metadata: &commonv1.Metadata{Name: TopNSchemaName, Group: "g"},
			DataPoint: &measurev1.DataPointValue{
				TagFamilies: []*modelv1.TagFamilyForWrite{{Tags: []*modelv1.TagValue{
					strTagValue("endpoint_cpm"), int64TagValue(int64(modelv1.Sort_SORT_DESC)), strTagValue("svc"), strTagValue(params),
				}}},
				Fields:  []*modelv1.FieldValue{binaryDataFieldValue(data)},
				Version: row.version,
			},
		}, locator, nil)
	}
	if !withTags {
		for i := range dest.dataPoints.tagFamilies {
			dest.dataPoints.tagFamilies[i] = nil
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

// readTopNPart returns the entities of each window.
func readTopNPart(t *testing.T, pw *partWrapper) map[int64]map[string]int64 {
	pmi := generatePartMergeIter()
	defer releasePartMergeIter(pmi)
	pmi.mustInitFromPart(pw.p)
	reader := &blockReader{}
	reader.init([]*partMergeIter{pmi})
	decoder := generateColumnValuesDecoder()
	defer releaseColumnValuesDecoder(decoder)
	valuesDecoder := GenerateTopNValuesDecoder()
	defer ReleaseTopNValuesDecoder(valuesDecoder)
	got := make(map[int64]map[string]int64)
	for reader.nextBlockMetadata() {
		reader.loadBlockData(decoder)
		for i, ts := range reader.block.timestamps {
			require.NotContains(t, got, ts, "a window must have one row")
			value := &TopNValue[int64]{}
			require.NoError(t, value.Unmarshal(reader.block.field.columns[0].values[i], valuesDecoder))
			got[ts] = make(map[string]int64)
			for j, entity := range value.entities {
				name := entity[0].GetStr().GetValue()
				require.NotContains(t, got[ts], name, "duplicate entity at timestamp %d", ts)
				got[ts][name] = value.values[j]
			}
		}
	}
	require.NoError(t, reader.error())
	return got
}

func Test_mergeParts_topN(t *testing.T) {
	// Two liaisons rank half of the endpoints each. The one with the higher version alternates between the windows.
	first := []topNRow{
		{timestamp: 1, version: 10, entities: map[string]int64{"a": 40, "b": 30}},
		{timestamp: 2, version: 21, entities: map[string]int64{"a": 41, "b": 31}},
		{timestamp: 3, version: 31, entities: map[string]int64{"a": 42, "b": 32}},
		{timestamp: 5, version: 50, entities: map[string]int64{"a": 44, "b": 34}},
	}
	second := []topNRow{
		{timestamp: 2, version: 20, entities: map[string]int64{"c": 21, "d": 11}},
		{timestamp: 3, version: 30, entities: map[string]int64{"c": 22, "d": 12}},
		{timestamp: 4, version: 40, entities: map[string]int64{"c": 23, "d": 13}},
		{timestamp: 5, version: 51, entities: map[string]int64{"c": 24, "d": 14}},
	}
	complete := map[int64]map[string]int64{
		1: {"a": 40, "b": 30},
		2: {"a": 41, "b": 31, "c": 21, "d": 11},
		3: {"a": 42, "b": 32, "c": 22, "d": 12},
		4: {"c": 23, "d": 13},
		5: {"a": 44, "b": 34, "c": 24, "d": 14},
	}
	tests := []struct {
		want       map[int64]map[string]int64
		name       string
		limit      int64
		firstTags  bool
		secondTags bool
	}{
		{name: "both parts have the tags", limit: 1000, firstTags: true, secondTags: true, want: complete},
		{name: "the first part is from an older version", limit: 1000, secondTags: true, want: complete},
		{name: "the second part is from an older version", limit: 1000, firstTags: true, want: complete},
		{
			name: "the counters limit still applies", limit: 3, firstTags: true, secondTags: true,
			want: map[int64]map[string]int64{
				1: {"a": 40, "b": 30},
				2: {"a": 41, "b": 31, "c": 21},
				3: {"a": 42, "b": 32, "c": 22},
				4: {"c": 23, "d": 13},
				5: {"a": 44, "b": 34, "c": 24},
			},
		},
		{
			// Nothing tells these rows from those of another measure, so the higher version still wins.
			name: "both parts are from an older version", limit: 1000,
			want: map[int64]map[string]int64{
				1: {"a": 40, "b": 30},
				2: {"a": 41, "b": 31},
				3: {"a": 42, "b": 32},
				4: {"c": 23, "d": 13},
				5: {"c": 24, "d": 14},
			},
		},
	}
	for _, tt := range tests {
		for _, swapped := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, swapped=%v", tt.name, swapped), func(t *testing.T) {
				root, cleanUp := test.Space(require.New(t))
				defer cleanUp()
				fileSystem := fs.NewLocalFileSystem()
				parts := []*partWrapper{
					writeTopNPart(t, fileSystem, root, 1, tt.limit, tt.firstTags, first),
					writeTopNPart(t, fileSystem, root, 2, tt.limit, tt.secondTags, second),
				}
				defer parts[0].decRef()
				defer parts[1].decRef()
				if swapped {
					parts[0], parts[1] = parts[1], parts[0]
				}
				tst := &tsTable{pm: protector.Nop{}}
				merged, err := tst.mergeParts(fileSystem, make(chan struct{}), parts, 3, root)
				require.NoError(t, err)
				defer merged.decRef()
				require.Equal(t, tt.want, readTopNPart(t, merged))
			})
		}
	}
}

// Test_mergeParts_topN_again merges the merged part with the results of a third liaison.
func Test_mergeParts_topN_again(t *testing.T) {
	root, cleanUp := test.Space(require.New(t))
	defer cleanUp()
	fileSystem := fs.NewLocalFileSystem()
	tst := &tsTable{pm: protector.Nop{}}
	want := make(map[int64]map[string]int64)
	var merged *partWrapper
	for liaison := range 3 {
		var rows []topNRow
		for ts := int64(1); ts <= 20; ts++ {
			entities := make(map[string]int64)
			if want[ts] == nil {
				want[ts] = make(map[string]int64)
			}
			for i := range 20 {
				entity, v := fmt.Sprintf("liaison-%d-endpoint-%d", liaison, i), int64(1000*liaison+i)*ts
				entities[entity], want[ts][entity] = v, v
			}
			// The newest row of a window comes from another liaison each time.
			rows = append(rows, topNRow{timestamp: ts, version: 100*ts + (int64(liaison)+ts)%3, entities: entities})
		}
		// The first part is from a version that did not store the tags.
		next := writeTopNPart(t, fileSystem, root, uint64(2*liaison+1), 1000, liaison > 0, rows)
		if merged == nil {
			merged = next
			continue
		}
		result, err := tst.mergeParts(fileSystem, make(chan struct{}), []*partWrapper{merged, next}, uint64(2*liaison+2), root)
		require.NoError(t, err)
		merged.decRef()
		next.decRef()
		merged = result
	}
	defer merged.decRef()
	require.Equal(t, want, readTopNPart(t, merged))
}

func Test_mergeParts_topN_keepTagsFromOlderRow(t *testing.T) {
	root, cleanUp := test.Space(require.New(t))
	defer cleanUp()
	fileSystem := fs.NewLocalFileSystem()
	tst := &tsTable{pm: protector.Nop{}}
	// Only the oldest row carries the parameters needed to recognize the next merge as TopN.
	first := writeTopNPart(t, fileSystem, root, 1, 3, true, []topNRow{{timestamp: 1, version: 10, entities: map[string]int64{"a": 1}}})
	defer first.decRef()
	second := writeTopNPart(t, fileSystem, root, 2, 3, false, []topNRow{{timestamp: 1, version: 20, entities: map[string]int64{"b": 2}}})
	defer second.decRef()
	third := writeTopNPart(t, fileSystem, root, 3, 3, false, []topNRow{{timestamp: 1, version: 30, entities: map[string]int64{"c": 3}}})
	defer third.decRef()
	merged, err := tst.mergeParts(fileSystem, make(chan struct{}), []*partWrapper{first, second}, 4, root)
	require.NoError(t, err)
	defer merged.decRef()
	result, err := tst.mergeParts(fileSystem, make(chan struct{}), []*partWrapper{merged, third}, 5, root)
	require.NoError(t, err)
	defer result.decRef()
	require.Equal(t, map[int64]map[string]int64{1: {"a": 1, "b": 2, "c": 3}}, readTopNPart(t, result))
}

func TestMergeTopNVersionsBeforeTrimming(t *testing.T) {
	for _, sort := range []modelv1.Sort{modelv1.Sort_SORT_DESC, modelv1.Sort_SORT_ASC} {
		t.Run(sort.String(), func(t *testing.T) {
			decoder := GenerateTopNValuesDecoder()
			defer ReleaseTopNValuesDecoder(decoder)
			sign := 1.0
			if sort == modelv1.Sort_SORT_ASC {
				sign = -1
			}
			ranking := func(names string, values ...float64) []byte {
				value := &TopNValue[float64]{}
				value.setMetadata("value", []string{"entity_id"})
				for i, v := range values {
					value.addValue(sign*v, []*modelv1.TagValue{strTagValue(names[i : i+1])})
				}
				data, err := value.marshal(nil)
				require.NoError(t, err)
				return data
			}
			const fieldType = databasev1.FieldType_FIELD_TYPE_FLOAT
			// A's correction at version 20 must still apply if C pushes it out of the heap.
			first, versions, err := joinTopNValues(ranking("a", 100.5), ranking("c", 110.5), 2, sort, decoder,
				topNVersions{row: 10}, topNVersions{row: 30}, fieldType)
			require.NoError(t, err)
			merged, versions, err := joinTopNValues(first, ranking("ba", 50.5, 10.5), 2, sort, decoder,
				topNVersions{row: 30, entries: versions}, topNVersions{row: 20}, fieldType)
			require.NoError(t, err)
			got := &TopNValue[float64]{}
			require.NoError(t, got.Unmarshal(merged, decoder))
			require.Equal(t, []float64{sign * 50.5, sign * 110.5}, got.values)
			require.Equal(t, []int64{20, 30}, versions)
			require.Equal(t, "b", got.entities[0][0].GetStr().GetValue())
			require.Equal(t, "c", got.entities[1][0].GetStr().GetValue())
		})
	}
}

// Test_mergeParts_topN_newestValueWins merges two results of each of two liaisons, in every order. The newer result of
// the first liaison has a lower version than the one of the second, but its values are still the newest for its entities.
func Test_mergeParts_topN_newestValueWins(t *testing.T) {
	results := []topNRow{
		{timestamp: 1, version: 10, entities: map[string]int64{"a": 1, "b": 2}},
		{timestamp: 1, version: 11, entities: map[string]int64{"c": 3, "d": 4}},
		{timestamp: 1, version: 20, entities: map[string]int64{"a": 10, "b": 20}},
		{timestamp: 1, version: 21, entities: map[string]int64{"c": 30, "d": 40}},
	}
	want := map[int64]map[string]int64{1: {"a": 10, "b": 20, "c": 30, "d": 40}}
	root, cleanUp := test.Space(require.New(t))
	defer cleanUp()
	fileSystem := fs.NewLocalFileSystem()
	parts := make([]*partWrapper, 0, len(results))
	for i, row := range results {
		pw := writeTopNPart(t, fileSystem, root, uint64(i+1), 1000, true, []topNRow{row})
		defer pw.decRef()
		parts = append(parts, pw)
	}
	tst := &tsTable{pm: protector.Nop{}}
	partID := uint64(len(parts))
	var mergeInEveryOrder func(order, rest []*partWrapper)
	mergeInEveryOrder = func(order, rest []*partWrapper) {
		if len(rest) == 0 {
			partID++
			merged, err := tst.mergeParts(fileSystem, make(chan struct{}), order, partID, root)
			require.NoError(t, err)
			defer merged.decRef()
			var ids []uint64
			for _, pw := range order {
				ids = append(ids, pw.ID())
			}
			assert.Equal(t, want, readTopNPart(t, merged), "order %v", ids)
			return
		}
		for i := range rest {
			others := append(slices.Clone(rest[:i]), rest[i+1:]...)
			mergeInEveryOrder(append(slices.Clone(order), rest[i]), others)
		}
	}
	mergeInEveryOrder(nil, parts)
}

// topNBlocks returns the size of each block of a part, and checks that the windows of the blocks don't overlap.
func topNBlocks(t *testing.T, pw *partWrapper) (rows, sizes []uint64) {
	pmi := generatePartMergeIter()
	defer releasePartMergeIter(pmi)
	pmi.mustInitFromPart(pw.p)
	last := int64(math.MinInt64)
	for pmi.nextBlockMetadata() {
		bm := &pmi.block.bm
		require.Greater(t, bm.timestamps.min, last, "the blocks must not overlap")
		last = bm.timestamps.max
		rows = append(rows, bm.count)
		sizes = append(sizes, bm.uncompressedSizeBytes)
	}
	require.NoError(t, pmi.error())
	return rows, sizes
}

// Test_mergeParts_topN_fullBlock merges results of more windows or bytes than a block takes. The results of a window must
// be joined even if the merge has a full block before it reads all of them.
func Test_mergeParts_topN_fullBlock(t *testing.T) {
	windows := func(from, to, version int64, entities map[string]int64) []topNRow {
		rows := make([]topNRow, 0, to-from+1)
		for ts := from; ts <= to; ts++ {
			rows = append(rows, topNRow{timestamp: ts, version: version, entities: entities})
		}
		return rows
	}
	// 400 entities of 4 KB which can't be compressed, so that the results of two liaisons don't fit into a block.
	large := func(prefix string, value int64) map[string]int64 {
		entities := make(map[string]int64, 400)
		rnd := rand.New(rand.NewSource(int64(prefix[0]))) //nolint:gosec // test data
		for i := range 400 {
			name := make([]byte, 4000)
			rnd.Read(name)
			entities[fmt.Sprintf("%s-%03d-%s", prefix, i, name)] = value + int64(i)
		}
		return entities
	}
	tests := []struct {
		name  string
		parts [][]topNRow
	}{
		{name: "bytes, one window", parts: [][]topNRow{
			windows(1, 1, 10, large("a", 1000)), windows(1, 1, 20, large("a", 5000)), windows(1, 1, 30, large("b", 2000)),
		}},
		{name: "bytes, several windows", parts: [][]topNRow{
			windows(1, 3, 10, large("a", 1000)), windows(1, 4, 30, large("b", 2000)), windows(2, 5, 20, large("a", 5000)),
		}},
		{name: "rows", parts: [][]topNRow{
			windows(1, 6000, 10, map[string]int64{"a": 1, "b": 2}), windows(6000, 12000, 30, map[string]int64{"c": 3}),
			windows(6000, 12000, 20, map[string]int64{"a": 10, "d": 40}),
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root, cleanUp := test.Space(require.New(t))
			defer cleanUp()
			fileSystem := fs.NewLocalFileSystem()
			want, versions := make(map[int64]map[string]int64), make(map[int64]map[string]int64)
			var parts []*partWrapper
			for i, rows := range tt.parts {
				pw := writeTopNPart(t, fileSystem, root, uint64(i+1), 1000, true, rows)
				defer pw.decRef()
				parts = append(parts, pw)
				for _, row := range rows {
					if want[row.timestamp] == nil {
						want[row.timestamp], versions[row.timestamp] = make(map[string]int64), make(map[string]int64)
					}
					for entity, value := range row.entities {
						if row.version > versions[row.timestamp][entity] {
							want[row.timestamp][entity], versions[row.timestamp][entity] = value, row.version
						}
					}
				}
			}
			merged, err := (&tsTable{pm: protector.Nop{}}).mergeParts(fileSystem, make(chan struct{}), parts, uint64(len(parts)+1), root)
			require.NoError(t, err)
			defer merged.decRef()
			rows, sizes := topNBlocks(t, merged)
			for i := range rows {
				require.LessOrEqual(t, rows[i], uint64(maxBlockLength))
				if rows[i] > 1 {
					require.LessOrEqual(t, sizes[i], uint64(maxUncompressedBlockSize))
				}
			}
			// Compare without printing the large names.
			require.True(t, reflect.DeepEqual(want, readTopNPart(t, merged)), "an entity is missing or outdated")
		})
	}
}
