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
	"cmp"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/flow/streaming"
)

type joinTestEntry[K streaming.TopSortKey] struct {
	val     K
	entity  string
	version int64
}

// TestJoinTopNValues joins random rankings one after another and compares each result to a plain model: the newest value
// of each entity, then the best ones.
func TestJoinTopNValues(t *testing.T) {
	for _, sort := range []modelv1.Sort{modelv1.Sort_SORT_DESC, modelv1.Sort_SORT_ASC} {
		t.Run("int "+sort.String(), func(t *testing.T) {
			testJoinTopNValues(t, sort, databasev1.FieldType_FIELD_TYPE_INT, func(v int) int64 { return int64(v) })
		})
		t.Run("float "+sort.String(), func(t *testing.T) {
			testJoinTopNValues(t, sort, databasev1.FieldType_FIELD_TYPE_FLOAT, func(v int) float64 { return float64(v) / 3 })
		})
	}
}

func testJoinTopNValues[K streaming.TopSortKey](t *testing.T, sort modelv1.Sort, fieldType databasev1.FieldType, toValue func(int) K) {
	rnd := rand.New(rand.NewSource(1)) //nolint:gosec // a reproducible test
	decoder := GenerateTopNValuesDecoder()
	defer ReleaseTopNValuesDecoder(decoder)
	for range 300 {
		limit, entities := 1+rnd.Intn(30), 1+rnd.Intn(40)
		var joined []byte
		var joinedVersions topNVersions
		var model []joinTestEntry[K]
		// The rows come in any order of their versions, which are unique.
		for step, version := range rnd.Perm(4) {
			row := make([]joinTestEntry[K], 0, entities)
			for _, e := range rnd.Perm(entities)[:1+rnd.Intn(entities)] {
				// Unique values, so that the cut is not ambiguous.
				row = append(row, joinTestEntry[K]{entity: fmt.Sprintf("e%d", e), val: toValue(rnd.Intn(1000)*1000 + version*100 + e), version: int64(version)})
			}
			value := &TopNValue[K]{}
			value.setMetadata("value", []string{"service_id", "entity_id"})
			for _, entry := range row {
				value.addValue(entry.val, []*modelv1.TagValue{strTagValue("svc"), strTagValue(entry.entity)})
			}
			data, err := value.marshal(nil)
			require.NoError(t, err)
			if step == 0 {
				joined, joinedVersions = data, topNVersions{row: int64(version)}
				model = row
				continue
			}
			rowVersions := topNVersions{row: int64(version)}
			if rnd.Intn(2) == 0 {
				joined, joinedVersions.entries, err = joinTopNValues(joined, data, int32(limit), sort, decoder, joinedVersions, rowVersions, fieldType)
			} else {
				joined, joinedVersions.entries, err = joinTopNValues(data, joined, int32(limit), sort, decoder, rowVersions, joinedVersions, fieldType)
			}
			require.NoError(t, err)
			joinedVersions.row = max(joinedVersions.row, int64(version))
			model = joinModel(model, row, limit, sort)

			got := &TopNValue[K]{}
			require.NoError(t, got.Unmarshal(joined, decoder))
			require.Equal(t, "value", got.valueName)
			require.Equal(t, []string{"service_id", "entity_id"}, got.entityTagNames)
			require.Len(t, joinedVersions.entries, len(got.values))
			gotEntries := make([]joinTestEntry[K], 0, len(got.values))
			for i := range got.values {
				require.Equal(t, "svc", got.entities[i][0].GetStr().GetValue())
				gotEntries = append(gotEntries, joinTestEntry[K]{
					entity: got.entities[i][1].GetStr().GetValue(), val: got.values[i], version: joinedVersions.entries[i],
				})
			}
			require.Equal(t, model, gotEntries)
		}
	}
}

func joinModel[K streaming.TopSortKey](a, b []joinTestEntry[K], limit int, sort modelv1.Sort) []joinTestEntry[K] {
	newest := make(map[string]joinTestEntry[K])
	for _, entry := range slices.Concat(a, b) {
		if old, ok := newest[entry.entity]; !ok || entry.version > old.version {
			newest[entry.entity] = entry
		}
	}
	entries := make([]joinTestEntry[K], 0, len(newest))
	for _, entry := range newest {
		entries = append(entries, entry)
	}
	slices.SortFunc(entries, func(x, y joinTestEntry[K]) int {
		if sort == modelv1.Sort_SORT_DESC {
			return cmp.Compare(x.val, y.val)
		}
		return cmp.Compare(y.val, x.val)
	})
	return entries[len(entries)-min(len(entries), limit):]
}

func TestJoinTopNValuesMalformed(t *testing.T) {
	decoder := GenerateTopNValuesDecoder()
	defer ReleaseTopNValuesDecoder(decoder)
	value := &TopNValue[int64]{}
	value.setMetadata("value", []string{"entity_id"})
	value.addValue(7, []*modelv1.TagValue{strTagValue("a")})
	valid, err := value.marshal(nil)
	require.NoError(t, err)
	malformed := valid[:len(valid)-3]
	for name, sides := range map[string][2][]byte{"left": {malformed, valid}, "right": {valid, malformed}} {
		data, versions, joinErr := joinTopNValues(sides[0], sides[1], 10, modelv1.Sort_SORT_DESC, decoder,
			topNVersions{row: 1}, topNVersions{row: 1}, databasev1.FieldType_FIELD_TYPE_INT)
		require.NoError(t, joinErr, name)
		require.Equal(t, []int64{1}, versions, name)
		got := &TopNValue[int64]{}
		require.NoError(t, got.Unmarshal(data, decoder), name)
		require.Equal(t, []int64{7}, got.values, name)
	}
	data, versions, err := joinTopNValues(malformed, malformed, 10, modelv1.Sort_SORT_DESC, decoder,
		topNVersions{row: 1}, topNVersions{row: 2}, databasev1.FieldType_FIELD_TYPE_INT)
	require.NoError(t, err)
	require.Empty(t, data)
	require.Empty(t, versions)
}
