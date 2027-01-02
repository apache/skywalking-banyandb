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
	"maps"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/flow/streaming"
)

type joinTestEntry struct {
	entity  string
	ranking string
	value   int
	version int64
}

// TestJoinTopNValues joins random results one after another and compares each outcome to a plain model: only the newest
// result of a ranking counts, then the newest value of each entity, then the best ones.
func TestJoinTopNValues(t *testing.T) {
	for _, sort := range []modelv1.Sort{modelv1.Sort_SORT_DESC, modelv1.Sort_SORT_ASC} {
		t.Run("int "+sort.String(), func(t *testing.T) {
			testJoinTopNValues(t, sort, databasev1.FieldType_FIELD_TYPE_INT, func(v int) int64 { return int64(v) })
		})
		t.Run("float "+sort.String(), func(t *testing.T) {
			testJoinTopNValues(t, sort, databasev1.FieldType_FIELD_TYPE_FLOAT, func(v int) float64 { return float64(v) / 4 })
		})
	}
}

func testJoinTopNValues[K streaming.TopSortKey](t *testing.T, sort modelv1.Sort, fieldType databasev1.FieldType, toValue func(int) K) {
	rnd := rand.New(rand.NewSource(1)) //nolint:gosec // a reproducible test
	decoder := GenerateTopNValuesDecoder()
	defer ReleaseTopNValuesDecoder(decoder)
	for range 500 {
		limit, entities, results := 1+rnd.Intn(30), 1+rnd.Intn(40), 2+rnd.Intn(5)
		var joined topNRow
		var model []joinTestEntry
		newest := make(map[string]int64)
		// The results come in any order of their versions, which are unique.
		for step, v := range rnd.Perm(results) {
			version := int64(v + 1)
			// The ranking of "" is not known.
			ranking := []string{"", "l1", "l2"}[rnd.Intn(3)]
			value := &TopNValue[K]{}
			value.setMetadata("value", []string{"service_id", "entity_id"})
			if ranking != "" && version > newest[ranking] {
				newest[ranking] = version
				model = slices.DeleteFunc(model, func(entry joinTestEntry) bool { return entry.ranking == ranking })
			}
			for _, e := range rnd.Perm(entities)[:1+rnd.Intn(entities)] {
				// Unique values, so that the cut is not ambiguous.
				entry := joinTestEntry{entity: fmt.Sprintf("e%d", e), ranking: ranking, value: rnd.Intn(1000)*1000 + v*100 + e, version: version}
				value.addValue(toValue(entry.value), []*modelv1.TagValue{strTagValue("svc"), strTagValue(entry.entity)})
				if ranking == "" || version == newest[ranking] {
					model = append(model, entry)
				}
			}
			data, err := value.marshal(nil)
			require.NoError(t, err)
			row := topNRow{data: data, version: version, rankings: []TopNRanking{{ID: ranking}}}
			if step == 0 {
				joined = row
				continue
			}
			next := topNRow{version: max(joined.version, version)}
			if rnd.Intn(2) == 0 {
				joined, row = row, joined
			}
			next.data, next.rankings, err = joinTopNValues(joined, row, int32(limit), sort, decoder, fieldType)
			require.NoError(t, err)
			joined = next
			model = joinModel(model, limit, sort)

			got := &TopNValue[K]{}
			require.NoError(t, got.Unmarshal(joined.data, decoder))
			require.Equal(t, "value", got.valueName)
			require.Equal(t, []string{"service_id", "entity_id"}, got.entityTagNames)
			type stored struct {
				value   K
				ranking string
				version int64
			}
			want, gotEntries := make(map[string]stored), make(map[string]stored)
			for _, entry := range model {
				want[entry.entity] = stored{ranking: entry.ranking, value: toValue(entry.value), version: entry.version}
			}
			i := 0
			for _, r := range joined.rankings {
				for range r.Entries {
					gotEntries[got.entities[i][1].GetStr().GetValue()] = stored{ranking: r.ID, value: got.values[i], version: r.Version}
					i++
				}
			}
			require.Len(t, got.values, i)
			require.Len(t, model, i)
			require.Equal(t, want, gotEntries)
			for id, v := range newest {
				require.Contains(t, slices.Collect(func(yield func(TopNRanking) bool) {
					for _, r := range joined.rankings {
						if !yield(TopNRanking{ID: r.ID, Version: r.Version}) {
							return
						}
					}
				}), TopNRanking{ID: id, Version: v}, "a ranking stays without an entry")
			}
		}
	}
}

func joinModel(entries []joinTestEntry, limit int, sort modelv1.Sort) []joinTestEntry {
	newest := make(map[string]joinTestEntry)
	for _, entry := range entries {
		if old, ok := newest[entry.entity]; !ok || entry.version > old.version {
			newest[entry.entity] = entry
		}
	}
	best := slices.SortedFunc(maps.Values(newest), func(x, y joinTestEntry) int {
		if sort == modelv1.Sort_SORT_DESC {
			return cmp.Compare(y.value, x.value)
		}
		return cmp.Compare(x.value, y.value)
	})
	return best[:min(len(best), limit)]
}

func TestJoinTopNValuesLimitsRankings(t *testing.T) {
	decoder := GenerateTopNValuesDecoder()
	defer ReleaseTopNValuesDecoder(decoder)
	var joined topNRow
	for i := range 3 * maxTopNRankings {
		value := &TopNValue[int64]{}
		value.setMetadata("value", []string{"entity_id"})
		value.addValue(int64(i), []*modelv1.TagValue{strTagValue(fmt.Sprintf("e%d", i))})
		data, err := value.marshal(nil)
		require.NoError(t, err)
		row := topNRow{data: data, version: int64(i + 1), rankings: []TopNRanking{{ID: fmt.Sprintf("l%d", i)}}}
		if i == 0 {
			joined = row
			continue
		}
		joined.data, joined.rankings, err = joinTopNValues(joined, row, 1000, modelv1.Sort_SORT_DESC, decoder, databasev1.FieldType_FIELD_TYPE_INT)
		require.NoError(t, err)
		joined.version = row.version
		require.LessOrEqual(t, len(joined.rankings), maxTopNRankings)
		got := &TopNValue[int64]{}
		require.NoError(t, got.Unmarshal(joined.data, decoder))
		require.Len(t, got.values, i+1, "no entry is lost")
	}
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
	join := func(left, right []byte) ([]byte, []TopNRanking) {
		// The number of entries is wrong, so the ranking is not used.
		data, rankings, joinErr := joinTopNValues(topNRow{data: left, version: 1, rankings: []TopNRanking{{ID: "l1", Version: 1, Entries: 5}}},
			topNRow{data: right, version: 1}, 10, modelv1.Sort_SORT_DESC, decoder, databasev1.FieldType_FIELD_TYPE_INT)
		require.NoError(t, joinErr)
		return data, rankings
	}
	for name, sides := range map[string][2][]byte{"left": {malformed, valid}, "right": {valid, malformed}} {
		data, rankings := join(sides[0], sides[1])
		require.Equal(t, []TopNRanking{{Version: 1, Entries: 1}}, rankings, name)
		got := &TopNValue[int64]{}
		require.NoError(t, got.Unmarshal(data, decoder), name)
		require.Equal(t, []int64{7}, got.values, name)
	}
	data, rankings := join(malformed, malformed)
	require.Empty(t, data)
	require.Empty(t, rankings)
}
