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
	"math"
	"math/rand"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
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
		var joinedVersion int64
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
				joined, joinedVersion = data, int64(version)
				model = row
				continue
			}
			if rnd.Intn(2) == 0 {
				joined, err = MergeTopNBinaryValues(joined, data, int32(limit), sort, decoder, joinedVersion, int64(version), fieldType)
			} else {
				joined, err = MergeTopNBinaryValues(data, joined, int32(limit), sort, decoder, int64(version), joinedVersion, fieldType)
			}
			require.NoError(t, err)
			joinedVersion = max(joinedVersion, int64(version))
			model = joinModel(model, row, limit, sort)

			got := &TopNValue[K]{}
			require.NoError(t, got.Unmarshal(joined, decoder))
			require.Equal(t, "value", got.valueName)
			require.Equal(t, []string{"service_id", "entity_id"}, got.entityTagNames)
			versions := topNEntryVersions[K](t, joined, joinedVersion)
			require.Len(t, versions, len(got.values))
			gotEntries := make([]joinTestEntry[K], 0, len(got.values))
			for i := range got.values {
				require.Equal(t, "svc", got.entities[i][0].GetStr().GetValue())
				gotEntries = append(gotEntries, joinTestEntry[K]{
					entity: got.entities[i][1].GetStr().GetValue(), val: got.values[i], version: versions[i],
				})
			}
			byEntity := func(a, b joinTestEntry[K]) int { return cmp.Compare(a.entity, b.entity) }
			slices.SortFunc(gotEntries, byEntity)
			slices.SortFunc(model, byEntity)
			require.Equal(t, model, gotEntries)
		}
	}
}

// topNEntryVersions returns the version of each entry of a stored value of a row.
func topNEntryVersions[K streaming.TopSortKey](t *testing.T, data []byte, rowVersion int64) []int64 {
	value, decoder := &TopNValue[K]{}, GenerateTopNValuesDecoder()
	defer ReleaseTopNValuesDecoder(decoder)
	require.NoError(t, value.unmarshalEncodedEntities(data, decoder))
	versions := make([]int64, 0, len(value.values))
	for _, source := range value.sources {
		versions = append(versions, slices.Repeat([]int64{source.version}, source.entries)...)
	}
	if len(value.sources) == 0 {
		versions = slices.Repeat([]int64{rowVersion}, len(value.values))
	}
	return versions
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
		data, joinErr := MergeTopNBinaryValues(sides[0], sides[1], 10, modelv1.Sort_SORT_DESC, decoder,
			1, 1, databasev1.FieldType_FIELD_TYPE_INT)
		require.NoError(t, joinErr, name)
		require.Equal(t, []int64{1}, topNEntryVersions[int64](t, data, 1), name)
		got := &TopNValue[int64]{}
		require.NoError(t, got.Unmarshal(data, decoder), name)
		require.Equal(t, []int64{7}, got.values, name)
	}
	data, err := MergeTopNBinaryValues(malformed, malformed, 10, modelv1.Sort_SORT_DESC, decoder,
		1, 2, databasev1.FieldType_FIELD_TYPE_INT)
	require.NoError(t, err)
	require.Empty(t, data)
}

// sourceRow is a stored result: the snapshot of a source, or a result without one.
type sourceRow[K streaming.TopSortKey] struct {
	entries map[string]K
	source  topNSource
}

func (r sourceRow[K]) marshal(t *testing.T) []byte {
	value := &TopNValue[K]{}
	value.setMetadata("value", []string{"entity_id"})
	for entity, val := range r.entries {
		value.addValue(val, []*modelv1.TagValue{strTagValue(entity)})
	}
	if r.source.id != 0 {
		value.sources = []topNSource{{id: r.source.id, version: r.source.version, entries: len(r.entries)}}
	}
	data, err := value.marshal(nil)
	require.NoError(t, err)
	return data
}

// joinInRandomOrder joins random pairs until one value is left.
func joinInRandomOrder[K streaming.TopSortKey](t *testing.T, rnd *rand.Rand, rows []sourceRow[K], limit int32, sort modelv1.Sort) []byte {
	type stored struct {
		data    []byte
		version int64
	}
	decoder := GenerateTopNValuesDecoder()
	defer ReleaseTopNValuesDecoder(decoder)
	values := make([]stored, 0, len(rows))
	for _, row := range rows {
		values = append(values, stored{data: row.marshal(t), version: row.source.version})
	}
	for len(values) > 1 {
		rnd.Shuffle(len(values), func(i, j int) { values[i], values[j] = values[j], values[i] })
		a, b := values[0], values[1]
		data, err := MergeTopNBinaryValues(a.data, b.data, limit, sort, decoder, a.version, b.version, topNFieldTypeOf[K]())
		require.NoError(t, err)
		values = append(values[2:], stored{data: data, version: max(a.version, b.version)})
	}
	return values[0].data
}

// TestJoinTopNSources joins random snapshots, which can be partial, repeated or of the same version as the one of another
// source, and results without a source in random orders.
func TestJoinTopNSources(t *testing.T) {
	t.Run("int", testJoinTopNSources[int64])
	t.Run("float", testJoinTopNSources[float64])
}

func testJoinTopNSources[K streaming.TopSortKey](t *testing.T) {
	rnd := rand.New(rand.NewSource(1)) //nolint:gosec // a reproducible test
	for round := range 2000 {
		limit := []int{1, 2, 3, 1000}[rnd.Intn(4)]
		sort := []modelv1.Sort{modelv1.Sort_SORT_DESC, modelv1.Sort_SORT_ASC}[rnd.Intn(2)]
		// Entities can move between the sources in half of the rounds.
		moving := rnd.Intn(2) == 0
		var rows []sourceRow[K]
		newest := make(map[uint64]sourceRow[K])
		for id := range uint64(1 + rnd.Intn(4)) {
			for version := range int64(1 + rnd.Intn(4)) {
				row := sourceRow[K]{source: topNSource{id: id + 1, version: version + 1}, entries: make(map[string]K)}
				for range 1 + rnd.Intn(limit) {
					if len(row.entries) == 6 {
						break
					}
					entity := fmt.Sprintf("e%d", rnd.Intn(8))
					if !moving {
						entity = fmt.Sprintf("s%d-%s", id, entity)
					}
					row.entries[entity] = K(rnd.Intn(5))
				}
				rows = append(rows, row)
				if rnd.Intn(4) == 0 {
					rows = append(rows, row)
				}
				newest[id+1] = row
			}
		}
		// Older versions store their results without a source. Their joined ranking holds the newest value of each entity.
		legacy := make(map[string]K)
		for version := range int64(rnd.Intn(4)) {
			row := sourceRow[K]{source: topNSource{version: version + 1}, entries: make(map[string]K)}
			for e := range limit {
				if e < 4 && rnd.Intn(2) == 0 {
					row.entries[fmt.Sprintf("legacy%d", e)] = K(rnd.Intn(5))
				}
			}
			if len(row.entries) > 0 {
				rows = append(rows, row)
				maps.Copy(legacy, row.entries)
			}
		}

		got := make(map[string]K)
		for _, entry := range decodeRanking[K](t, joinInRandomOrder(t, rnd, rows, int32(limit), sort), sort) {
			got[entry.entity] = entry.value
		}
		if !moving {
			want := legacy
			for _, row := range newest {
				maps.Copy(want, row.entries)
			}
			require.Equal(t, want, got, "round %d", round)
			continue
		}
		for entity, value := range legacy {
			require.Equal(t, value, got[entity], "round %d", round)
			delete(got, entity)
		}
		for entity, value := range got {
			require.True(t, slices.ContainsFunc(slices.Collect(maps.Values(newest)), func(row sourceRow[K]) bool {
				v, ok := row.entries[entity]
				return ok && v == value
			}), "round %d: %s=%v is in no newest snapshot", round, entity, value)
		}
		for id, row := range newest {
			for entity, value := range row.entries {
				if !slices.ContainsFunc(rows, func(other sourceRow[K]) bool {
					_, ok := other.entries[entity]
					return ok && other.source.id != id && other.source.version >= row.source.version
				}) {
					require.Equal(t, value, got[entity], "round %d: the newest value of %s", round, entity)
				}
			}
		}
	}
}

// TestJoinTopNSourcesIsBounded checks that the size depends on the number of sources and not on the number of snapshots.
func TestJoinTopNSourcesIsBounded(t *testing.T) {
	const limit, snapshots = 10, 20
	rnd := rand.New(rand.NewSource(1)) //nolint:gosec // a reproducible test
	for _, sources := range []int{1, 3, maxTopNSources, maxTopNSources + 8} {
		var rows []sourceRow[int64]
		for id := range sources {
			for version := range snapshots {
				row := sourceRow[int64]{source: topNSource{id: uint64(id + 1), version: int64(version*sources + id + 1)}, entries: make(map[string]int64)}
				for e := range limit {
					row.entries[fmt.Sprintf("s%d-v%d-e%d", id, version, e)] = rnd.Int63n(1000)
				}
				rows = append(rows, row)
			}
		}
		value, decoder := &TopNValue[int64]{}, GenerateTopNValuesDecoder()
		require.NoError(t, value.unmarshalEncodedEntities(joinInRandomOrder(t, rnd, rows, limit, modelv1.Sort_SORT_DESC), decoder))
		identified := 0
		for _, source := range value.sources {
			if source.id != 0 {
				identified++
			}
		}
		if sources <= maxTopNSources {
			require.Len(t, value.sources, sources)
			require.Len(t, value.values, sources*limit)
		} else {
			require.Equal(t, maxTopNSources, identified)
			require.LessOrEqual(t, len(value.values), (maxTopNSources+1)*limit)
		}
		ReleaseTopNValuesDecoder(decoder)
	}
}

// TestJoinTopNSourcesKeepsReadableSize joins rankings which have more entries together than a reader accepts.
func TestJoinTopNSourcesKeepsReadableSize(t *testing.T) {
	const limit = 70_000
	rows := []sourceRow[int64]{
		{source: topNSource{id: 1, version: 1}, entries: make(map[string]int64)},
		{source: topNSource{id: 2, version: 2}, entries: make(map[string]int64)},
	}
	for i := range 2 * limit {
		rows[i%2].entries[fmt.Sprintf("e%d", i)] = int64(i)
	}
	rnd := rand.New(rand.NewSource(1)) //nolint:gosec // a reproducible test
	got := decodeRanking[int64](t, joinInRandomOrder(t, rnd, rows, limit, modelv1.Sort_SORT_DESC), modelv1.Sort_SORT_DESC)
	require.Len(t, got, MaxTopNValuesCount)
	require.Equal(t, int64(2*limit-1), got[0].value)
	require.Equal(t, int64(2*limit-MaxTopNValuesCount), got[len(got)-1].value, "the best entries of both rankings remain")
}

// TestTopNSourcesFormat checks that a value without sources is stored as before, and that the sources of a value that
// can't be read are ignored while its entries are kept.
func TestTopNSourcesFormat(t *testing.T) {
	decoder := GenerateTopNValuesDecoder()
	defer ReleaseTopNValuesDecoder(decoder)
	value := &TopNValue[int64]{}
	value.setMetadata("value", []string{"entity_id"})
	value.addValue(7, []*modelv1.TagValue{strTagValue("a")})
	value.addValue(6, []*modelv1.TagValue{strTagValue("b")})
	value.sources = []topNSource{{id: math.MaxUint64, version: math.MaxInt64}, {version: 3, entries: 1}, {id: 5, version: -1, entries: 1}}
	stored := appendSources(nil, value.sources)

	got := &TopNValue[int64]{}
	data, err := value.marshal(nil)
	require.NoError(t, err)
	require.NoError(t, got.unmarshalEncodedEntities(data, decoder))
	require.Equal(t, value.sources, got.sources)
	require.Equal(t, value.values, got.values)

	unreadable := [][]byte{nil, {}, {topNSourcesFormat}, {topNSourcesFormat, 0}, append([]byte{topNSourcesFormat + 1}, stored[1:]...), append(slices.Clone(stored), 0)}
	for i := 1; i < len(stored); i++ {
		unreadable = append(unreadable, stored[:i])
	}
	for _, entries := range []byte{0, 2, 0x80} {
		wrong := slices.Clone(stored)
		wrong[len(wrong)-1] = entries
		unreadable = append(unreadable, wrong)
	}
	for _, surplus := range unreadable {
		require.Empty(t, readSources(nil, surplus, 2), "%v", surplus)
	}
}

// TestJoinTopNConcurrently joins with the pooled scratch in several goroutines.
func TestJoinTopNConcurrently(t *testing.T) {
	a := sourceRow[int64]{source: topNSource{id: 1, version: 1}, entries: map[string]int64{"a": 5, "b": 4}}.marshal(t)
	b := sourceRow[int64]{source: topNSource{id: 2, version: 2}, entries: map[string]int64{"c": 3, "b": 6}}.marshal(t)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			decoder := GenerateTopNValuesDecoder()
			defer ReleaseTopNValuesDecoder(decoder)
			for range 200 {
				data, err := MergeTopNBinaryValues(a, b, 2, modelv1.Sort_SORT_DESC, decoder, 1, 2, databasev1.FieldType_FIELD_TYPE_INT)
				assert.NoError(t, err)
				value := &TopNValue[int64]{}
				assert.NoError(t, value.Unmarshal(data, decoder))
				assert.ElementsMatch(t, []int64{3, 5, 6}, value.values)
			}
		})
	}
	wg.Wait()
}
