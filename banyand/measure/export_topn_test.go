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
	"bytes"
	"encoding/json"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/schema/topnschema"
)

func topNBinary(t *testing.T, values map[string]int64) []byte {
	v := &TopNValue[int64]{}
	v.setMetadata("value", []string{"service_id"})
	for svc, n := range values {
		v.addValue(n, []*modelv1.TagValue{{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: svc}}}})
	}
	out, err := v.marshal(nil)
	require.NoError(t, err)
	return out
}

func TestMergeTopNResults(t *testing.T) {
	params, err := json.Marshal(TopNParameters{Limit: 2, FieldType: databasev1.FieldType_FIELD_TYPE_INT})
	require.NoError(t, err)
	entity := []*modelv1.TagValue{
		{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "cpm_top"}}},
		{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: int64(modelv1.Sort_SORT_DESC)}}},
		{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "sw_metric"}}},
		{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: string(params)}}},
	}
	left := topNBinary(t, map[string]int64{"svc1": 100, "svc2": 50})
	right := topNBinary(t, map[string]int64{"svc3": 80})
	merged, _, err := MergeTopNResults(entity, 1000, 2, 1, left, right, nil, nil)
	require.NoError(t, err)

	got := &TopNValue[int64]{}
	decoder := GenerateTopNValuesDecoder()
	defer ReleaseTopNValuesDecoder(decoder)
	require.NoError(t, got.Unmarshal(merged, decoder))
	ranks := map[string]int64{}
	for i, e := range got.entities {
		ranks[e[0].GetStr().GetValue()] = got.values[i]
	}
	require.Equal(t, map[string]int64{"svc1": 100, "svc3": 80}, ranks, "the merge keeps the top two of both versions")

	_, _, err = MergeTopNResults(entity[:3], 1000, 2, 1, left, right, nil, nil)
	require.Error(t, err)

	same, _, err := MergeTopNResults(entity, 1000, 1, 1, left, append([]byte(nil), left...), nil, nil)
	require.NoError(t, err)
	require.Equal(t, left, same, "merging a value with an identical copy keeps its bytes")
}

// TestMergeTopNResultsKeepsRankings merges the results of one window as the exporter does: each merge goes on with the value
// and the parameters of the last one.
func TestMergeTopNResultsKeepsRankings(t *testing.T) {
	params := TopNParameters{Limit: 1000, FieldType: databasev1.FieldType_FIELD_TYPE_INT}
	entity := []*modelv1.TagValue{strTagValue("cpm_top"), int64TagValue(int64(modelv1.Sort_SORT_DESC)), strTagValue("svc"), strTagValue(params.String())}
	stored := func(id string) []byte {
		withRanking := params
		withRanking.Rankings = []TopNRanking{{ID: id}}
		return []byte(withRanking.String())
	}
	type result struct {
		value, parameters []byte
		version           int64
	}
	merge := func(t *testing.T, left, right result) result {
		inputs := [][]byte{left.value, right.value, left.parameters, right.parameters}
		before := make([][]byte, len(inputs))
		for i, input := range inputs {
			before[i] = bytes.Clone(input)
		}
		value, parameters, err := MergeTopNResults(entity, 1000, left.version, right.version, left.value, right.value, left.parameters, right.parameters)
		require.NoError(t, err)
		require.Equal(t, before, inputs, "a merge must not change its inputs")
		return result{value: value, parameters: parameters, version: max(left.version, right.version)}
	}

	t.Run("replaced", func(t *testing.T) {
		merged := merge(t, result{topNBinary(t, map[string]int64{"a": 1}), stored("l0"), 4}, result{topNBinary(t, map[string]int64{"b": 2, "c": 3}), stored("l1"), 3})
		merged = merge(t, merged, result{topNBinary(t, map[string]int64{"gone": 9}), stored("l1"), 2})
		merged = merge(t, merged, result{topNBinary(t, map[string]int64{"gone": 9}), stored("l0"), 1})
		require.Equal(t, []TopNRanking{{ID: "l0", Version: 4, Entries: 1}, {ID: "l1", Version: 3, Entries: 2}}, parseTopNRankings(merged.parameters))
		require.Equal(t, []rankedValue[int64]{{3, "c"}, {2, "b"}, {1, "a"}}, decodeRanking[int64](t, merged.value, modelv1.Sort_SORT_DESC))
		got, err := topnschema.EntityParameters(string(merged.parameters))
		require.NoError(t, err)
		require.Equal(t, params.String(), got, "the other parameters are not changed")
	})

	t.Run("identical values", func(t *testing.T) {
		value := topNBinary(t, map[string]int64{"a": 1})
		row := result{value, stored("l0"), 2}
		require.Equal(t, row, merge(t, row, result{bytes.Clone(value), stored("l0"), 2}), "a replayed row changes nothing")
		joined := merge(t, row, result{value, stored("l1"), 3})
		require.Equal(t, joined, merge(t, joined, joined), "nor does a replayed row that is already merged")
		for _, c := range []struct {
			name  string
			want  []TopNRanking
			right result
		}{
			{"newer version", []TopNRanking{{ID: "l0", Version: 3, Entries: 1}}, result{value, stored("l0"), 3}},
			{"older version", []TopNRanking{{ID: "l0", Version: 2, Entries: 1}}, result{value, stored("l0"), 1}},
			{"another ranking", []TopNRanking{{ID: "l0", Version: 2}, {ID: "l1", Version: 2, Entries: 1}}, result{value, stored("l1"), 2}},
			{"no ranking", []TopNRanking{{ID: "l0", Version: 2}, {Version: 3, Entries: 1}}, result{value, nil, 3}},
		} {
			require.Equal(t, c.want, parseTopNRankings(merge(t, row, c.right).parameters), c.name)
		}
	})

	t.Run("cut", func(t *testing.T) {
		limited := TopNParameters{Limit: 2, FieldType: databasev1.FieldType_FIELD_TYPE_INT}
		cut := []*modelv1.TagValue{entity[0], entity[1], entity[2], strTagValue(limited.String())}
		left, right := topNBinary(t, map[string]int64{"a": 4, "b": 2}), topNBinary(t, map[string]int64{"c": 3, "d": 1})
		value, parameters, err := MergeTopNResults(cut, 1000, 2, 1, left, right, stored("l0"), stored("l1"))
		require.NoError(t, err)
		require.NotEmpty(t, parameters)
		require.Len(t, decodeRanking[int64](t, value, modelv1.Sort_SORT_DESC), 4, "a later merge can still replace some entries")
		before := bytes.Clone(value)
		got, err := CutTopNResult(cut, value)
		require.NoError(t, err)
		require.Equal(t, before, value)
		require.Equal(t, []rankedValue[int64]{{4, "a"}, {3, "c"}}, decodeRanking[int64](t, got, modelv1.Sort_SORT_DESC))
		for _, kept := range [][]byte{left, got, {}} {
			again, cutErr := CutTopNResult(cut, kept)
			require.NoError(t, cutErr)
			require.Equal(t, kept, again, "nothing to cut")
		}
		_, err = CutTopNResult(cut, []byte("corrupt"))
		require.Error(t, err)
		_, err = CutTopNResult(cut[:3], value)
		require.Error(t, err)
		for _, legacy := range [][]byte{right, left} {
			value, parameters, err = MergeTopNResults(cut, 1000, 2, 1, left, legacy, nil, []byte(limited.String()))
			require.NoError(t, err)
			require.Empty(t, parameters, "a value without rankings is already cut")
			require.Len(t, decodeRanking[int64](t, value, modelv1.Sort_SORT_DESC), 2)
		}
	})

	t.Run("many rankings", func(t *testing.T) {
		const liaisons = 2 * maxTopNRankings
		merged := result{topNBinary(t, map[string]int64{"e0": 0}), stored("l0"), liaisons}
		for i := 1; i < liaisons; i++ {
			merged = merge(t, merged, result{topNBinary(t, map[string]int64{fmt.Sprintf("e%d", i): int64(i)}), stored(fmt.Sprintf("l%d", i)), int64(liaisons - i)})
		}
		rankings, entries := parseTopNRankings(merged.parameters), 0
		for _, ranking := range rankings {
			entries += ranking.Entries
		}
		require.Len(t, rankings, maxTopNRankings)
		require.Equal(t, liaisons, entries)
		require.Len(t, decodeRanking[int64](t, merged.value, modelv1.Sort_SORT_DESC), liaisons)
	})

	t.Run("concurrent", func(t *testing.T) {
		rows := make([]result, 8)
		for i := range rows {
			rows[i] = result{topNBinary(t, map[string]int64{fmt.Sprintf("e%d", i): int64(i), "shared": int64(i)}), stored(fmt.Sprintf("l%d", i%3)), int64(i + 1)}
		}
		mergeAll := func() (result, error) {
			merged := rows[0]
			for _, row := range rows[1:] {
				value, parameters, err := MergeTopNResults(entity, 1000, merged.version, row.version, merged.value, row.value, merged.parameters, row.parameters)
				if err != nil {
					return result{}, err
				}
				merged = result{value: value, parameters: parameters, version: row.version}
			}
			return merged, nil
		}
		want, err := mergeAll()
		require.NoError(t, err)
		got := make([]result, 16)
		errs := make([]error, len(got))
		var wg sync.WaitGroup
		for i := range got {
			wg.Go(func() { got[i], errs[i] = mergeAll() })
		}
		wg.Wait()
		for i := range got {
			require.NoError(t, errs[i])
			require.Equal(t, want, got[i], "the pooled buffers must not be shared")
		}
	})
}

func TestRenderTopNResultIgnoresTheOrderOfTiedItems(t *testing.T) {
	params, err := json.Marshal(TopNParameters{Limit: 1000, FieldType: databasev1.FieldType_FIELD_TYPE_INT})
	require.NoError(t, err)
	entity := []*modelv1.TagValue{
		{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "endpoint_sla"}}},
		{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: int64(modelv1.Sort_SORT_DESC)}}},
		{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "GENERAL"}}},
		{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: string(params)}}},
	}
	// Two partial results of one data point, one per source shard, every item tied.
	shard0 := topNBinary(t, map[string]int64{"ep1": 10000})
	shard1 := topNBinary(t, map[string]int64{"ep2": 10000, "ep3": 10000})
	leftFirst, _, err := MergeTopNResults(entity, 1000, 1, 2, shard0, shard1, nil, nil)
	require.NoError(t, err)
	rightFirst, _, err := MergeTopNResults(entity, 1000, 2, 1, shard1, shard0, nil, nil)
	require.NoError(t, err)

	want, err := RenderTopNResult(entity, leftFirst)
	require.NoError(t, err)
	got, err := RenderTopNResult(entity, rightFirst)
	require.NoError(t, err)
	require.Equal(t, want, got)
	for _, ep := range []string{"ep1", "ep2", "ep3"} {
		require.Contains(t, want, ep)
	}

	partial, err := RenderTopNResult(entity, shard1)
	require.NoError(t, err)
	require.NotEqual(t, want, partial, "a partial result renders differently from the merged one")

	_, err = RenderTopNResult(entity[:3], leftFirst)
	require.Error(t, err)
}

// TestTopNEntityParameters checks that the parameters of the entity can be told from those in a block, byte by byte: the
// series ID is a hash of them.
func TestTopNEntityParameters(t *testing.T) {
	for _, fieldType := range []databasev1.FieldType{databasev1.FieldType_FIELD_TYPE_INT, databasev1.FieldType_FIELD_TYPE_FLOAT} {
		params := TopNParameters{Limit: 1000, FieldType: fieldType}
		want := params.String()
		for _, rankings := range [][]TopNRanking{nil, {{ID: "liaison-0@1"}}, {{ID: "liaison-0@1", Version: 2, Entries: 3}, {Version: 1, Entries: 1}}} {
			params.Rankings = rankings
			got, err := topnschema.EntityParameters(params.String())
			require.NoError(t, err)
			require.Equal(t, want, got)
		}
	}
	for _, stored := range []string{"", "{}", `{"limit":1000}`} {
		got, err := topnschema.EntityParameters(stored)
		require.NoError(t, err)
		require.Equal(t, stored, got, "parameters without rankings are not changed")
	}
	_, err := topnschema.EntityParameters(`{"rankings"`)
	require.Error(t, err)
}
