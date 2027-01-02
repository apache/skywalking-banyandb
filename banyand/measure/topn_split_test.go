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
	"context"
	"fmt"
	"math"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/flow"
	"github.com/apache/skywalking-banyandb/pkg/flow/streaming"
	"github.com/apache/skywalking-banyandb/pkg/flow/streaming/sources"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/partition"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/schema/topnschema"
)

const splitTopNMinute = 10

// splitTopNWrite is a value that a liaison receives at some time of the test.
type splitTopNWrite struct {
	group  string
	entity string
	at     time.Duration
	value  int
}

// splitTopNRows runs the writes through the processor of a liaison, for a rule whose groups several liaisons rank. It
// returns the results the liaison stores for the minute, by group and from the oldest to the newest.
func splitTopNRows[K streaming.TopSortKey](t *testing.T, node string, counters int32, sort modelv1.Sort, writes []splitTopNWrite,
) map[string][]*measurev1.InternalWriteRequest {
	publisher := &capturePublisher{}
	synctest.Test(t, func(t *testing.T) {
		now := writes[0].at
		time.Sleep(now)
		srcCh := make(chan any)
		src, err := sources.NewChannel(srcCh)
		require.NoError(t, err)
		proc := newTopNStreamingProcessor[K](
			&databasev1.Measure{Entity: &databasev1.Entity{TagNames: []string{"endpoint_id"}}},
			logger.GetLogger("topn-split-test"), time.Minute,
			&databasev1.TopNAggregation{
				Metadata: &commonv1.Metadata{Name: "topn", Group: "g"}, FieldName: "value", CountersNumber: counters, LruSize: 5,
			},
			sort, srcCh, streaming.New("topn-split-test", src), &captureClient{publisher: publisher}, node, func(string) uint32 { return 2 },
		)
		proc.splitGroups = true
		proc.start(context.Background())
		write := func(w splitTopNWrite, minute int64) {
			proc.Write(flow.NewStreamRecord(flow.Data{
				[]*modelv1.TagValue{pbv1.EntityStrValue(w.entity)}, w.group, K(w.value), convert.HashStr(w.group + "/" + w.entity),
			}, minute*time.Minute.Milliseconds()))
		}
		for _, w := range writes {
			time.Sleep(w.at - now)
			now = w.at
			write(w, splitTopNMinute)
		}
		// The next minute makes the processor store what has changed since the last result.
		time.Sleep(25 * time.Second)
		write(splitTopNWrite{group: "other", entity: "last"}, splitTopNMinute+1)
		time.Sleep(time.Minute)
		require.NoError(t, proc.Close())
	})
	rows := make(map[string][]*measurev1.InternalWriteRequest)
	for _, row := range publisher.rows {
		if row.Request.DataPoint.Timestamp.AsTime().Unix() == splitTopNMinute*60 {
			group := row.EntityValues[2].GetStr().GetValue()
			rows[group] = append(rows[group], row)
		}
	}
	return rows
}

// splitTopNStore merges parts as a data node does.
type splitTopNStore struct {
	t      *testing.T
	dir    string
	lastID uint64
}

// part stores the rows of a group in a part.
func (s *splitTopNStore) part(rows ...*measurev1.InternalWriteRequest) *partWrapper {
	schema := topnschema.Measure(topnschema.Metadata("g"))
	locator, _ := partition.ParseIndexRuleLocators(schema.GetEntity(), schema.GetTagFamilies(), nil, false)
	table := &dataPointsInTable{}
	for _, row := range rows {
		appendDataPoints(table, row.Request.DataPoint.Timestamp.AsTime().UnixNano(), common.SeriesID(1), schema, row.Request, locator, nil)
	}
	mp := generateMemPart()
	mp.mustInitFromDataPoints(table.dataPoints)
	return newPartWrapper(mp, openMemPart(mp))
}

func (s *splitTopNStore) merge(parts ...*partWrapper) *partWrapper {
	s.lastID++
	merged, err := (&tsTable{pm: protector.Nop{}}).mergeParts(fs.NewLocalFileSystem(), make(chan struct{}), parts, s.lastID, s.dir)
	require.NoError(s.t, err)
	for _, p := range parts {
		p.decRef()
	}
	return merged
}

// query returns the only window of the parts as the storage answers it to the query plan.
func (s *splitTopNStore) query(sort modelv1.Sort, fieldType databasev1.FieldType, parts ...*partWrapper) []byte {
	opts := queryOptions{
		schemaTagTypes: map[string]pbv1.ValueType{TopNTagNames[3]: pbv1.ValueTypeStr},
		MeasureQueryOptions: model.MeasureQueryOptions{
			Name: TopNSchemaName, FieldProjection: []string{TopNFieldName}, Sort: sort,
			TagProjection: []model.TagProjection{{Family: TopNTagFamily, Names: []string{TopNTagNames[3]}}}, Number: MaxTopNValuesCount, TopNFieldType: fieldType,
		},
		maxTimestamp: math.MaxInt64,
	}
	pp := make([]partRef, 0, len(parts))
	for _, p := range parts {
		pp = append(pp, partRef{p: p.p, cache: storage.NewBypassCache()})
	}
	ti := &tstIter{}
	ti.init(pp, []common.SeriesID{1}, opts.minTimestamp, opts.maxTimestamp)
	result := queryResult{ctx: context.Background(), orderByTS: true}
	defer result.Release()
	applyTopNOptions(opts.MeasureQueryOptions, &result)
	for ti.nextBlock() {
		bc := generateBlockCursor()
		bc.init(ti.piHeap[0].p, ti.piHeap[0].curBlock, opts)
		result.data = append(result.data, bc)
	}
	require.NoError(s.t, ti.Error())
	got := result.Pull()
	require.NotNil(s.t, got)
	require.NoError(s.t, got.Error)
	require.Len(s.t, got.Timestamps, 1)
	return got.Fields[0].Values[0].GetBinaryData()
}

// splitTopNQuery returns the whole ranking that a query reads from the parts.
func splitTopNQuery[K streaming.TopSortKey](s *splitTopNStore, sort modelv1.Sort, parts ...*partWrapper) []rankedValue[K] {
	return decodeRanking[K](s.t, s.query(sort, topNFieldTypeOf[K](), parts...), sort)
}

type rankedValue[K streaming.TopSortKey] struct {
	value  K
	entity string
}

func topNFieldTypeOf[K streaming.TopSortKey]() databasev1.FieldType {
	if _, ok := any(*new(K)).(float64); ok {
		return databasev1.FieldType_FIELD_TYPE_FLOAT
	}
	return databasev1.FieldType_FIELD_TYPE_INT
}

// decodeRanking returns the entries of a stored value, the best first. Each entity must have one entry.
func decodeRanking[K streaming.TopSortKey](t *testing.T, data []byte, sort modelv1.Sort) []rankedValue[K] {
	decoder := GenerateTopNValuesDecoder()
	defer ReleaseTopNValuesDecoder(decoder)
	value := &TopNValue[K]{}
	require.NoError(t, value.Unmarshal(data, decoder))
	seen := make(map[string]K, len(value.values))
	for i, v := range value.values {
		entity := value.entities[i][0].GetStr().GetValue()
		if _, ok := seen[entity]; ok {
			require.Fail(t, "an entity has two entries", entity)
		}
		seen[entity] = v
	}
	return rankValues(seen, sort)
}

func rankValues[K streaming.TopSortKey](values map[string]K, sort modelv1.Sort) []rankedValue[K] {
	ranking := make([]rankedValue[K], 0, len(values))
	for entity, value := range values {
		ranking = append(ranking, rankedValue[K]{entity: entity, value: value})
	}
	slices.SortFunc(ranking, func(a, b rankedValue[K]) int {
		byValue := cmp.Compare(b.value, a.value)
		if sort == modelv1.Sort_SORT_ASC {
			byValue = -byValue
		}
		return cmp.Or(byValue, cmp.Compare(a.entity, b.entity))
	})
	return ranking
}

func permutations(n int) [][]int {
	if n == 0 {
		return [][]int{{}}
	}
	var all [][]int
	for _, p := range permutations(n - 1) {
		for i := 0; i <= len(p); i++ {
			all = append(all, slices.Insert(slices.Clone(p), i, n-1))
		}
	}
	return all
}

// TestTopNColdStart has an endpoint whose average is high after its first slow calls and settles far below the ranking.
// Its liaison stores the high average once and then leaves the endpoint out. No order of the merges may bring it back.
func TestTopNColdStart(t *testing.T) {
	// Large rankings take too long for every order, so only each 23rd of them is merged.
	for counters, step := range map[int]int{10: 1, 1000: 23} {
		for _, sort := range []modelv1.Sort{modelv1.Sort_SORT_DESC, modelv1.Sort_SORT_ASC} {
			for _, ascending := range []bool{true, false} {
				t.Run(fmt.Sprintf("counters=%d/%s/ascending=%v", counters, sort, ascending), func(t *testing.T) {
					t.Parallel()
					sign := 1
					if sort == modelv1.Sort_SORT_ASC {
						sign = -1
					}
					truth := map[string]int64{"checkout": int64(sign * 69)}
					var rows []*measurev1.InternalWriteRequest
					for liaison := range 2 {
						var writes []splitTopNWrite
						steady := counters * 12 / 10
						for bulk, checkout := range []int{632, 69} {
							at := time.Duration(1+25*bulk) * time.Second
							for i := range steady {
								if liaison == 0 && i == steady/2 {
									writes = append(writes, splitTopNWrite{entity: "checkout", at: at, value: sign * checkout})
								}
								if !ascending {
									i = steady - 1 - i
								}
								entity, value := fmt.Sprintf("steady-%d-%04d", liaison, i), sign*(101+i*120/steady)
								truth[entity] = int64(value)
								writes = append(writes, splitTopNWrite{entity: entity, at: at, value: value})
							}
						}
						// Two more writes make the processor store the second bulk, and then the same ranking again.
						for bulk := 2; bulk < 4; bulk++ {
							best := fmt.Sprintf("steady-%d-%04d", liaison, steady-1)
							writes = append(writes, splitTopNWrite{entity: best, at: time.Duration(1+25*bulk) * time.Second, value: int(truth[best])})
						}
						rows = append(rows, splitTopNRows[int64](t, fmt.Sprintf("liaison-%d", liaison), int32(counters), sort, writes)[""]...)
					}
					require.Len(t, rows, 6)
					want := rankValues(truth, sort)[:counters]
					store := &splitTopNStore{t: t, dir: t.TempDir()}
					stored := make([]*partWrapper, 0, len(rows))
					for _, row := range rows {
						stored = append(stored, store.part(row))
					}
					orders := permutations(len(stored))
					for o := 0; o < len(orders); o += step {
						order := orders[o]
						parts := make([]*partWrapper, 0, len(order))
						for _, i := range order {
							stored[i].incRef()
							parts = append(parts, stored[i])
						}
						got := splitTopNQuery[int64](store, sort, parts...)
						require.Equal(t, want, got[:counters], "not merged")
						for _, entry := range got {
							require.Equal(t, truth[entry.entity], entry.value, "an outdated value of %s", entry.entity)
						}
						// Merge all of them at once, or first some and then the rest.
						if first := o / step % len(parts); first > 1 {
							parts = append([]*partWrapper{store.merge(parts[:first]...)}, parts[first:]...)
						}
						merged := store.merge(parts...)
						got = splitTopNQuery[int64](store, sort, merged)
						merged.decRef()
						require.LessOrEqual(t, len(got), counters, "a merged result is bounded")
						// A merge cuts the results it joins, so only the entries near the cut depend on the order.
						require.Equal(t, want[:counters/2], got[:counters/2], "merged in the order %v", order)
						for _, entry := range got {
							require.Equal(t, truth[entry.entity], entry.value, "an outdated value of %s, merged in the order %v", entry.entity, order)
						}
					}
				})
			}
		}
	}
}

// TestTopNLiaisonRestart restarts a liaison within a minute. The ranking of the new process knows nothing of the values
// before, so it must not replace the former one.
func TestTopNLiaisonRestart(t *testing.T) {
	const counters = 4
	sort := modelv1.Sort_SORT_DESC
	before := splitTopNRows[int64](t, "liaison-0", counters, sort, []splitTopNWrite{
		{entity: "a", value: 90}, {entity: "b", value: 80}, {entity: "a", value: 70, at: 25 * time.Second},
	})[""]
	after := splitTopNRows[int64](t, "liaison-0", counters, sort, []splitTopNWrite{
		{entity: "b", value: 60, at: 60 * time.Second}, {entity: "c", value: 50, at: 85 * time.Second},
	})[""]
	rows := slices.Concat(before, after)
	want := []rankedValue[int64]{{entity: "a", value: 70}, {entity: "b", value: 60}, {entity: "c", value: 50}}
	for _, order := range permutations(len(rows)) {
		store := &splitTopNStore{t: t, dir: t.TempDir()}
		merged := store.part(rows[order[0]])
		for _, i := range order[1:] {
			merged = store.merge(merged, store.part(rows[i]))
		}
		require.Equal(t, want, splitTopNQuery[int64](store, sort, merged), "merged in the order %v", order)
		merged.decRef()
	}
}
