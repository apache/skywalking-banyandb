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
	"math/rand/v2"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/encoding"
	"github.com/apache/skywalking-banyandb/pkg/flow"
	"github.com/apache/skywalking-banyandb/pkg/flow/streaming"
	"github.com/apache/skywalking-banyandb/pkg/flow/streaming/sources"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
)

// topNPoint is one written value of an entity. pause is the time that passes after it.
type topNPoint struct {
	entity string
	minute int64
	value  int64
	pause  time.Duration
}

type topNEntry struct {
	entity string
	value  int64
}

// flushedTopNRows runs the points through a processor and returns the rows it writes for the minute, oldest first.
func flushedTopNRows(t *testing.T, counters int32, sort modelv1.Sort, minute int64, points []topNPoint) []*measurev1.InternalWriteRequest {
	publisher := &capturePublisher{}
	synctest.Test(t, func(t *testing.T) {
		srcCh := make(chan any)
		src, err := sources.NewChannel(srcCh)
		require.NoError(t, err)
		proc := newTopNStreamingProcessor[int64](
			&databasev1.Measure{Entity: &databasev1.Entity{TagNames: []string{"endpoint_id"}}},
			logger.GetLogger("topn-flush-test"), time.Minute,
			&databasev1.TopNAggregation{
				Metadata:       &commonv1.Metadata{Name: "topn", Group: "g"},
				FieldName:      "value",
				CountersNumber: counters,
				LruSize:        5,
			},
			sort, srcCh, streaming.New("topn-flush-test", src), &captureClient{publisher: publisher}, "",
			func(string) uint32 { return 2 },
		).start(context.Background())
		for _, point := range points {
			evs := []*modelv1.TagValue{pbv1.EntityStrValue(point.entity)}
			key := convert.HashStr(point.entity)
			proc.Write(flow.NewStreamRecord(flow.Data{evs, "", point.value, key}, point.minute*time.Minute.Milliseconds()))
			time.Sleep(point.pause)
		}
		time.Sleep(time.Minute)
		require.NoError(t, proc.Close())
	})
	return slices.DeleteFunc(publisher.rows, func(row *measurev1.InternalWriteRequest) bool {
		return row.Request.DataPoint.Timestamp.AsTime().Unix() != minute*60
	})
}

// mergeTopNRows merges the rows in the given order and returns the best entries.
func mergeTopNRows(t *testing.T, rows []*measurev1.InternalWriteRequest, limit, counters int32, sort modelv1.Sort) []topNEntry {
	decoder := &encoding.BytesBlockDecoder{}
	merged, version := rows[0].Request.DataPoint.Fields[0].GetBinaryData(), rows[0].Request.DataPoint.Version
	for _, row := range rows[1:] {
		dp := row.Request.DataPoint
		var err error
		merged, err = MergeTopNBinaryValues(merged, dp.Fields[0].GetBinaryData(), limit, sort, decoder, 0, version, dp.Version,
			databasev1.FieldType_FIELD_TYPE_INT)
		require.NoError(t, err)
		version = max(version, dp.Version)
	}
	value := GenerateTopNValueInt()
	defer ReleaseTopNValue(value)
	require.NoError(t, value.Unmarshal(merged, decoder))
	_, _, values, entities := value.Values()
	entries := make([]topNEntry, 0, len(values))
	for i := range values {
		entries = append(entries, topNEntry{entity: entities[i][0].GetStr().GetValue(), value: values[i]})
	}
	return bestTopN(entries, counters, sort)
}

func bestTopN(entries []topNEntry, counters int32, sort modelv1.Sort) []topNEntry {
	slices.SortFunc(entries, func(a, b topNEntry) int {
		if a.value == b.value {
			return cmp.Compare(a.entity, b.entity)
		}
		if sort == modelv1.Sort_SORT_ASC {
			return cmp.Compare(a.value, b.value)
		}
		return cmp.Compare(b.value, a.value)
	})
	return entries[:min(len(entries), int(counters))]
}

// latestTopN ranks the last written value of each entity in the minute.
func latestTopN(points []topNPoint, minute int64, counters int32, sort modelv1.Sort) []topNEntry {
	latest := make(map[string]int64)
	for _, point := range points {
		if point.minute == minute {
			latest[point.entity] = point.value
		}
	}
	entries := make([]topNEntry, 0, len(latest))
	for entity, value := range latest {
		entries = append(entries, topNEntry{entity: entity, value: value})
	}
	return bestTopN(entries, counters, sort)
}

// TestTopNResultsHoldTheLatestValues lets the values of more entities than the ranking keeps rise and fall while their
// minute is written, so entities leave the ranking after a result has been stored. The merge of the results has to give
// the ranking of the last values.
func TestTopNResultsHoldTheLatestValues(t *testing.T) {
	const entities, counters, rounds, minute = 200, 50, 4, 10
	for _, tt := range []struct {
		name string
		sort modelv1.Sort
		// lateRounds is how many of the rounds come mixed with the points of the next minute.
		lateRounds int
	}{
		{"in order, descending", modelv1.Sort_SORT_DESC, 0},
		{"in order, ascending", modelv1.Sort_SORT_ASC, 0},
		{"mixed minutes, descending", modelv1.Sort_SORT_DESC, 2},
		{"mixed minutes, ascending", modelv1.Sort_SORT_ASC, 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rnd := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // the test needs the same values in every run
			var points []topNPoint
			for round := range rounds {
				entries := make([]topNEntry, 0, entities)
				for i := range entities {
					entries = append(entries, topNEntry{entity: fmt.Sprintf("endpoint-%d", i), value: rnd.Int64N(1_000_000)})
				}
				// The ranking forgets what it has pushed out, so it is exact only if the best values come last.
				ranked := bestTopN(entries, entities, tt.sort)
				slices.Reverse(ranked)
				for _, entry := range ranked {
					points = append(points, topNPoint{entity: entry.entity, minute: minute, value: entry.value, pause: 10 * time.Millisecond})
					if round >= rounds-tt.lateRounds {
						points = append(points, topNPoint{entity: entry.entity, minute: minute + 1, value: entry.value, pause: 10 * time.Millisecond})
					}
				}
				// longer than the flush interval of a minute, so each round is stored.
				points[len(points)-1].pause = 25 * time.Second
			}
			points = append(points, topNPoint{entity: "last", minute: minute + 2})

			rows := flushedTopNRows(t, counters, tt.sort, minute, points)
			require.Greater(t, len(rows), 2, "the test needs several results of the minute")
			want := latestTopN(points, minute, counters, tt.sort)
			require.Equal(t, want, mergeTopNRows(t, rows, counters, counters, tt.sort), "merged and trimmed, oldest first")
			slices.Reverse(rows)
			require.Equal(t, want, mergeTopNRows(t, rows, MaxTopNValuesCount, counters, tt.sort), "merged by an aggregated query, newest first")
		})
	}
}

// TestTopNResultStaysReadable writes a result with more items than a stored value may have. The corrections at its
// beginning give way, the ranking stays complete.
func TestTopNResultStaysReadable(t *testing.T) {
	const ranking, corrections = 100_000, 50_000
	publisher := &capturePublisher{}
	proc := newTopNStreamingProcessor[int64](
		&databasev1.Measure{Entity: &databasev1.Entity{TagNames: []string{"endpoint_id"}}},
		logger.GetLogger("topn-flush-test"), time.Minute,
		&databasev1.TopNAggregation{Metadata: &commonv1.Metadata{Name: "topn", Group: "g"}, FieldName: "value", CountersNumber: ranking},
		modelv1.Sort_SORT_DESC, nil, nil, &captureClient{publisher: publisher}, "", func(string) uint32 { return 2 },
	)
	tuples := make([]*streaming.Tuple2[int64], 0, corrections+ranking)
	for i := range corrections {
		tuples = append(tuples, topNTuple(fmt.Sprintf("left-%d", i), 1))
	}
	for i := range ranking {
		tuples = append(tuples, topNTuple(fmt.Sprintf("ranked-%d", i), int64(2+ranking-i)))
	}
	require.NoError(t, proc.writeStreamRecord(flow.NewStreamRecord(map[string][]*streaming.Tuple2[int64]{"g": tuples}, 0), nil))
	require.Len(t, publisher.rows, 1)
	stored := mergeTopNRows(t, publisher.rows, MaxTopNValuesCount, MaxTopNValuesCount, modelv1.Sort_SORT_DESC)
	require.Len(t, stored, MaxTopNValuesCount)
	require.Equal(t, topNEntry{entity: fmt.Sprintf("ranked-%d", ranking-1), value: 3}, stored[ranking-1])
	require.Equal(t, int64(1), stored[ranking].value)
}

// TestMergeTopNKeepsTheNewerValue merges and trims a result with an older one that still holds a value corrected since. The
// order of the two must not matter: a query and an export begin with the newest result.
func TestMergeTopNKeepsTheNewerValue(t *testing.T) {
	points := []topNPoint{
		{entity: "a", minute: 10, value: 100, pause: 25 * time.Second},
		{entity: "a", minute: 10, value: 100, pause: time.Second},
		{entity: "a", minute: 10, value: 10},
		{entity: "b", minute: 10, value: 80},
		{entity: "last", minute: 11},
	}
	rows := flushedTopNRows(t, 1, modelv1.Sort_SORT_DESC, 10, points)
	require.Len(t, rows, 2)
	want := []topNEntry{{entity: "b", value: 80}}
	require.Equal(t, want, mergeTopNRows(t, rows, 1, 1, modelv1.Sort_SORT_DESC))
	slices.Reverse(rows)
	require.Equal(t, want, mergeTopNRows(t, rows, 1, 1, modelv1.Sort_SORT_DESC))
}
