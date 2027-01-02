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
	"context"
	"encoding/base64"
	stdcsv "encoding/csv"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/transfer/export/csv"
	"github.com/apache/skywalking-banyandb/pkg/flow/streaming"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/partition"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/schema/topnschema"
	"github.com/apache/skywalking-banyandb/pkg/transfer/format/nativefmt"
)

// topNExport stores parts in a shard and exports them with the CSV exporter and the merge of the measure service.
type topNExport struct {
	series map[common.SeriesID][]byte
	segDir string
	splitTopNStore
	epoch uint64
}

// topNExportSchemas is a registry that only has the Top-N result measure.
type topNExportSchemas struct {
	metadata.Repo
	schema.Measure
	schema.IndexRule
	schema.IndexRuleBinding
}

func (s topNExportSchemas) MeasureRegistry() schema.Measure { return s }

func (s topNExportSchemas) IndexRuleRegistry() schema.IndexRule { return s }

func (s topNExportSchemas) IndexRuleBindingRegistry() schema.IndexRuleBinding { return s }

func (topNExportSchemas) ListMeasure(context.Context, schema.ListOpt) ([]*databasev1.Measure, error) {
	return []*databasev1.Measure{topnschema.Measure(topnschema.Metadata("g"))}, nil
}

func (topNExportSchemas) ListIndexRule(context.Context, schema.ListOpt) ([]*databasev1.IndexRule, error) {
	return nil, nil
}

func (topNExportSchemas) ListIndexRuleBinding(context.Context, schema.ListOpt) ([]*databasev1.IndexRuleBinding, error) {
	return nil, nil
}

func newTopNExport(t *testing.T) *topNExport {
	segDir := t.TempDir()
	shardDir := filepath.Join(segDir, nativefmt.ShardDir(0))
	require.NoError(t, os.Mkdir(shardDir, 0o700))
	return &topNExport{splitTopNStore: splitTopNStore{t: t, dir: shardDir}, segDir: segDir, series: make(map[common.SeriesID][]byte)}
}

func topNSeries(t *testing.T, entity []*modelv1.TagValue) *pbv1.Series {
	series := &pbv1.Series{Subject: TopNSchemaName, EntityValues: entity}
	require.NoError(t, series.Marshal())
	return series
}

// store writes the rows to a part, each in the series of its entity.
func (e *topNExport) store(rows ...*measurev1.InternalWriteRequest) *partWrapper {
	measure := topnschema.Measure(topnschema.Metadata("g"))
	locator, _ := partition.ParseIndexRuleLocators(measure.GetEntity(), measure.GetTagFamilies(), nil, false)
	table := &dataPointsInTable{}
	for _, row := range rows {
		series := topNSeries(e.t, row.EntityValues)
		e.series[series.ID] = bytes.Clone(series.Buffer)
		appendDataPoints(table, row.Request.DataPoint.Timestamp.AsTime().UnixNano(), series.ID, measure, row.Request, locator, nil)
	}
	mp := generateMemPart()
	defer releaseMemPart(mp)
	mp.mustInitFromDataPoints(table.dataPoints)
	e.lastID++
	fileSystem := fs.NewLocalFileSystem()
	mp.mustFlush(fileSystem, partPath(e.dir, e.lastID))
	pw := newPartWrapper(nil, mustOpenFilePart(e.lastID, e.dir, fileSystem))
	pw.p.partMetadata.ID = e.lastID
	return pw
}

type topNWindow struct {
	group     string
	timestamp int64
}

type exportedTopN struct {
	data    []byte
	version int64
}

// export returns the exported rows. It checks that their entity is the one of the series.
func (e *topNExport) export(parts ...*partWrapper) map[topNWindow]exportedTopN {
	t := e.t
	var docs index.Documents
	for sid, entity := range e.series {
		docs = append(docs, index.Document{DocID: uint64(sid), EntityValues: entity})
	}
	smeta, err := docs.Marshal()
	require.NoError(t, err)
	fileSystem := fs.NewLocalFileSystem()
	names := make([]string, 0, len(parts))
	for _, p := range parts {
		names = append(names, partName(p.ID()))
		require.NoError(t, os.WriteFile(filepath.Join(partPath(e.dir, p.ID()), seriesMetadataFilename), smeta, 0o600))
	}
	e.epoch++
	(&tsTable{root: e.dir, fileSystem: fileSystem}).mustWriteSnapshot(e.epoch, names)

	var content []byte
	producer := csv.NewProducer(context.Background(), topNExportSchemas{}, &standalone{}, &transferv1.ExportRequest_Init{}, func(r *transferv1.ExportResponse) error {
		content = append(content, r.GetChunk().GetContent()...)
		return nil
	})
	warnings, count, err := producer.Segment(&transferv1.SegmentUnit{
		Catalog: commonv1.Catalog_CATALOG_MEASURE, Group: "g", SegmentSuffix: "19700101", ShardIds: []uint32{0},
	}, e.segDir)
	require.NoError(t, err)
	require.Empty(t, warnings)
	require.NotContains(t, string(content), "liaison-", "the rankings must not get into the CSV")
	require.NotContains(t, string(content), `"rankings"`)
	records, err := stdcsv.NewReader(bytes.NewReader(content)).ReadAll()
	require.NoError(t, err)
	require.Len(t, records, int(count)+1)
	exported := make(map[topNWindow]exportedTopN, count)
	for _, record := range records[1:] {
		cells := make(map[string]string, len(record))
		for i, header := range records[0] {
			cells[header] = record[i]
		}
		direction, parseErr := strconv.ParseInt(cells["_topN.direction"], 10, 64)
		require.NoError(t, parseErr)
		series := topNSeries(t, []*modelv1.TagValue{
			strTagValue(cells["_topN.name"]), int64TagValue(direction), strTagValue(cells["_topN.group"]), strTagValue(cells["_topN.parameters"]),
		})
		require.Contains(t, e.series, series.ID, "an import would compute another series from %v", cells)
		timestamp, parseErr := strconv.ParseInt(cells["_timestamp"], 10, 64)
		require.NoError(t, parseErr)
		version, parseErr := strconv.ParseInt(cells["_version"], 10, 64)
		require.NoError(t, parseErr)
		data, parseErr := base64.StdEncoding.DecodeString(cells["_field.value"])
		require.NoError(t, parseErr)
		window := topNWindow{group: cells["_topN.group"], timestamp: timestamp}
		require.NotContains(t, exported, window, "a window must have one row")
		exported[window] = exportedTopN{data: data, version: version}
	}
	return exported
}

// topNSnapshot is a result that a liaison stores for a window.
type topNSnapshot struct {
	entries map[string]int
	// ranking is the stored JSON of the rankings. A row without them is of a rule that one liaison ranks.
	ranking string
	version int64
	// bare is a row of a version that did not store the tags.
	bare bool
	// corrupt is a row whose value cannot be decoded.
	corrupt bool
}

func rankedBy(liaison string) string { return fmt.Sprintf(`[{"id":%q}]`, liaison) }

type topNExportCase struct {
	want  map[string]int
	name  string
	rows  []topNSnapshot
	limit int
}

var topNExportCases = []topNExportCase{
	{
		name: "cold start", limit: 2, want: map[string]int{"a": 102, "b": 92},
		rows: []topNSnapshot{
			{version: 1, ranking: rankedBy("liaison-0"), entries: map[string]int{"checkout": 632, "a": 102}},
			{version: 2, ranking: rankedBy("liaison-0"), entries: map[string]int{"a": 102, "b": 92}},
		},
	},
	{
		// The limit holds the entries of two rows: a merge that cuts some with an outdated one can lose others near the cut.
		name: "disjoint liaisons", limit: 4, want: map[string]int{"a": 102, "c": 95, "b": 92, "d": 90},
		rows: []topNSnapshot{
			{version: 1, ranking: rankedBy("liaison-0"), entries: map[string]int{"checkout": 632, "a": 100}},
			{version: 2, ranking: rankedBy("liaison-1"), entries: map[string]int{"cart": 700, "c": 97}},
			{version: 3, ranking: rankedBy("liaison-0"), entries: map[string]int{"a": 102, "b": 92}},
			{version: 4, ranking: rankedBy("liaison-1"), entries: map[string]int{"c": 95, "d": 90}},
		},
	},
	{
		name: "overlapping liaisons", limit: 1000, want: map[string]int{"a": 150, "b": 90, "c": 70},
		rows: []topNSnapshot{
			{version: 1, ranking: rankedBy("liaison-0"), entries: map[string]int{"a": 200, "x": 80}},
			{version: 2, ranking: rankedBy("liaison-1"), entries: map[string]int{"a": 150, "b": 90}},
			{version: 3, ranking: rankedBy("liaison-0"), entries: map[string]int{"c": 70}},
		},
	},
	{
		name: "identical values of two liaisons", limit: 10, want: map[string]int{"a": 100, "b": 90},
		rows: []topNSnapshot{
			{version: 1, ranking: rankedBy("liaison-0"), entries: map[string]int{"old": 500}},
			{version: 3, ranking: rankedBy("liaison-0"), entries: map[string]int{"a": 100, "b": 90}},
			{version: 4, ranking: rankedBy("liaison-1"), entries: map[string]int{"a": 100, "b": 90}},
		},
	},
	{
		name: "identical values of one liaison", limit: 10, want: map[string]int{"a": 100},
		rows: []topNSnapshot{
			{version: 1, ranking: rankedBy("liaison-0"), entries: map[string]int{"old": 500, "a": 100}},
			{version: 3, ranking: rankedBy("liaison-0"), entries: map[string]int{"a": 100}},
			{version: 5, ranking: rankedBy("liaison-0"), entries: map[string]int{"a": 100}},
		},
	},
	{
		name: "duplicate rows", limit: 2, want: map[string]int{"a": 102, "b": 92},
		rows: []topNSnapshot{
			{version: 1, ranking: rankedBy("liaison-0"), entries: map[string]int{"checkout": 632, "a": 102}},
			{version: 1, ranking: rankedBy("liaison-0"), entries: map[string]int{"checkout": 632, "a": 102}},
			{version: 2, ranking: rankedBy("liaison-0"), entries: map[string]int{"a": 102, "b": 92}},
			{version: 2, ranking: rankedBy("liaison-0"), entries: map[string]int{"a": 102, "b": 92}},
		},
	},
	{
		name: "equal versions of two liaisons", limit: 3, want: map[string]int{"a": 10, "c": 7, "b": 5},
		rows: []topNSnapshot{
			{version: 2, ranking: rankedBy("liaison-0"), entries: map[string]int{"a": 10, "b": 5}},
			{version: 2, ranking: rankedBy("liaison-1"), entries: map[string]int{"c": 7, "d": 1}},
		},
	},
	{
		name: "one entry", limit: 1, want: map[string]int{"a": 102},
		rows: []topNSnapshot{
			{version: 1, ranking: rankedBy("liaison-0"), entries: map[string]int{"checkout": 632}},
			{version: 2, ranking: rankedBy("liaison-0"), entries: map[string]int{"a": 102}},
			{version: 3, ranking: rankedBy("liaison-1"), entries: map[string]int{"b": 92}},
		},
	},
	{
		name: "ties", limit: 2, want: map[string]int{"a": 5, "b": 5},
		rows: []topNSnapshot{
			{version: 1, ranking: rankedBy("liaison-0"), entries: map[string]int{"a": 5, "c": 5}},
			{version: 2, ranking: rankedBy("liaison-1"), entries: map[string]int{"b": 5, "d": 5}},
		},
	},
	{
		name: "one liaison", limit: 3, want: map[string]int{"a": 100, "c": 80, "b": 50},
		rows: []topNSnapshot{
			{version: 1, entries: map[string]int{"a": 90, "b": 50}},
			{version: 2, entries: map[string]int{"a": 100, "c": 80}},
		},
	},
	{
		name: "rows without tags", limit: 3, want: map[string]int{"a": 100, "c": 80, "b": 50},
		rows: []topNSnapshot{
			{version: 1, entries: map[string]int{"a": 90, "b": 50}},
			{version: 2, bare: true, entries: map[string]int{"a": 100, "c": 80}},
		},
	},
	{
		// Nobody knows which ranking the oldest row belongs to, so its entities stay.
		name: "row without rankings before others", limit: 3, want: map[string]int{"old": 500, "a": 90, "b": 80},
		rows: []topNSnapshot{
			{version: 1, entries: map[string]int{"old": 500, "a": 100}},
			{version: 2, ranking: rankedBy("liaison-0"), entries: map[string]int{"gone": 400, "a": 95}},
			{version: 3, ranking: rankedBy("liaison-0"), entries: map[string]int{"a": 90, "b": 80}},
		},
	},
	{
		name: "row without tags after others", limit: 3, want: map[string]int{"new": 300, "a": 90, "b": 80},
		rows: []topNSnapshot{
			{version: 1, ranking: rankedBy("liaison-0"), entries: map[string]int{"gone": 400, "a": 95}},
			{version: 2, ranking: rankedBy("liaison-0"), entries: map[string]int{"a": 90, "b": 80}},
			{version: 3, bare: true, entries: map[string]int{"new": 300}},
		},
	},
	{
		name: "empty rankings", limit: 3, want: map[string]int{"old": 500, "a": 90},
		rows: []topNSnapshot{
			{version: 1, ranking: `[]`, entries: map[string]int{"old": 500, "a": 100}},
			{version: 2, ranking: `[]`, entries: map[string]int{"a": 90}},
		},
	},
	{
		name: "unreadable rankings", limit: 3, want: map[string]int{"old": 500, "a": 90},
		rows: []topNSnapshot{
			{version: 1, ranking: rankedBy("liaison-0"), entries: map[string]int{"old": 500, "a": 100}},
			{version: 2, ranking: `"liaison-0"`, entries: map[string]int{"a": 90}},
		},
	},
	{
		name: "corrupt value", limit: 3, want: map[string]int{"a": 90},
		rows: []topNSnapshot{
			{version: 1, ranking: rankedBy("liaison-0"), entries: map[string]int{"old": 500, "a": 100}},
			{version: 2, ranking: rankedBy("liaison-0"), entries: map[string]int{"a": 90}},
			{version: 3, ranking: rankedBy("liaison-0"), corrupt: true},
		},
	},
}

// topNExportRow returns the row of a snapshot. Its entity has the parameters without the rankings.
func topNExportRow[K streaming.TopSortKey](
	t *testing.T, group string, sort modelv1.Sort, limit int, minute int64, snapshot topNSnapshot, toValue func(int) K,
) *measurev1.InternalWriteRequest {
	params := (&TopNParameters{Limit: int64(limit), FieldType: topNFieldTypeOf[K]()}).String()
	entity := []*modelv1.TagValue{strTagValue("cpm_top"), int64TagValue(int64(sort)), strTagValue(group), strTagValue(params)}
	stored := []*modelv1.TagValue{entity[0], entity[1], entity[2], entity[3]}
	if snapshot.ranking != "" {
		stored[3] = strTagValue(`{"rankings":` + snapshot.ranking + `,` + params[1:])
	}
	if snapshot.bare {
		stored = nil
	}
	data := []byte("corrupt")
	if !snapshot.corrupt {
		value := &TopNValue[K]{}
		value.setMetadata("value", []string{"service_id"})
		ranks := make(map[string]K, len(snapshot.entries))
		for name, v := range snapshot.entries {
			ranks[name] = toValue(v)
		}
		for _, ranked := range rankValues(ranks, sort) {
			value.addValue(ranked.value, []*modelv1.TagValue{strTagValue(ranked.entity)})
		}
		var err error
		data, err = value.marshal(nil)
		require.NoError(t, err)
	}
	return &measurev1.InternalWriteRequest{
		EntityValues: entity,
		Request: &measurev1.WriteRequest{
			Metadata: topnschema.Metadata("g"),
			DataPoint: &measurev1.DataPointValue{
				Timestamp:   timestamppb.New(time.Unix(minute*60, 0)),
				TagFamilies: []*modelv1.TagFamilyForWrite{{Tags: stored}},
				Fields:      []*modelv1.FieldValue{binaryDataFieldValue(data)},
				Version:     snapshot.version,
			},
		},
	}
}

// TestExportTopNRankings exports all the cases at once, each of them as a series with two windows, and compares them with
// what a query returns. Neither the order of the parts nor the merges before the export may change the result.
func TestExportTopNRankings(t *testing.T) {
	t.Run("int/desc", func(t *testing.T) {
		testExportTopNRankings(t, modelv1.Sort_SORT_DESC, func(v int) int64 { return int64(v) })
	})
	t.Run("int/asc", func(t *testing.T) {
		testExportTopNRankings(t, modelv1.Sort_SORT_ASC, func(v int) int64 { return int64(-v) })
	})
	t.Run("float/desc", func(t *testing.T) {
		testExportTopNRankings(t, modelv1.Sort_SORT_DESC, func(v int) float64 { return float64(v) + 0.25 })
	})
	t.Run("float/asc", func(t *testing.T) {
		testExportTopNRankings(t, modelv1.Sort_SORT_ASC, func(v int) float64 { return -float64(v) - 0.25 })
	})
}

func testExportTopNRankings[K streaming.TopSortKey](t *testing.T, sort modelv1.Sort, toValue func(int) K) {
	t.Parallel()
	const windows, maxRows = 2, 4
	// The windows of a case have different values.
	valueOf := func(window int) func(int) K { return func(v int) K { return toValue(v + window*1000) } }
	want := make(map[topNWindow][]rankedValue[K])
	versions := make(map[topNWindow]int64)
	rows := make([][]*measurev1.InternalWriteRequest, maxRows)
	for _, c := range topNExportCases {
		for w := range windows {
			ranks := make(map[string]K, len(c.want))
			for name, v := range c.want {
				ranks[name] = valueOf(w)(v)
			}
			window := topNWindow{group: c.name, timestamp: time.Unix(int64(w+1)*60, 0).UnixNano()}
			want[window] = rankValues(ranks, sort)
			query := &splitTopNStore{t: t}
			parts := make([]*partWrapper, 0, len(c.rows))
			for i, snapshot := range c.rows {
				row := topNExportRow(t, c.name, sort, c.limit, int64(w+1), snapshot, valueOf(w))
				rows[i] = append(rows[i], row)
				parts = append(parts, query.part(row))
				versions[window] = max(versions[window], snapshot.version)
			}
			// A query plan cuts the ranking that the storage returns.
			got := splitTopNQuery[K](query, sort, parts...)
			require.Equal(t, want[window], got[:min(len(got), c.limit)], "query %s", c.name)
			for _, p := range parts {
				p.decRef()
			}
		}
	}
	for o, order := range permutations(maxRows) {
		e := newTopNExport(t)
		parts := make([]*partWrapper, 0, maxRows)
		for _, i := range order {
			parts = append(parts, e.store(rows[i]...))
		}
		// Merge none of the parts, the first two or three of them, or all of them one by one.
		merges := o % maxRows
		for range merges {
			parts = append([]*partWrapper{e.merge(parts[0], parts[1])}, parts[2:]...)
		}
		exported := e.export(parts...)
		require.Len(t, exported, len(want))
		for window, ranking := range want {
			require.Contains(t, exported, window)
			require.Equal(t, ranking, decodeRanking[K](t, exported[window].data, sort), "%s, order %v, %d merges", window.group, order, merges)
			require.Equal(t, versions[window], exported[window].version, window.group)
		}
		for _, p := range parts {
			p.decRef()
		}
	}
}

// TestExportTopNColdStart exports the results that two liaisons store while an endpoint settles far below the ranking.
func TestExportTopNColdStart(t *testing.T) {
	const counters = 10
	sort := modelv1.Sort_SORT_DESC
	var rows []*measurev1.InternalWriteRequest
	truth := make(map[string]int64)
	for liaison := range 2 {
		var writes []splitTopNWrite
		for bulk, checkout := range []int{632, 69} {
			at := time.Duration(1+25*bulk) * time.Second
			for i := range counters {
				entity := fmt.Sprintf("steady-%d-%d", liaison, i)
				truth[entity] = int64(101 + 10*i + liaison)
				writes = append(writes, splitTopNWrite{group: "svc", entity: entity, at: at, value: int(truth[entity])})
			}
			// The first write of the second bulk stores the first one, so the endpoint must not be it.
			if liaison == 0 {
				writes = append(writes, splitTopNWrite{group: "svc", entity: "checkout", at: at, value: checkout})
			}
		}
		rows = append(rows, splitTopNRows[int64](t, fmt.Sprintf("liaison-%d", liaison), counters, sort, writes)["svc"]...)
	}
	require.Len(t, rows, 4)
	first := decodeRanking[int64](t, rows[0].Request.DataPoint.Fields[0].GetBinaryData(), sort)
	require.Equal(t, rankedValue[int64]{value: 632, entity: "checkout"}, first[0], "the outdated value is stored")
	want := rankValues(truth, sort)[:counters]
	orders := permutations(len(rows))
	// Every export and merge syncs its files, so only each fifth order is tried.
	for o := 0; o < len(orders); o += 5 {
		order := orders[o]
		e := newTopNExport(t)
		parts := make([]*partWrapper, 0, len(rows))
		for _, i := range order {
			parts = append(parts, e.store(rows[i]))
		}
		for len(parts) > 0 {
			exported := e.export(parts...)
			require.Len(t, exported, 1)
			for _, row := range exported {
				require.Equal(t, want, decodeRanking[int64](t, row.data, sort), "%d parts in the order %v", len(parts), order)
			}
			if len(parts) == 1 {
				parts[0].decRef()
				break
			}
			parts = append([]*partWrapper{e.merge(parts[0], parts[1])}, parts[2:]...)
		}
	}
}

// TestExportTopNCutsLast exports a compacted row that has an entity of an outdated ranking, and newer rows. The compacted
// row goes first, because it has the highest version, so the entity is only left out after the other rows were merged. Until
// then it must not push out the entries of the others, which a query still finds.
func TestExportTopNCutsLast(t *testing.T) {
	t.Run("int/desc", func(t *testing.T) {
		testExportTopNCutsLast(t, modelv1.Sort_SORT_DESC, func(v int) int64 { return int64(v) })
	})
	t.Run("int/asc", func(t *testing.T) {
		testExportTopNCutsLast(t, modelv1.Sort_SORT_ASC, func(v int) int64 { return int64(-v) })
	})
	t.Run("float/desc", func(t *testing.T) {
		testExportTopNCutsLast(t, modelv1.Sort_SORT_DESC, func(v int) float64 { return float64(v) + 0.25 })
	})
	t.Run("float/asc", func(t *testing.T) {
		testExportTopNCutsLast(t, modelv1.Sort_SORT_ASC, func(v int) float64 { return -float64(v) - 0.25 })
	})
}

func testExportTopNCutsLast[K streaming.TopSortKey](t *testing.T, sort modelv1.Sort, toValue func(int) K) {
	const counters = 1
	row := func(snapshot topNSnapshot) *measurev1.InternalWriteRequest {
		return topNExportRow(t, "svc", sort, counters, 1, snapshot, toValue)
	}
	compacted := []*measurev1.InternalWriteRequest{
		row(topNSnapshot{version: 1, ranking: rankedBy("liaison-a"), entries: map[string]int{"checkout": 100}}),
		row(topNSnapshot{version: 5, ranking: rankedBy("liaison-b"), entries: map[string]int{"slow": 1}}),
	}
	others := []*measurev1.InternalWriteRequest{
		row(topNSnapshot{version: 4, ranking: rankedBy("liaison-c"), entries: map[string]int{"cart": 90}}),
		row(topNSnapshot{version: 3, ranking: rankedBy("liaison-a"), entries: map[string]int{"login": 10}}),
	}
	want := []rankedValue[K]{{entity: "cart", value: toValue(90)}}
	for _, merged := range permutations(len(compacted)) {
		for _, order := range permutations(len(others) + 1) {
			e, query := newTopNExport(t), &splitTopNStore{t: t, dir: t.TempDir()}
			parts, queried := make([]*partWrapper, len(order)), make([]*partWrapper, len(order))
			for id, i := range order {
				if i == len(others) {
					parts[id] = e.merge(e.store(compacted[merged[0]]), e.store(compacted[merged[1]]))
					queried[id] = query.merge(query.part(compacted[merged[0]]), query.part(compacted[merged[1]]))
					continue
				}
				parts[id], queried[id] = e.store(others[i]), query.part(others[i])
			}
			require.Equal(t, want, splitTopNQuery[K](query, sort, queried...)[:counters], "query")
			exported := e.export(parts...)
			require.Len(t, exported, 1)
			for _, got := range exported {
				require.Equal(t, want, decodeRanking[K](t, got.data, sort), "export, parts in the order %v", order)
				require.Equal(t, int64(5), got.version)
			}
			for _, p := range append(parts, queried...) {
				p.decRef()
			}
		}
	}
}

// TestExportTopNMatchesQuery exports random results of several liaisons, and compares them with what a query reads from the
// same parts and its plan cuts.
func TestExportTopNMatchesQuery(t *testing.T) {
	const seed, rounds = 1675, 40
	rnd := rand.New(rand.NewSource(seed)) //nolint:gosec // a reproducible test
	sort := modelv1.Sort_SORT_DESC
	for round := range rounds {
		// Rows without rankings are cut by each merge, so only the rounds that never cut have them.
		limit, liaisons := 1000, 4
		if round%2 == 1 {
			limit, liaisons = 1+rnd.Intn(5), 3
		}
		var rows []*measurev1.InternalWriteRequest
		for _, v := range rnd.Perm(2 + rnd.Intn(8)) {
			snapshot := topNSnapshot{version: int64(v + 1), entries: make(map[string]int)}
			if liaison := rnd.Intn(liaisons); liaison < 3 {
				snapshot.ranking = rankedBy(fmt.Sprintf("liaison-%d", liaison))
			}
			for range 1 + rnd.Intn(min(limit, 20)) {
				// Unique values, so that the cut is not ambiguous.
				entity := rnd.Intn(30)
				snapshot.entries[fmt.Sprintf("e%d", entity)] = rnd.Intn(1000)*30 + entity
			}
			rows = append(rows, topNExportRow(t, "svc", sort, limit, 1, snapshot, func(v int) int64 { return int64(v) }))
		}
		e, query := newTopNExport(t), &splitTopNStore{t: t, dir: t.TempDir()}
		parts, queried := make([]*partWrapper, 0, len(rows)), make([]*partWrapper, 0, len(rows))
		for _, row := range rows {
			parts, queried = append(parts, e.store(row)), append(queried, query.part(row))
		}
		if merged := rnd.Intn(len(parts) + 1); merged > 1 {
			parts = append([]*partWrapper{e.merge(parts[:merged]...)}, parts[merged:]...)
			queried = append([]*partWrapper{query.merge(queried[:merged]...)}, queried[merged:]...)
		}
		want := splitTopNQuery[int64](query, sort, queried...)
		want = want[:min(len(want), limit)]
		exported := e.export(parts...)
		require.Len(t, exported, 1)
		for _, row := range exported {
			require.Equal(t, want, decodeRanking[int64](t, row.data, sort), "round %d of seed %d, limit %d", round, seed, limit)
			require.Equal(t, int64(len(rows)), row.version)
		}
		for _, p := range append(parts, queried...) {
			p.decRef()
		}
	}
}
