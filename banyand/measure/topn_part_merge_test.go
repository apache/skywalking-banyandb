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
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/partition"
	"github.com/apache/skywalking-banyandb/pkg/schema/topnschema"
	"github.com/apache/skywalking-banyandb/pkg/test"
)

// mergeTopNParts stores each row in a part of its own, as the write path does, merges the parts and returns the rows left.
func mergeTopNParts(t *testing.T, rows []*measurev1.InternalWriteRequest) []*measurev1.InternalWriteRequest {
	schema := topnschema.Measure(&commonv1.Metadata{Name: TopNSchemaName, Group: "g"})
	locator, _ := partition.ParseIndexRuleLocators(schema.Entity, schema.TagFamilies, nil, false)
	path, clean := test.Space(require.New(t))
	defer clean()
	var parts []*partWrapper
	for _, row := range rows {
		table := &dataPointsInTable{}
		dp := row.Request.DataPoint
		appendDataPoints(table, dp.Timestamp.AsTime().UnixNano(), 1, schema, row.Request, locator, nil)
		mp := generateMemPart()
		mp.mustInitFromDataPoints(table.dataPoints)
		parts = append(parts, newPartWrapper(mp, openMemPart(mp)))
	}
	defer func() {
		for _, p := range parts {
			p.decRef()
		}
	}()
	closeCh := make(chan struct{})
	defer close(closeCh)
	merged, err := (&tsTable{pm: protector.Nop{}}).mergeParts(fs.NewLocalFileSystem(), closeCh, parts, 1, path)
	require.NoError(t, err)
	defer merged.decRef()
	pmi := &partMergeIter{}
	pmi.mustInitFromPart(merged.p)
	reader := &blockReader{}
	reader.init([]*partMergeIter{pmi})
	decoder := generateColumnValuesDecoder()
	defer releaseColumnValuesDecoder(decoder)
	var left []*measurev1.InternalWriteRequest
	for reader.nextBlockMetadata() {
		reader.loadBlockData(decoder)
		for i := range reader.block.timestamps {
			left = append(left, &measurev1.InternalWriteRequest{Request: &measurev1.WriteRequest{DataPoint: &measurev1.DataPointValue{
				Version: reader.block.versions[i],
				Fields: []*modelv1.FieldValue{{Value: &modelv1.FieldValue_BinaryData{
					BinaryData: slices.Clone(reader.block.field.columns[0].values[i]),
				}}},
			}}})
		}
	}
	require.NoError(t, reader.error())
	return left
}

// TestTopNRankingAfterPartMerges stores several results of a minute in parts of their own and merges every possible choice
// of them. Whatever is merged, a query of the remaining results has to give the ranking of the last values.
func TestTopNRankingAfterPartMerges(t *testing.T) {
	const entities, counters, rounds, minute = 200, 50, 5, 10
	for _, sort := range []modelv1.Sort{modelv1.Sort_SORT_DESC, modelv1.Sort_SORT_ASC} {
		t.Run(sort.String(), func(t *testing.T) {
			rnd := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // the test needs the same values in every run
			var points []topNPoint
			for range rounds {
				entries := make([]topNEntry, 0, entities)
				for i := range entities {
					entries = append(entries, topNEntry{entity: fmt.Sprintf("endpoint-%d", i), value: rnd.Int64N(1_000_000)})
				}
				// The ranking forgets what it has pushed out, so it is exact only if the best values come last.
				ranked := bestTopN(entries, entities, sort)
				slices.Reverse(ranked)
				for _, entry := range ranked {
					points = append(points, topNPoint{entity: entry.entity, minute: minute, value: entry.value, pause: 10 * time.Millisecond})
				}
				// longer than the flush interval of a minute, so each round is stored.
				points[len(points)-1].pause = 25 * time.Second
			}
			points = append(points, topNPoint{entity: "last", minute: minute + 1})
			rows := flushedTopNRows(t, counters, sort, minute, points)
			require.Greater(t, len(rows), 2, "the test needs several results of the minute")
			want := latestTopN(points, minute, counters, sort)
			for choice := range 1 << len(rows) {
				var chosen, remaining []*measurev1.InternalWriteRequest
				for i, row := range rows {
					if choice>>i&1 == 1 {
						chosen = append(chosen, row)
					} else {
						remaining = append(remaining, row)
					}
				}
				if len(chosen) > 0 {
					remaining = append(remaining, mergeTopNParts(t, chosen)...)
				}
				// a query merges the results newest first.
				slices.SortFunc(remaining, func(a, b *measurev1.InternalWriteRequest) int {
					return cmp.Compare(b.Request.DataPoint.Version, a.Request.DataPoint.Version)
				})
				require.Equal(t, want, mergeTopNRows(t, remaining, MaxTopNValuesCount, counters, sort), "results merged on disk: %05b", choice)
			}
		})
	}
}
