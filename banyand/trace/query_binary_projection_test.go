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

package trace

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/index"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	vtrace "github.com/apache/skywalking-banyandb/pkg/query/vectorized/trace"
)

// TestPrepareSIDXStreamingOmitsBinaryTagsOverLegacyPart builds a table whose secondary index
// holds a legacy part written while binary tags were still copied into the sidx. The production
// query preparation must ask the sidx for no binary column, whether the query projects a binary
// tag next to other tags, projects only binary tags, or projects nothing, and the legacy part
// must stay readable with that request.
func TestPrepareSIDXStreamingOmitsBinaryTagsOverLegacyPart(t *testing.T) {
	const (
		groupName = "binary-projection-legacy"
		indexName = "duration_idx"
		traceID   = "legacy-trace"
	)
	fixture := newCrossSegmentFixture(t, groupName)
	defer fixture.cleanup()

	tr := &trace{
		pm:         protector.Nop{},
		name:       groupName,
		group:      groupName,
		vectorized: vtrace.VectorizedConfig{BatchSize: 10, QueryMemoryMiB: 100},
		schema: &databasev1.Trace{
			Metadata: &commonv1.Metadata{Name: groupName, Group: groupName},
			Tags: []*databasev1.TraceTagSpec{
				{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
				{Name: "span_id", Type: databasev1.TagType_TAG_TYPE_STRING},
				{Name: "timestamp", Type: databasev1.TagType_TAG_TYPE_TIMESTAMP},
				{Name: "duration", Type: databasev1.TagType_TAG_TYPE_INT},
				{Name: "service", Type: databasev1.TagType_TAG_TYPE_STRING},
				{Name: "data", Type: databasev1.TagType_TAG_TYPE_DATA_BINARY},
			},
			TraceIdTagName:   "trace_id",
			SpanIdTagName:    "span_id",
			TimestampTagName: "timestamp",
		},
	}
	durationIndexRule := &databasev1.IndexRule{
		Metadata: &commonv1.Metadata{Name: indexName, Group: groupName},
		Tags:     []string{"duration"},
	}
	tr.OnIndexUpdate([]*databasev1.IndexRule{durationIndexRule})
	tr.tsdb.Store(fixture.tsdb)

	// Write a legacy sidx part directly, the way old nodes did: the binary tag is still a column.
	ts := fixture.boundary.Add(-30 * time.Second)
	seg, err := fixture.tsdb.CreateSegmentIfNotExist(ts)
	require.NoError(t, err)
	defer seg.DecRef()
	tst, err := seg.CreateTSTableIfNotExist(common.ShardID(0))
	require.NoError(t, err)
	sidxInstance, err := tst.getOrCreateSidx(indexName)
	require.NoError(t, err)
	segRange := seg.GetTimeRange()
	minTS, maxTS := segRange.Start.UnixNano(), segRange.End.UnixNano()
	memPart, err := sidxInstance.ConvertToMemPart([]sidx.WriteRequest{{
		Data:     encodeTraceIDForTest(traceID),
		SeriesID: common.SeriesID(1),
		Key:      999,
		Tags: []sidx.Tag{
			{Name: "timestamp", Value: convert.Int64ToBytes(ts.UnixNano()), ValueType: pbv1.ValueTypeTimestamp},
			{Name: "service", Value: []byte("svc"), ValueType: pbv1.ValueTypeStr},
			{Name: "data", Value: []byte{0xde, 0xad, 0xbe, 0xef}, ValueType: pbv1.ValueTypeBinaryData},
		},
	}}, segRange.Start.UnixNano(), &minTS, &maxTS)
	require.NoError(t, err)
	tst.mustAddTraces(&traces{
		traceIDs:   []string{traceID},
		timestamps: []int64{ts.UnixNano()},
		tags: [][]*tagValue{{
			{tag: "service", valueType: pbv1.ValueTypeStr, value: []byte("svc")},
			{tag: "data", valueType: pbv1.ValueTypeBinaryData, value: []byte{0xde, 0xad, 0xbe, 0xef}},
		}},
		spans:   [][]byte{[]byte("span")},
		spanIDs: []string{"span"},
	}, map[string]*sidx.MemPart{indexName: memPart})

	schemaTagTypes := make(map[string]pbv1.ValueType)
	for _, tag := range tr.schema.GetTags() {
		schemaTagTypes[tag.GetName()] = pbv1.TagValueSpecToValueType(tag.GetType())
	}
	timeRange := fixture.narrowRange()
	segments, err := fixture.tsdb.SelectSegments(timeRange, true)
	require.NoError(t, err)
	defer func() {
		for _, s := range segments {
			s.DecRef()
		}
	}()
	tables := collectTables(segments)
	require.NotEmpty(t, tables)

	tests := []struct {
		projection *model.TagProjection
		name       string
	}{
		{name: "binary next to other tags", projection: &model.TagProjection{Names: []string{"service", "data"}}},
		{name: "binary only", projection: &model.TagProjection{Names: []string{"data"}}},
		{name: "empty projection", projection: &model.TagProjection{Names: []string{}}},
		{name: "no projection", projection: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tqo := model.TraceQueryOptions{
				Name:          groupName,
				Order:         &index.OrderBy{Index: durationIndexRule, Sort: modelv1.Sort_SORT_DESC},
				TimeRange:     &timeRange,
				MinVal:        math.MinInt64,
				MaxVal:        math.MaxInt64,
				TagProjection: tt.projection,
			}
			qo := queryOptions{TraceQueryOptions: tqo, schemaTagTypes: schemaTagTypes}
			instances, req, useSIDX, prepareErr := tr.prepareSIDXStreaming(tqo, qo, tables)
			require.NoError(t, prepareErr)
			require.True(t, useSIDX)
			require.NotEmpty(t, instances)

			// An empty projection makes the sidx load every column, the legacy binary one included.
			var names []string
			for _, projection := range req.TagProjection {
				names = append(names, projection.Names...)
			}
			require.NotEmpty(t, names, "the sidx projection must not be empty, or the sidx loads every column")
			for _, name := range names {
				require.NotEqual(t, "data", name, "the sidx must not be asked for the binary column")
				require.NotEqual(t, pbv1.ValueTypeBinaryData, schemaTagTypes[name], "the sidx must not be asked for binary tag %q", name)
			}

			// The legacy part stays readable with the narrowed request.
			var rows int
			for _, instance := range instances {
				responses, queryErr := instance.QuerySync(context.Background(), req)
				require.NoError(t, queryErr)
				for _, resp := range responses {
					require.NoError(t, resp.Error)
					rows += resp.Len()
				}
			}
			require.Equal(t, 1, rows, "the legacy part's row must still be found")
		})
	}
}
