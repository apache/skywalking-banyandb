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
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/pkg/index"
	resourceSchema "github.com/apache/skywalking-banyandb/pkg/schema"
)

const (
	heldGroup    = "sw_trace"
	segment      = "segment" // registered, with a timestamp tag
	noTimestamp  = "no_ts"   // registered, without its timestamp tag: rows do not match it
	withIDs      = "with_ids"
	unknownTrace = "unknown" // not registered
	unheldGroup  = "any-name-a-writer-sends"
)

// dropRepository holds heldGroup and the traces segment and noTimestamp in it. A row is
// dropped before it reaches storage, so the group supplies none.
type dropRepository struct{ resourceSchema.Repository }

func (dropRepository) LoadGroup(name string) (resourceSchema.Group, bool) {
	return nil, name == heldGroup
}

func (dropRepository) LoadResource(metadata *commonv1.Metadata) (resourceSchema.Resource, bool) {
	if metadata.GetGroup() != heldGroup {
		return nil, false
	}
	schema := &databasev1.Trace{Metadata: metadata, TimestampTagName: "ts"}
	switch metadata.GetName() {
	case segment:
		schema.Tags = []*databasev1.TraceTagSpec{{Name: "ts", Type: databasev1.TagType_TAG_TYPE_TIMESTAMP}}
	case withIDs:
		schema.Tags = []*databasev1.TraceTagSpec{
			{Name: "ts", Type: databasev1.TagType_TAG_TYPE_TIMESTAMP},
			{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "span_id", Type: databasev1.TagType_TAG_TYPE_STRING},
		}
		schema.TraceIdTagName = "trace_id"
		schema.SpanIdTagName = "span_id"
	case noTimestamp:
	default:
		return nil, false
	}
	return traceResource{t: &trace{schema: schema, name: metadata.GetName()}}, true
}

type traceResource struct {
	resourceSchema.Resource
	t *trace
}

func (r traceResource) Delegated() resourceSchema.IndexListener { return r.t }

func traceWrite(group, name string, tags ...*modelv1.TagValue) *tracev1.InternalWriteRequest {
	return &tracev1.InternalWriteRequest{Request: &tracev1.WriteRequest{
		Metadata: &commonv1.Metadata{Group: group, Name: name},
		Tags:     tags,
	}}
}

// processingRepository keeps the same trace and index schema across writes in a batch.
type processingRepository struct {
	resourceSchema.Repository
	trace *trace
}

func (r processingRepository) LoadResource(*commonv1.Metadata) (resourceSchema.Resource, bool) {
	return traceResource{t: r.trace}, true
}

func newProcessingBatch(t *testing.T) (*schemaRepo, *trace, *tracesInTable, *commonv1.Metadata) {
	t.Helper()
	metadata := &commonv1.Metadata{Group: heldGroup, Name: withIDs}
	resource, ok := (dropRepository{}).LoadResource(metadata)
	require.True(t, ok)
	stm := resource.Delegated().(*trace)
	stm.OnIndexUpdate([]*databasev1.IndexRule{
		{Metadata: &commonv1.Metadata{Name: "by_time"}, Tags: []string{"ts"}},
	})
	repo := &schemaRepo{Repository: processingRepository{trace: stm}}
	table := &tracesInTable{
		traces:      generateTraces(),
		sidxReqsMap: make(map[string][]sidx.WriteRequest),
		seriesDocs:  seriesDoc{docs: make(index.Documents, 0), docIDsAdded: make(map[uint64]struct{})},
	}
	table.traces.reset()
	t.Cleanup(func() { releaseTraces(table.traces) })
	return repo, stm, table, metadata
}

func processingRow(spanID string) *tracev1.InternalWriteRequest {
	row := traceWrite(heldGroup, withIDs,
		&modelv1.TagValue{Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(time.Unix(1_800_000_000, 0))}},
		&modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "trace-1"}}},
		&modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: spanID}}},
	)
	row.Request.Span = []byte(spanID)
	return row
}

// A refusal, even after building an index request, must preserve an already accepted row.
func TestProcessTracesKeepsARefusedRowOutOfTheBatch(t *testing.T) {
	for _, scenario := range []string{"too many tags", "index rule failure", "trace ID out of bounds", "span ID out of bounds", "missing span ID in spec"} {
		t.Run(scenario, func(t *testing.T) {
			repo, stm, table, metadata := newProcessingBatch(t)
			require.NoError(t, processTraces(repo, table, processingRow("span-1"), metadata, nil))
			require.Equal(t, []string{"trace-1"}, table.traces.traceIDs)
			require.Equal(t, []string{"span-1"}, table.traces.spanIDs)
			require.Equal(t, [][]byte{[]byte("span-1")}, table.traces.spans)
			require.Equal(t, []int64{time.Unix(1_800_000_000, 0).UnixNano()}, table.traces.timestamps)
			require.Len(t, table.traces.tags, 1)
			require.Len(t, table.sidxReqsMap["by_time"], 1)
			require.Len(t, table.seriesDocs.docs, 1)
			require.Len(t, table.seriesDocs.docIDsAdded, 1)

			before := &traces{
				traceIDs: slices.Clone(table.traces.traceIDs), spanIDs: slices.Clone(table.traces.spanIDs),
				spans: [][]byte{slices.Clone(table.traces.spans[0])}, timestamps: slices.Clone(table.traces.timestamps),
			}
			var tags []*tagValue
			for _, tag := range table.traces.tags[0] {
				tags = append(tags, &tagValue{tag: tag.tag, value: slices.Clone(tag.value), valueType: tag.valueType})
			}
			before.tags = [][]*tagValue{tags}
			beforeRequests := map[string][]sidx.WriteRequest{"by_time": slices.Clone(table.sidxReqsMap["by_time"])}
			beforeDocs := slices.Clone(table.seriesDocs.docs)
			beforeDocIDs := maps.Clone(table.seriesDocs.docIDsAdded)

			row := processingRow("span-rejected")
			var spec *tracev1.TagSpec
			var errorText string
			switch scenario {
			case "too many tags":
				row.Request.Tags = append(row.Request.Tags, row.Request.Tags[1])
				errorText = "has more tag"
			case "index rule failure":
				// Build a new series and sidx request before failing on the string index key.
				stm.schema.Tags = append(stm.schema.Tags, &databasev1.TraceTagSpec{Name: "label", Type: databasev1.TagType_TAG_TYPE_STRING})
				row.Request.Tags = append(row.Request.Tags, row.Request.Tags[1])
				stm.OnIndexUpdate([]*databasev1.IndexRule{
					{Metadata: &commonv1.Metadata{Name: "by_label_time"}, Tags: []string{"label", "ts"}},
					{Metadata: &commonv1.Metadata{Name: "by_label"}, Tags: []string{"label"}},
				})
				errorText = "unsupported tag value type: label"
			case "trace ID out of bounds":
				row.Request.Tags = row.Request.Tags[:1]
				errorText = "trace ID and span ID are at 1 and 2"
			case "span ID out of bounds":
				row.Request.Tags = row.Request.Tags[:2]
				errorText = "trace ID and span ID are at 1 and 2"
			case "missing span ID in spec":
				spec = &tracev1.TagSpec{TagNames: []string{"ts", "trace_id"}}
				row.Request.Tags = row.Request.Tags[:2]
				errorText = "tag span_id not found in spec"
			}
			require.NotPanics(t, func() {
				err := processTraces(repo, table, row, metadata, spec)
				require.ErrorContains(t, err, errorText)
			})
			require.Equal(t, before, table.traces, "all columns must retain the accepted row")
			require.Equal(t, beforeRequests, table.sidxReqsMap)
			require.Equal(t, beforeDocs, table.seriesDocs.docs)
			require.Equal(t, beforeDocIDs, table.seriesDocs.docIDsAdded)
		})
	}
}

func TestProcessTracesDeduplicatesSeriesAcrossRulesAndRows(t *testing.T) {
	repo, stm, table, metadata := newProcessingBatch(t)
	stm.OnIndexUpdate([]*databasev1.IndexRule{
		{Metadata: &commonv1.Metadata{Name: "by_time"}, Tags: []string{"ts"}},
		{Metadata: &commonv1.Metadata{Name: "also_by_time"}, Tags: []string{"ts"}},
	})
	for _, spanID := range []string{"span-1", "span-2"} {
		require.NoError(t, processTraces(repo, table, processingRow(spanID), metadata, nil))
	}
	require.Equal(t, []string{"trace-1", "trace-1"}, table.traces.traceIDs)
	require.Equal(t, []string{"span-1", "span-2"}, table.traces.spanIDs)
	require.Equal(t, [][]byte{[]byte("span-1"), []byte("span-2")}, table.traces.spans)
	require.Len(t, table.traces.timestamps, 2)
	require.Len(t, table.traces.tags, 2)
	require.Len(t, table.seriesDocs.docs, 1)
	require.Len(t, table.seriesDocs.docIDsAdded, 1)
	for _, name := range []string{"by_time", "also_by_time"} {
		requests := table.sidxReqsMap[name]
		require.Len(t, requests, 2, "series deduplication must retain every index write")
		for _, request := range requests {
			require.Equal(t, table.seriesDocs.docs[0].DocID, uint64(request.SeriesID))
			require.Equal(t, time.Unix(1_800_000_000, 0).UnixNano(), request.Key)
			require.Equal(t, append([]byte{byte(idFormatV1)}, []byte("trace-1")...), request.Data)
		}
	}
}

func TestBuildRowTagsTimestampCardinality(t *testing.T) {
	resource, ok := (dropRepository{}).LoadResource(&commonv1.Metadata{Group: heldGroup, Name: withIDs})
	require.True(t, ok)
	stm := resource.Delegated().(*trace)
	row := processingRow("span-1")
	tags, _, timestamps := buildRowTags(stm, row.Request, nil)
	for _, tag := range tags {
		releaseTagValue(tag)
	}
	require.Equal(t, []int64{time.Unix(1_800_000_000, 0).UnixNano()}, timestamps)

	// Partial-tag writes can omit the timestamp; keep their existing zero-timestamp result.
	row.Request.Tags = row.Request.Tags[1:]
	specMap := map[string]int{"trace_id": 0, "span_id": 1}
	tags, _, timestamps = buildRowTags(stm, row.Request, specMap)
	for _, tag := range tags {
		releaseTagValue(tag)
	}
	require.Empty(t, timestamps)
}
