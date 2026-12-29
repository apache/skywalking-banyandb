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
	"io"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	vtrace "github.com/apache/skywalking-banyandb/pkg/query/vectorized/trace"
	resourceSchema "github.com/apache/skywalking-banyandb/pkg/schema"
)

func TestBuildSidxTagsSkipsBinaryData(t *testing.T) {
	tags := []*tagValue{
		{tag: "service", valueType: pbv1.ValueTypeStr, value: []byte("svc")},
		{tag: "duration", valueType: pbv1.ValueTypeInt64, value: convert.Int64ToBytes(42)},
		{tag: "data", valueType: pbv1.ValueTypeBinaryData, value: []byte{0x01, 0x02, 0x03}},
		{tag: "labels", valueType: pbv1.ValueTypeStrArr, valueArr: [][]byte{[]byte("a"), []byte("b")}},
		{tag: "null_data", valueType: pbv1.ValueTypeBinaryData},
	}

	got := buildSidxTags(tags)

	require.Equal(t, []sidx.Tag{
		{Name: "service", Value: []byte("svc"), ValueType: pbv1.ValueTypeStr},
		{Name: "duration", Value: convert.Int64ToBytes(42), ValueType: pbv1.ValueTypeInt64},
		{Name: "labels", ValueArr: [][]byte{[]byte("a"), []byte("b")}, ValueType: pbv1.ValueTypeStrArr},
	}, got)
}

// binaryTagRepository serves a single trace whose schema carries a binary tag.
type binaryTagRepository struct {
	resourceSchema.Repository
	tr *trace
}

func (r binaryTagRepository) LoadResource(metadata *commonv1.Metadata) (resourceSchema.Resource, bool) {
	if metadata.GetGroup() != r.tr.group || metadata.GetName() != r.tr.name {
		return nil, false
	}
	return traceResource{t: r.tr}, true
}

// TestProcessTracesOmitsBinaryTagFromSidxRequests writes a span carrying a binary tag through
// the production write path, checks that the binary tag reaches core storage but none of the
// secondary-index requests, and then reads it back through an ordered (sidx-driven) query
// projecting the binary tag.
func TestProcessTracesOmitsBinaryTagFromSidxRequests(t *testing.T) {
	const (
		groupName = "binary-tag-sidx"
		traceName = "binary-tag-sidx"
		indexName = "duration_idx"
		traceID   = "trace-with-binary"
		spanID    = "span-with-binary"
	)
	binaryPayload := []byte{0xde, 0xad, 0xbe, 0xef}

	fixture := newCrossSegmentFixture(t, groupName)
	defer fixture.cleanup()

	tr := &trace{
		pm:         protector.Nop{},
		name:       traceName,
		group:      groupName,
		vectorized: vtrace.VectorizedConfig{BatchSize: 10, QueryMemoryMiB: 100},
		schema: &databasev1.Trace{
			Metadata: &commonv1.Metadata{Name: traceName, Group: groupName},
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
	repo := &schemaRepo{Repository: binaryTagRepository{tr: tr}}

	ts := fixture.boundary.Add(-30 * time.Second)
	seg, err := fixture.tsdb.CreateSegmentIfNotExist(ts)
	require.NoError(t, err)
	defer seg.DecRef()
	tst, err := seg.CreateTSTableIfNotExist(common.ShardID(0))
	require.NoError(t, err)
	et := &tracesInTable{
		timeRange:   seg.GetTimeRange(),
		tsTable:     tst,
		traces:      generateTraces(),
		segment:     seg,
		sidxReqsMap: make(map[string][]sidx.WriteRequest),
		seriesDocs: seriesDoc{
			docs:        make(index.Documents, 0),
			docIDsAdded: make(map[uint64]struct{}),
		},
	}
	et.traces.reset()
	defer releaseTraces(et.traces)

	writeEvent := &tracev1.InternalWriteRequest{Request: &tracev1.WriteRequest{
		Metadata: tr.schema.GetMetadata(),
		Tags: []*modelv1.TagValue{
			{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: traceID}}},
			{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: spanID}}},
			{Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(ts)}},
			{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: 999}}},
			{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "svc"}}},
			{Value: &modelv1.TagValue_BinaryData{BinaryData: binaryPayload}},
		},
		Span: []byte(spanID),
	}}
	require.NoError(t, processTraces(repo, et, writeEvent, tr.schema.GetMetadata(), nil))

	// Core storage keeps the binary tag.
	require.Len(t, et.traces.tags, 1)
	coreTags := make(map[string]pbv1.ValueType, len(et.traces.tags[0]))
	for _, tv := range et.traces.tags[0] {
		coreTags[tv.tag] = tv.valueType
	}
	require.Equal(t, pbv1.ValueTypeBinaryData, coreTags["data"], "core storage must keep the binary tag")

	// No secondary-index request carries the binary tag.
	reqs := et.sidxReqsMap[indexName]
	require.Len(t, reqs, 1)
	sidxTagNames := make([]string, 0, len(reqs[0].Tags))
	for _, tag := range reqs[0].Tags {
		require.NotEqual(t, pbv1.ValueTypeBinaryData, tag.ValueType, "sidx tag %q must not be binary", tag.Name)
		sidxTagNames = append(sidxTagNames, tag.Name)
	}
	require.ElementsMatch(t, []string{"timestamp", "service"}, sidxTagNames)

	// Flush the write the same way writeCallback.Rev does.
	sidxInstance, err := tst.getOrCreateSidx(indexName)
	require.NoError(t, err)
	minTS, maxTS := et.timeRange.Start.UnixNano(), et.timeRange.End.UnixNano()
	memPart, err := sidxInstance.ConvertToMemPart(reqs, et.timeRange.Start.UnixNano(), &minTS, &maxTS)
	require.NoError(t, err)
	require.NoError(t, seg.IndexDB().Update(et.seriesDocs.docs))
	tst.mustAddTraces(et.traces, map[string]*sidx.MemPart{indexName: memPart})

	// The ordered query is served by the sidx and still returns the binary tag from core storage.
	timeRange := fixture.narrowRange()
	result, err := tr.Query(context.Background(), model.TraceQueryOptions{
		Name:          traceName,
		Entities:      [][]*modelv1.TagValue{{}},
		Order:         &index.OrderBy{Index: durationIndexRule, Sort: modelv1.Sort_SORT_DESC},
		TimeRange:     &timeRange,
		MinVal:        math.MinInt64,
		MaxVal:        math.MaxInt64,
		TagProjection: &model.TagProjection{Names: []string{"service", "data"}},
	})
	require.NoError(t, err)
	require.NotNil(t, result)
	defer result.Release()

	got := collectResults(t, result)
	require.Len(t, got, 1)
	require.Equal(t, traceID, got[0].TID)
	var binaryValues []*modelv1.TagValue
	for _, tag := range got[0].Tags {
		if tag.Name == "data" {
			binaryValues = tag.Values
		}
	}
	require.Len(t, binaryValues, 1, "the projected binary tag must be returned from core storage")
	require.Equal(t, binaryPayload, binaryValues[0].GetBinaryData())
}

// tsdbGroup is a group that only supplies its database.
type tsdbGroup struct {
	resourceSchema.Group
	db io.Closer
}

func (g tsdbGroup) SupplyTSDB() io.Closer { return g.db }

// tsdbRepository serves one trace, stored in db.
type tsdbRepository struct {
	processingRepository
	db io.Closer
}

func (r tsdbRepository) LoadGroup(name string) (resourceSchema.Group, bool) {
	return tsdbGroup{db: r.db}, name == heldGroup
}

// TestWriteDoesNotRewriteAKnownSeries writes spans of one series in several batches. Replacing the unchanged series with every
// batch would hold up all other writes of the group, as the index applies one batch after the other.
func TestWriteDoesNotRewriteAKnownSeries(t *testing.T) {
	fixture := newCrossSegmentFixture(t, heldGroup)
	defer fixture.cleanup()
	_, stm, _, _ := newProcessingBatch(t) //nolint:dogsled // only the trace is needed
	w := &writeCallback{
		l:          logger.GetLogger("test-trace-write"),
		schemaRepo: &schemaRepo{Repository: tsdbRepository{processingRepository: processingRepository{trace: stm}, db: fixture.tsdb}},
	}
	written := fixture.boundary.Add(time.Hour)
	write := func(spanID string) (series, size int64) {
		row := processingRow(spanID)
		row.Request.Tags[0] = &modelv1.TagValue{Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(written)}}
		recorder := common.NewWriteRecorder(time.Time{})
		w.Rev(common.WithWriteRecorder(context.Background(), recorder), bus.NewMessage(1, []any{row}))
		require.Empty(t, recorder.Failures())
		require.Empty(t, recorder.RowFailures())
		segment, err := fixture.tsdb.CreateSegmentIfNotExist(written)
		require.NoError(t, err)
		defer segment.DecRef()
		return segment.IndexDB().Stats()
	}
	series, size := write("span-1")
	require.Equal(t, int64(1), series)
	require.Positive(t, size)
	for _, spanID := range []string{"span-2", "span-3"} {
		seriesAfter, sizeAfter := write(spanID)
		require.Equal(t, series, seriesAfter)
		require.Equal(t, size, sizeAfter, "a batch of a known series must not write to the series index")
	}
}
