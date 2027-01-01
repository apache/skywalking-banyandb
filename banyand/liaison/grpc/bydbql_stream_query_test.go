// Licensed to the Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with this work for additional
// information regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file except
// in compliance with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed
// under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
// CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package grpc

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcmetadata "google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"

	"github.com/apache/skywalking-banyandb/api/data"
	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bydbql"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

const (
	traceStatement  = "SELECT () FROM TRACE t IN g TIME > '-15m'"
	streamStatement = "SELECT trace_id, duration FROM STREAM s IN g TIME > '-15m'"
)

// newBydbQLStreamHarness serves BydbQL over scripted trace, measure and stream queries.
func newBydbQLStreamHarness(t *testing.T, step pointStep, script func(context.Context, func(any) error) error,
	opts ...grpclib.ServerOption,
) *streamQueryHarness {
	t.Helper()
	return newBydbQLStreamHarnessWith(t, nil, step, script, numberedElements(1, 10), opts...)
}

func newBydbQLStreamHarnessWith(t *testing.T, m *metrics, step pointStep,
	traceScript, streamScript func(context.Context, func(any) error) error, opts ...grpclib.ServerOption,
) *streamQueryHarness {
	t.Helper()
	if m == nil {
		m = newBypassMetrics()
	}
	repo := newEmptyEntityRepo()
	for _, group := range []string{"g", "h"} {
		measure := minimalMeasure(group, "m", 1)
		measure.Fields = []*databasev1.FieldSpec{{Name: "value", FieldType: databasev1.FieldType_FIELD_TYPE_INT}}
		repo.OnAddOrUpdate(measureAddEvent(measure))
		repo.traceMap[identity{group: group, name: "t"}] = &databasev1.Trace{
			Metadata: &commonv1.Metadata{Group: group, Name: "t"}, TraceIdTagName: "trace_id",
			Tags: []*databasev1.TraceTagSpec{{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING}},
		}
		repo.streamMap[identity{group: group, name: "s"}] = &databasev1.Stream{
			Metadata: &commonv1.Metadata{Group: group, Name: "s"},
			TagFamilies: []*databasev1.TagFamilySpec{{
				Name: "searchable",
				Tags: []*databasev1.TagSpec{
					{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
					{Name: "service_id", Type: databasev1.TagType_TAG_TYPE_STRING},
					{Name: "duration", Type: databasev1.TagType_TAG_TYPE_INT},
				},
			}},
		}
	}
	ctrl := gomock.NewController(t)
	property := schema.NewMockProperty(ctrl)
	property.EXPECT().GetProperty(gomock.Any(), gomock.Any()).Return(&databasev1.Property{}, nil).AnyTimes()
	topN := schema.NewMockTopNAggregation(ctrl)
	topN.EXPECT().GetTopNAggregation(gomock.Any(), gomock.Any()).Return(&databasev1.TopNAggregation{
		SourceMeasure: &commonv1.Metadata{Group: "g", Name: "m"},
	}, nil).AnyTimes()
	registry := metadata.NewMockRepo(ctrl)
	registry.EXPECT().PropertyRegistry().Return(property).AnyTimes()
	registry.EXPECT().TopNAggregationRegistry().Return(topN).AnyTimes()
	var measures *measureStreamHarness
	streamScan := &scriptedStreamScan{script: streamScript}
	h := newStreamQueryHarnessWith(t, traceScript, func(server *grpclib.Server, traces *traceService) {
		log := logger.GetLogger("bydbql-stream-test")
		measures = newScriptedMeasureService(t, repo, step, traces.queryBudget)
		streamPipeline := queue.Local()
		require.NoError(t, streamPipeline.SubscribeStream(data.TopicStreamQuery, streamScan))
		streams := &streamService{
			discoveryService: &discoveryService{groupRepo: traces.groupRepo, entityRepo: repo},
			metrics:          m,
			broadcaster:      streamPipeline,
			queryBudget:      traces.queryBudget,
			l:                log,
		}
		bydbqlv1.RegisterBydbQLServiceServer(server, &bydbQLService{
			metrics: m, l: log, cache: newPreparedCache(16, 1<<20, m),
			streamSvc: streams, traceSvc: traces, measureSvc: measures.svc,
			transformer: bydbql.NewTransformerWithSource(registry, &entityRepoSchemaSource{measures: repo, streams: repo, traces: repo}),
		})
	}, opts...)
	h.measures = measures
	h.streamScan = streamScan
	return h
}

// bydbQLStreamed is everything a client got, checked against the event grammar.
type bydbQLStreamed struct {
	streamEnds
	// header is the BydbQL header around the one of streamEnds.
	header     *bydbqlv1.StreamQueryHeader
	traces     []*tracev1.Trace
	elements   []*streamv1.Element
	dataPoints []*measurev1.DataPoint
	versions   []int64
	chunks     []*bydbqlv1.StreamQueryResponse
	progress   int
}

func (r *bydbQLStreamed) traceIDs() []string {
	ids := []string{}
	for _, tr := range r.traces {
		ids = append(ids, tr.GetTraceId())
	}
	return ids
}

func (r *bydbQLStreamed) elementIDs() []string {
	ids := []string{}
	for _, el := range r.elements {
		ids = append(ids, el.GetElementId())
	}
	return ids
}

// bydbQLEvent is a BydbQL event with the header walkStream reads.
type bydbQLEvent struct{ *bydbqlv1.StreamQueryResponse }

func (e bydbQLEvent) GetHeader() *modelv1.StreamHeader {
	return e.StreamQueryResponse.GetHeader().GetHeader()
}

func streamBydbQL(ctx context.Context, t *testing.T, h *streamQueryHarness, req *bydbqlv1.StreamQueryRequest) *bydbQLStreamed {
	t.Helper()
	stream, err := bydbqlv1.NewBydbQLServiceClient(h.conn).StreamQuery(ctx, req)
	require.NoError(t, err)
	out := &bydbQLStreamed{}
	recv := func() (bydbQLEvent, error) {
		event, recvErr := stream.Recv()
		return bydbQLEvent{event}, recvErr
	}
	rows := func(e bydbQLEvent) int {
		return len(e.GetTraceChunk().GetTraces()) + len(e.GetStreamChunk().GetElements()) + len(e.GetMeasureChunk().GetDataPoints())
	}
	walkStream(t, &out.streamEnds, recv, rows, func(e bydbQLEvent) {
		if header := e.StreamQueryResponse.GetHeader(); header != nil {
			out.header = header
		}
		if e.GetProgress() != nil {
			out.progress++
		}
		if rows(e) == 0 {
			return
		}
		out.chunks = append(out.chunks, e.StreamQueryResponse)
		out.traces = append(out.traces, e.GetTraceChunk().GetTraces()...)
		out.elements = append(out.elements, e.GetStreamChunk().GetElements()...)
		out.dataPoints = append(out.dataPoints, e.GetMeasureChunk().GetDataPoints()...)
		for _, point := range e.GetMeasureChunk().GetDataPoints() {
			out.versions = append(out.versions, point.GetVersion())
		}
	})
	return out
}

func bydbQLStreamRequest(statement string, params ...*modelv1.TagValue) *bydbqlv1.StreamQueryRequest {
	return &bydbqlv1.StreamQueryRequest{Query: &bydbqlv1.QueryRequest{Query: statement, Params: params}}
}

func bydbqlIntParam(v int64) *modelv1.TagValue {
	return &modelv1.TagValue{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: v}}}
}

func TestBydbQLStreamQueryCompletion(t *testing.T) {
	const (
		exhausted    = modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED
		limitReached = modelv1.StreamCompletion_STREAM_COMPLETION_LIMIT_REACHED
	)
	for _, tc := range []struct {
		name      string
		statement string
		params    []*modelv1.TagValue
		available int
		want      int
		effective uint64
		offset    uint32
		complete  modelv1.StreamCompletion
	}{
		{name: "empty result", statement: traceStatement + " LIMIT 5", effective: 5, complete: exhausted},
		{name: "below the limit", statement: traceStatement + " LIMIT 5", available: 4, want: 4, effective: 5, complete: exhausted},
		{name: "above the limit", statement: traceStatement + " LIMIT 5", available: 9, want: 5, effective: 5, complete: limitReached},
		{name: "omitted limit", statement: traceStatement, available: 30, want: 20, effective: 20, complete: limitReached},
		{
			name: "bound limit and offset", statement: traceStatement + " LIMIT ? OFFSET ?", params: []*modelv1.TagValue{bydbqlIntParam(3), bydbqlIntParam(2)},
			available: 9, want: 3, effective: 3, offset: 2, complete: limitReached,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newBydbQLStreamHarness(t, nil, numberedTraces(tc.available, 10))
			got := streamBydbQL(t.Context(), t, h, bydbQLStreamRequest(tc.statement, tc.params...))
			require.NoError(t, got.err)
			require.Equal(t, numberedIDs(tc.want), got.traceIDs())
			require.Equal(t, bydbqlv1.StreamQueryResultType_STREAM_QUERY_RESULT_TYPE_TRACE, got.header.GetResultType())
			require.Equal(t, queryEquivalent, got.header.GetHeader().GetResultSemantics())
			require.Equal(t, tc.effective, got.header.GetHeader().GetEffectiveLimit())
			require.False(t, got.header.GetHeader().GetShortCircuit())
			require.Equal(t, tc.complete, got.trailer.GetCompletion())
			require.Equal(t, uint64(tc.want), got.trailer.GetStats().GetRows())
			require.Equal(t, tc.offset, h.scan.request.Load().GetOffset())
		})
	}
}

// The chunk bounds and the byte counts are those of the BydbQL response.
func TestBydbQLStreamQueryChunks(t *testing.T) {
	h := newBydbQLStreamHarness(t, nil, numberedTraces(20, 300))
	for _, options := range []*modelv1.StreamOptions{nil, {MaxChunkRows: 1}, {MaxChunkRows: 7}, {MaxChunkBytes: 1 << 10}, {MaxChunkBytes: 64 << 10}} {
		req := bydbQLStreamRequest(traceStatement + " LIMIT 100")
		req.Options = options
		got := streamBydbQL(t.Context(), t, h, req)
		require.NoError(t, got.err)
		require.Equal(t, numberedIDs(20), got.traceIDs())
		effective := got.header.GetHeader().GetEffectiveOptions()
		var bytes uint64
		for _, chunk := range got.chunks {
			size := uint64(proto.Size(chunk))
			bytes += size
			require.LessOrEqual(t, len(chunk.GetTraceChunk().GetTraces()), int(effective.GetMaxChunkRows()))
			require.LessOrEqual(t, size, effective.GetMaxChunkBytes())
		}
		require.Equal(t, bytes, got.trailer.GetStats().GetBytes())
		require.Equal(t, uint64(len(got.chunks)), got.trailer.GetStats().GetChunks())
	}
}

func TestBydbQLStreamQueryKeepsTheTraceSemantics(t *testing.T) {
	h := newBydbQLStreamHarness(t, nil, func(ctx context.Context, send func(any) error) error {
		if err := send(&executor.StreamPlan{Semantics: equalKeyRuns}); err != nil {
			return err
		}
		for range 2 {
			if err := send(streamedTrace("split", 10)); err != nil {
				return err
			}
		}
		return ctx.Err()
	})
	got := streamBydbQL(t.Context(), t, h, bydbQLStreamRequest(traceStatement+" WITH QUERY_TRACE, EXCLUDE_SPAN"))
	require.NoError(t, got.err)
	require.Equal(t, equalKeyRuns, got.header.GetHeader().GetResultSemantics())
	require.Equal(t, []string{"split", "split"}, got.traceIDs(), "the entries of a split trace are not merged")
	for _, tr := range got.traces {
		require.Empty(t, tr.GetSpans()[0].GetSpan())
		require.Equal(t, "split-span", tr.GetSpans()[0].GetSpanId())
	}
	require.True(t, h.scan.request.Load().GetExcludeSpan())
	require.NotNil(t, got.trailer.GetTraceQueryResult())
}

// LIMIT 0 asks for no row. The native limit of zero would be the default instead.
func TestBydbQLStreamQueryLimitZero(t *testing.T) {
	for _, tc := range []struct {
		name      string
		statement string
		params    []*modelv1.TagValue
		traced    bool
	}{
		{name: "literal", statement: traceStatement + " LIMIT 0"},
		{name: "bound", statement: traceStatement + " LIMIT ?", params: []*modelv1.TagValue{bydbqlIntParam(0)}},
		{name: "offset beyond the window", statement: traceStatement + " LIMIT 0 OFFSET 200000"},
		{name: "traced", statement: traceStatement + " WITH QUERY_TRACE LIMIT 0", traced: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newBydbQLStreamHarness(t, nil, numberedTraces(5, 10))
			got := streamBydbQL(t.Context(), t, h, bydbQLStreamRequest(tc.statement, tc.params...))
			require.NoError(t, got.err)
			require.Zero(t, h.scan.calls.Load(), "nothing may be scanned")
			require.Equal(t, bydbqlv1.StreamQueryResultType_STREAM_QUERY_RESULT_TYPE_TRACE, got.header.GetResultType())
			require.True(t, got.header.GetHeader().GetShortCircuit())
			require.Zero(t, got.header.GetHeader().GetEffectiveLimit())
			require.Empty(t, got.chunks)
			require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_SHORT_CIRCUITED, got.trailer.GetCompletion())
			require.Zero(t, got.trailer.GetStats().GetRows())
			require.Equal(t, tc.traced, got.trailer.GetTraceQueryResult() != nil)
		})
	}
}

func TestBydbQLStreamQueryRejectsBeforeTheHeader(t *testing.T) {
	window := bydbQLStreamRequest(traceStatement)
	window.Options = &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{}}
	streamIndexWindow := bydbQLStreamRequest(streamStatement + " ORDER BY duration ASC")
	streamIndexWindow.Options = &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: 100}}
	streamIndexWindowEmpty := bydbQLStreamRequest(streamStatement + " ORDER BY duration ASC LIMIT 0")
	streamIndexWindowEmpty.Options = &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: 100}}
	for _, tc := range []struct {
		request *bydbqlv1.StreamQueryRequest
		name    string
		message string
		code    codes.Code
	}{
		{name: "no query", request: &bydbqlv1.StreamQueryRequest{}, code: codes.InvalidArgument},
		{name: "syntax", request: bydbQLStreamRequest("NOT A QUERY"), code: codes.InvalidArgument, message: "failed to parse query"},
		{name: "missing parameter", request: bydbQLStreamRequest(traceStatement + " LIMIT ?"), code: codes.InvalidArgument, message: "failed to bind parameters"},
		{name: "deduplication window", request: window, code: codes.InvalidArgument, message: "stream_deduplication_window"},
		{name: "stream index order with deduplication window", request: streamIndexWindow, code: codes.InvalidArgument, message: "stream_deduplication_window"},
		{name: "stream index order LIMIT 0 with deduplication window", request: streamIndexWindowEmpty, code: codes.InvalidArgument, message: "stream_deduplication_window"},
		{name: "limit window", request: bydbQLStreamRequest(traceStatement + " LIMIT 100000 OFFSET 1"), code: codes.InvalidArgument, message: "maximum window"},
		{name: "stream limit window", request: bydbQLStreamRequest(streamStatement + " LIMIT 100000 OFFSET 1"), code: codes.InvalidArgument, message: "maximum window"},
		{
			name: "limit window of a plan", request: bydbQLStreamRequest("SELECT svc AS s FROM MEASURE m IN g TIME > '-15m' LIMIT 100000 OFFSET 1"),
			code: codes.InvalidArgument, message: "maximum window",
		},
		{name: "property", request: bydbQLStreamRequest("SELECT * FROM PROPERTY p IN g"), code: codes.Unimplemented, message: "property"},
		{
			name: "topn", request: bydbQLStreamRequest("SHOW TOP 3 FROM MEASURE ranked IN g TIME > '-15m' AGGREGATE BY SUM ORDER BY DESC"),
			code: codes.Unimplemented, message: "topn",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newBydbQLStreamHarness(t, numberedPoints(3), numberedTraces(1, 10))
			got := streamBydbQL(t.Context(), t, h, tc.request)
			require.Equal(t, tc.code, status.Code(got.err), "%v", got.err)
			require.Contains(t, status.Convert(got.err).Message(), tc.message)
			require.Nil(t, got.header)
			require.Zero(t, h.scan.calls.Load())
			require.Zero(t, h.streamScan.calls.Load())
		})
	}
}

// A plain measure statement streams the rows of its request in measure chunks, with the default limit of its request.
func TestBydbQLStreamQueryMeasureRows(t *testing.T) {
	h := newBydbQLStreamHarness(t, numberedPoints(3), numberedTraces(1, 10))
	request := bydbQLStreamRequest("SELECT svc FROM MEASURE m IN g TIME > '-15m'")
	request.Options = &modelv1.StreamOptions{MaxChunkRows: 2}
	got := streamBydbQL(t.Context(), t, h, request)
	require.NoError(t, got.err)
	require.Equal(t, bydbqlv1.StreamQueryResultType_STREAM_QUERY_RESULT_TYPE_MEASURE, got.header.GetResultType())
	require.EqualValues(t, documentedMeasureLimit, got.header.GetHeader().GetEffectiveLimit())
	require.Equal(t, versions(3), got.versions)
	require.Len(t, got.chunks, 2)
	require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED, got.trailer.GetCompletion())
}

// A plain statement reads LIMIT 0 as the default limit, as BydbQLService.Query does.
func TestBydbQLStreamQueryMeasureRowsLimitZero(t *testing.T) {
	h := newBydbQLStreamHarness(t, numberedPoints(3), nil)
	got := streamBydbQL(t.Context(), t, h, bydbQLStreamRequest("SELECT svc FROM MEASURE m IN g TIME > '-15m' LIMIT 0"))
	require.NoError(t, got.err)
	require.EqualValues(t, documentedMeasureLimit, got.header.GetHeader().GetEffectiveLimit())
	require.Equal(t, versions(3), got.versions)
}

// A statement with a plan and LIMIT 0 is answered with its type and no row, without a scan, as BydbQLService.Query does.
func TestBydbQLStreamQueryMeasurePlanLimitZero(t *testing.T) {
	h := newBydbQLStreamHarness(t, numberedPoints(3), numberedTraces(1, 10))
	got := streamBydbQL(t.Context(), t, h, bydbQLStreamRequest("SELECT svc AS s FROM MEASURE m IN g TIME > '-15m' LIMIT 0"))
	require.NoError(t, got.err)
	require.Equal(t, bydbqlv1.StreamQueryResultType_STREAM_QUERY_RESULT_TYPE_MEASURE, got.header.GetResultType())
	require.True(t, got.header.GetHeader().GetShortCircuit())
	require.Zero(t, got.header.GetHeader().GetEffectiveLimit())
	require.Empty(t, got.chunks)
	require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_SHORT_CIRCUITED, got.trailer.GetCompletion())
}

// With no data node, a count distinct still has its zero row, from the stream as from Query: with an alias via the
// plan, without via withEmptyRow.
func TestBydbQLStreamQueryMeasureNoNodeAggregate(t *testing.T) {
	for _, statement := range []string{
		"SELECT COUNT(DISTINCT svc) AS n FROM MEASURE m IN g TIME > '-15m'",
		"SELECT COUNT(DISTINCT svc) FROM MEASURE m IN g TIME > '-15m'",
	} {
		t.Run(statement, func(t *testing.T) {
			h := newBydbQLStreamHarness(t, numberedPoints(3), nil)
			h.measures.svc.broadcaster = noNodeClient{Client: h.measures.svc.broadcaster}
			unary, err := bydbqlv1.NewBydbQLServiceClient(h.conn).Query(t.Context(), &bydbqlv1.QueryRequest{Query: statement})
			require.NoError(t, err)
			want := unary.GetMeasureResult().GetDataPoints()
			require.Len(t, want, 1)
			got := streamBydbQL(t.Context(), t, h, bydbQLStreamRequest(statement))
			require.NoError(t, got.err)
			require.Empty(t, gocmp.Diff(want, got.dataPoints, protocmp.Transform()))
			require.Zero(t, got.trailer.GetStats().GetNodesQueried())
		})
	}
}

// A count distinct has its zero row also when the scan finds nothing, or when no scan can.
func TestBydbQLStreamQueryMeasureZeroRow(t *testing.T) {
	for _, tc := range []struct {
		name      string
		statement string
		scans     int32
	}{
		{name: "empty scan", statement: "SELECT COUNT(DISTINCT svc) FROM MEASURE m IN g TIME > '-15m'", scans: 1},
		{name: "no scan", statement: "SELECT COUNT(DISTINCT svc) AS n FROM MEASURE m IN g TIME > '-15m' WHERE svc = 'a' AND svc = 'b'"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newBydbQLStreamHarness(t, numberedPoints(0), nil)
			got := streamBydbQL(t.Context(), t, h, bydbQLStreamRequest(tc.statement))
			require.NoError(t, got.err)
			require.Len(t, got.dataPoints, 1)
			require.Zero(t, got.dataPoints[0].GetFields()[0].GetValue().GetInt().GetValue())
			require.False(t, got.header.GetHeader().GetShortCircuit())
			require.Equal(t, tc.scans, h.measures.listener.scans.Load())
		})
	}
}

// An aggregate the data nodes can run is pushed down to them.
func TestBydbQLStreamQueryMeasureNativeAggregate(t *testing.T) {
	h := newBydbQLStreamHarness(t, nil, nil)
	h.measures.svc.groupRepo.resourceOpts = map[string]*commonv1.ResourceOpts{"g": {}}
	h.measures.svc.broadcaster = noNodeClient{Client: h.measures.svc.broadcaster}
	got := streamBydbQL(t.Context(), t, h, bydbQLStreamRequest(
		"SELECT COUNT(value) AS n FROM MEASURE m IN g TIME > '-15m' WHERE svc = 'a' WITH QUERY_TRACE"))
	require.NoError(t, got.err)
	require.Len(t, got.dataPoints, 1)
	require.Contains(t, got.trailer.GetTraceQueryResult().String(), "native-aggregate-merge")
}

// The data nodes get what the plan asks of the scan.
func TestBydbQLStreamQueryMeasurePlanReachesTheScan(t *testing.T) {
	h := newBydbQLStreamHarness(t, nil, nil)
	h.measures.result.schema, h.measures.result.batches = svcBatch("a", "b", "a")
	got := streamBydbQL(t.Context(), t, h, bydbQLStreamRequest("SELECT COUNT(DISTINCT svc) AS n FROM MEASURE m IN g TIME > '-15m'"))
	require.NoError(t, got.err)
	require.Len(t, got.dataPoints, 1)
	require.EqualValues(t, 2, got.dataPoints[0].GetFields()[0].GetValue().GetInt().GetValue())
	require.True(t, h.measures.listener.request.Load().SeriesOrder)
}

// A planned statement sorts and limits the scanned rows; without LIMIT it returns them all.
func TestBydbQLStreamQueryMeasurePlanRows(t *testing.T) {
	for _, tc := range []struct {
		name       string
		clause     string
		want       []string
		limit      uint32
		completion modelv1.StreamCompletion
	}{
		{
			name: "limit", clause: " LIMIT 3", want: []string{"e", "d", "c"}, limit: 3,
			completion: modelv1.StreamCompletion_STREAM_COMPLETION_LIMIT_REACHED,
		},
		{
			name: "no limit", want: []string{"e", "d", "c", "b", "a"}, limit: math.MaxUint32,
			completion: modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newBydbQLStreamHarness(t, nil, nil)
			h.measures.result.schema, h.measures.result.batches = svcBatch("b", "e", "a", "d", "c")
			request := bydbQLStreamRequest("SELECT svc FROM MEASURE m IN g TIME > '-15m' ORDER BY svc DESC" + tc.clause)
			request.Options = &modelv1.StreamOptions{MaxChunkRows: 1}
			got := streamBydbQL(t.Context(), t, h, request)
			require.NoError(t, got.err)
			require.EqualValues(t, tc.limit, got.header.GetHeader().GetEffectiveLimit())
			var svcs []string
			for _, point := range got.dataPoints {
				svcs = append(svcs, point.GetTagFamilies()[0].GetTags()[0].GetValue().GetStr().GetValue())
			}
			require.Equal(t, tc.want, svcs)
			require.Len(t, got.chunks, len(tc.want))
			require.Equal(t, tc.completion, got.trailer.GetCompletion())
		})
	}
}

// svcBatch is one scanned batch of the measure m with a row for every svc.
func svcBatch(svcs ...string) (*vectorized.BatchSchema, []*vectorized.RecordBatch) {
	schema := vectorized.NewBatchSchema([]vectorized.ColumnDef{
		{Name: "timestamp", Role: vectorized.RoleTimestamp, Type: vectorized.ColumnTypeInt64},
		{Name: "sid", Role: vectorized.RoleSeriesID, Type: vectorized.ColumnTypeInt64},
		{Name: "version", Role: vectorized.RoleVersion, Type: vectorized.ColumnTypeInt64},
		{Name: "svc", TagFamily: "default", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeString},
	})
	batch := vectorized.NewRecordBatch(schema, len(svcs))
	for row, svc := range svcs {
		batch.Columns[0].(*vectorized.TypedColumn[int64]).Append(int64(row))
		batch.Columns[1].(*vectorized.TypedColumn[int64]).Append(int64(row))
		batch.Columns[2].(*vectorized.TypedColumn[int64]).Append(1)
		batch.Columns[3].(*vectorized.TypedColumn[string]).Append(svc)
	}
	batch.Len = len(svcs)
	return schema, []*vectorized.RecordBatch{batch}
}

// A statement that asks for no row needs no budget, and its offset isn't checked.
func TestBydbQLStreamQueryNoRowIsNotAdmitted(t *testing.T) {
	h := newBydbQLStreamHarness(t, numberedPoints(3), numberedTraces(1, 10))
	spendBudget(t, h.budget)
	for _, statement := range []string{
		traceStatement + " LIMIT 0",
		streamStatement + " LIMIT 0 OFFSET 200000",
		"SELECT svc AS s FROM MEASURE m IN g TIME > '-15m' LIMIT 0 OFFSET 200000",
	} {
		got := streamBydbQL(t.Context(), t, h, bydbQLStreamRequest(statement))
		require.NoError(t, got.err, statement)
		require.True(t, got.header.GetHeader().GetShortCircuit(), statement)
		require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_SHORT_CIRCUITED, got.trailer.GetCompletion(), statement)
	}
}

// spendBudget reserves the whole pool of budget until the test ends, so no query is admitted.
func spendBudget(t *testing.T, budget *protector.QueryBudget) {
	t.Helper()
	for {
		release, err := budget.Reserve(t.Context(), budget.MaxQuery())
		if err != nil {
			break
		}
		t.Cleanup(release)
	}
	_, _, err := budget.AdmitStreamContext(t.Context())
	require.ErrorIs(t, err, protector.ErrQueryResourceExhausted)
}

// Query still answers trace and stream statements as before without invoking the streamed path.
func TestBydbQLQueryStillAnswersUnary(t *testing.T) {
	h := newBydbQLStreamHarness(t, numberedPoints(3), numberedTraces(1, 10))
	client := bydbqlv1.NewBydbQLServiceClient(h.conn)
	traceResp, err := client.Query(t.Context(), &bydbqlv1.QueryRequest{Query: traceStatement + " LIMIT 0"})
	require.NoError(t, err)
	require.NotNil(t, traceResp.GetTraceResult())
	require.Zero(t, h.scan.calls.Load(), "the unary query must not run the streamed one")
	streamResp, err := client.Query(t.Context(), &bydbqlv1.QueryRequest{Query: streamStatement + " LIMIT 0"})
	require.NoError(t, err)
	require.NotNil(t, streamResp.GetStreamResult())
	require.Zero(t, h.streamScan.calls.Load(), "the unary query must not run the streamed one")
}

// Stream statements dispatch to streamSvc, keep BydbQL chunk byte accounting, and forward options, order, offset and trace.
func TestBydbQLStreamQueryStreamRows(t *testing.T) {
	t.Run("default limit", func(t *testing.T) {
		h := newBydbQLStreamHarnessWith(t, nil, nil, nil, numberedElements(25, 10))
		got := streamBydbQL(t.Context(), t, h, bydbQLStreamRequest(streamStatement))
		require.NoError(t, got.err)
		require.Equal(t, numberedElementIDs(20), got.elementIDs())
		require.Equal(t, bydbqlv1.StreamQueryResultType_STREAM_QUERY_RESULT_TYPE_STREAM, got.header.GetResultType())
		require.Equal(t, queryEquivalent, got.header.GetHeader().GetResultSemantics())
		require.EqualValues(t, 20, got.header.GetHeader().GetEffectiveLimit())
		require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_LIMIT_REACHED, got.trailer.GetCompletion())
	})

	t.Run("bound limit offset order trace and chunk bytes", func(t *testing.T) {
		h := newBydbQLStreamHarnessWith(t, nil, nil, nil, func(ctx context.Context, send func(any) error) error {
			if err := numberedElements(9, 300)(ctx, send); err != nil {
				return err
			}
			return send(&streamv1.QueryResponse{Trace: &commonv1.Trace{Spans: []*commonv1.Span{{Message: "node-span"}}}})
		})
		req := bydbQLStreamRequest(streamStatement+" ORDER BY DESC WITH QUERY_TRACE LIMIT ? OFFSET ?", bydbqlIntParam(5), bydbqlIntParam(2))
		req.Options = &modelv1.StreamOptions{MaxChunkBytes: 1 << 10}
		got := streamBydbQL(t.Context(), t, h, req)
		require.NoError(t, got.err)
		require.Equal(t, numberedElementIDs(5), got.elementIDs())
		effective := got.header.GetHeader().GetEffectiveOptions()
		var bytes uint64
		for _, chunk := range got.chunks {
			size := uint64(proto.Size(chunk))
			bytes += size
			require.LessOrEqual(t, size, effective.GetMaxChunkBytes())
		}
		require.Equal(t, bytes, got.trailer.GetStats().GetBytes())
		require.Equal(t, uint64(len(got.chunks)), got.trailer.GetStats().GetChunks())
		sent := h.streamScan.request.Load().GetQuery()
		require.Equal(t, uint32(2), sent.GetOffset())
		require.Equal(t, modelv1.Sort_SORT_DESC, sent.GetOrderBy().GetSort())
		require.NotNil(t, got.trailer.GetTraceQueryResult())
	})

	t.Run("stream_deduplication_window", func(t *testing.T) {
		h := newBydbQLStreamHarnessWith(t, nil, nil, nil, func(_ context.Context, send func(any) error) error {
			if err := send(&executor.StreamPlan{Semantics: streamTimestampWindow}); err != nil {
				return err
			}
			return send(streamedElement("e000", 10))
		})
		req := bydbQLStreamRequest(streamStatement + " ORDER BY ASC")
		req.Options = &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: 123}}
		got := streamBydbQL(t.Context(), t, h, req)
		require.NoError(t, got.err)
		require.Equal(t, []string{"e000"}, got.elementIDs())
		require.Equal(t, streamTimestampWindow, got.header.GetHeader().GetResultSemantics())
		require.Equal(t, uint64(123), got.header.GetHeader().GetEffectiveOptions().GetStreamDeduplicationWindow().GetMaxTimestampDistanceNs())
		require.Equal(t, uint64(123), h.streamScan.request.Load().GetOptions().GetStreamDeduplicationWindow().GetMaxTimestampDistanceNs())
	})
}

// Stream LIMIT 0 short-circuits without scanning while preserving result type, trace and deduplication semantics.
func TestBydbQLStreamQueryStreamLimitZero(t *testing.T) {
	for _, tc := range []struct {
		name      string
		statement string
		params    []*modelv1.TagValue
		traced    bool
		dedup     bool
	}{
		{name: "literal", statement: streamStatement + " LIMIT 0"},
		{
			name: "bound traced with dedup window", statement: streamStatement + " ORDER BY ASC WITH QUERY_TRACE LIMIT ?",
			params: []*modelv1.TagValue{bydbqlIntParam(0)}, traced: true, dedup: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newBydbQLStreamHarnessWith(t, nil, nil, nil, numberedElements(5, 10))
			req := bydbQLStreamRequest(tc.statement, tc.params...)
			if tc.dedup {
				req.Options = &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: 100}}
			}
			got := streamBydbQL(t.Context(), t, h, req)
			require.NoError(t, got.err)
			require.Zero(t, h.streamScan.calls.Load(), "nothing may be scanned")
			require.Equal(t, bydbqlv1.StreamQueryResultType_STREAM_QUERY_RESULT_TYPE_STREAM, got.header.GetResultType())
			require.True(t, got.header.GetHeader().GetShortCircuit())
			require.Zero(t, got.header.GetHeader().GetEffectiveLimit())
			require.Empty(t, got.chunks)
			require.Equal(t, modelv1.StreamCompletion_STREAM_COMPLETION_SHORT_CIRCUITED, got.trailer.GetCompletion())
			require.Equal(t, tc.traced, got.trailer.GetTraceQueryResult() != nil)
			if tc.dedup {
				require.Equal(t, streamTimestampWindow, got.header.GetHeader().GetResultSemantics())
			} else {
				require.Equal(t, queryEquivalent, got.header.GetHeader().GetResultSemantics())
			}
		})
	}
}

func TestBydbQLStreamQueryFailures(t *testing.T) {
	t.Run("the scan fails after a chunk", func(t *testing.T) {
		h := newBydbQLStreamHarness(t, nil, func(ctx context.Context, send func(any) error) error {
			if err := numberedTraces(2, 10)(ctx, send); err != nil {
				return err
			}
			return protector.ErrQueryResourceExhausted
		})
		req := bydbQLStreamRequest(traceStatement)
		req.Options = &modelv1.StreamOptions{MaxChunkRows: 1}
		got := streamBydbQL(t.Context(), t, h, req)
		require.Equal(t, codes.ResourceExhausted, status.Code(got.err), "%v", got.err)
		require.Equal(t, numberedIDs(2), got.traceIDs())
	})
	t.Run("the client cancels", func(t *testing.T) {
		h := newBydbQLStreamHarness(t, nil, func(ctx context.Context, send func(any) error) error {
			if err := numberedTraces(1, 10)(ctx, send); err != nil {
				return err
			}
			<-ctx.Done()
			return ctx.Err()
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		req := bydbQLStreamRequest(traceStatement)
		req.Options = &modelv1.StreamOptions{MaxChunkRows: 1}
		stream, err := bydbqlv1.NewBydbQLServiceClient(h.conn).StreamQuery(ctx, req)
		require.NoError(t, err)
		event, err := stream.Recv()
		require.NoError(t, err)
		require.NotNil(t, event.GetHeader())
		event, err = stream.Recv()
		require.NoError(t, err, "the first trace must arrive while the scan is running")
		require.Equal(t, "t000", event.GetTraceChunk().GetTraces()[0].GetTraceId())
		cancel()
		for err == nil {
			_, err = stream.Recv()
		}
		require.Equal(t, codes.Canceled, status.Code(err))
		h.requireReleased(t)
	})
	t.Run("stream client cancels", func(t *testing.T) {
		h := newBydbQLStreamHarnessWith(t, nil, nil, nil, func(ctx context.Context, send func(any) error) error {
			if err := numberedElements(1, 10)(ctx, send); err != nil {
				return err
			}
			<-ctx.Done()
			return ctx.Err()
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		req := bydbQLStreamRequest(streamStatement)
		req.Options = &modelv1.StreamOptions{MaxChunkRows: 1}
		stream, err := bydbqlv1.NewBydbQLServiceClient(h.conn).StreamQuery(ctx, req)
		require.NoError(t, err)
		event, err := stream.Recv()
		require.NoError(t, err)
		require.NotNil(t, event.GetHeader())
		event, err = stream.Recv()
		require.NoError(t, err, "the first element must arrive while the scan is running")
		require.Equal(t, "e000", event.GetStreamChunk().GetElements()[0].GetElementId())
		cancel()
		for err == nil {
			_, err = stream.Recv()
		}
		require.Equal(t, codes.Canceled, status.Code(err))
		h.requireReleased(t)
	})
}

func TestBydbQLStreamQueryAuthorization(t *testing.T) {
	const (
		bothGroups       = "SELECT () FROM TRACE t IN g, h TIME > '-15m'"
		bothStreamGroups = "SELECT trace_id FROM STREAM s IN g, h TIME > '-15m'"
	)
	for _, tc := range []struct {
		name      string
		policy    string
		user      string
		statement string
		code      codes.Code
	}{
		{name: "RBAC off", policy: streamQueryUsers, user: "writer", statement: bothGroups, code: codes.OK},
		{name: "both groups", policy: streamQueryRBAC, user: "reader", statement: bothGroups, code: codes.OK},
		{name: "stream both groups", policy: streamQueryRBAC, user: "reader", statement: bothStreamGroups, code: codes.OK},
		{name: "no read permission", policy: streamQueryRBAC, user: "writer", statement: traceStatement, code: codes.PermissionDenied},
		{name: "one of two groups", policy: streamQueryRBAC, user: "partial", statement: bothGroups, code: codes.PermissionDenied},
		{name: "stream one of two groups", policy: streamQueryRBAC, user: "partial", statement: bothStreamGroups, code: codes.PermissionDenied},
		{name: "denied LIMIT 0", policy: streamQueryRBAC, user: "partial", statement: bothGroups + " LIMIT 0", code: codes.PermissionDenied},
		{
			name: "denied before unimplemented", policy: streamQueryRBAC, user: "partial",
			statement: "SELECT * FROM PROPERTY p IN g, h", code: codes.PermissionDenied,
		},
		{name: "unknown user", policy: streamQueryRBAC, user: "nobody", statement: traceStatement, code: codes.Unauthenticated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reloader, _ := newStreamQueryReloader(t, tc.policy)
			h := newBydbQLStreamHarness(t, numberedPoints(3), numberedTraces(1, 10),
				grpclib.ChainStreamInterceptor(NewAuthorizationStreamInterceptor(reloader, GlobalMethodPolicies(), nil)))
			ctx := grpcmetadata.AppendToOutgoingContext(t.Context(), "username", tc.user, "password", "secret")
			got := streamBydbQL(ctx, t, h, bydbQLStreamRequest(tc.statement))
			require.Equal(t, tc.code, status.Code(got.err), "%v", got.err)
			if tc.code != codes.OK {
				require.Nil(t, got.header, "a denied query must not disclose a header")
				require.Zero(t, h.scan.calls.Load(), "a denied query must not scan")
				require.Zero(t, h.streamScan.calls.Load(), "a denied query must not scan")
			}
		})
	}
	t.Run("RBAC enabled before the request arrives", func(t *testing.T) {
		reloader, path := newStreamQueryReloader(t, streamQueryUsers)
		require.NoError(t, reloader.Start())
		defer reloader.Stop()
		h := newBydbQLStreamHarness(t, numberedPoints(3), numberedTraces(1, 10), grpclib.ChainStreamInterceptor(
			NewAuthorizationStreamInterceptor(reloader, GlobalMethodPolicies(), nil), enableRBACBeforeRequest(reloader, path)))
		ctx := grpcmetadata.AppendToOutgoingContext(t.Context(), "username", "writer", "password", "secret")
		got := streamBydbQL(ctx, t, h, bydbQLStreamRequest(traceStatement))
		require.Equal(t, codes.PermissionDenied, status.Code(got.err), "%v", got.err)
		require.Zero(t, h.scan.calls.Load())
		require.Zero(t, h.streamScan.calls.Load())
	})
}

// Every admitted call records one decision, under the name of the streaming method, when it is made.
func TestBydbQLStreamQueryRecordsItsDecision(t *testing.T) {
	for _, tc := range []struct {
		name      string
		user      string
		statement string
		labels    string
	}{
		{name: "allowed", user: "partial", statement: traceStatement, labels: "allow,data:read,%,granted"},
		{name: "stream allowed", user: "partial", statement: streamStatement, labels: "allow,data:read,%,granted"},
		{name: "denied", user: "partial", statement: "SELECT () FROM TRACE t IN h TIME > '-15m'", labels: "deny,data:read,%,permission_missing"},
		{name: "parse error", user: "partial", statement: "NOT A QUERY", labels: "allow,data:read,%,granted"},
		{name: "no read permission", user: "writer", statement: traceStatement, labels: "deny,data:read,%,permission_missing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			factory, m := newRecordingMetrics(t)
			reloader, _ := newStreamQueryReloader(t, streamQueryRBAC)
			h := newBydbQLStreamHarnessWith(t, m, nil, numberedTraces(1, 10), numberedElements(1, 10),
				grpclib.ChainStreamInterceptor(NewAuthorizationStreamInterceptor(reloader, GlobalMethodPolicies(), m)))
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			ctx = grpcmetadata.AppendToOutgoingContext(ctx, "username", tc.user, "password", "secret")
			streamBydbQL(ctx, t, h, bydbQLStreamRequest(tc.statement))
			calls := factory.counter("rbac_decisions_total").snapshot()
			require.Len(t, calls, 1)
			require.Equal(t, strings.Replace(tc.labels, "%", "banyandb.bydbql.v1.BydbQLService/StreamQuery", 1), strings.Join(calls[0].labels, ","))
		})
	}
}
