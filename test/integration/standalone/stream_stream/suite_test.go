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

// Package streamstream_test verifies the streamed stream query on a standalone server.
package streamstream_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"

	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/helpers"
	casesstream "github.com/apache/skywalking-banyandb/test/cases/stream"
	stream_test_data "github.com/apache/skywalking-banyandb/test/cases/stream/data"
	integration_standalone "github.com/apache/skywalking-banyandb/test/integration/standalone"
	"github.com/apache/skywalking-banyandb/test/integration/standalone/streamserver"
)

func TestStreamStream(t *testing.T) {
	gomega.RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "Standalone Stream Stream Suite", ginkgo.Label(integration_standalone.Labels...))
}

var gatewayAddr string

var _ = ginkgo.BeforeSuite(func() {
	var shared helpers.SharedContext
	shared, gatewayAddr = streamserver.Start()
	// The stream cases register their unary table themselves, so it runs on this server as well.
	casesstream.SharedContext = shared
})

var _ = casesstream.RegisterStreamTable("Streaming Streams (standalone)")

type gatewayHeader struct {
	EffectiveOptions *struct {
		StreamDeduplicationWindow *struct {
			MaxTimestampDistanceNs string `json:"maxTimestampDistanceNs"`
		} `json:"streamDeduplicationWindow"`
	} `json:"effectiveOptions"`
	ResultSemantics string `json:"resultSemantics"`
	ShortCircuit    bool   `json:"shortCircuit"`
}

type gatewayChunk struct {
	Elements []struct {
		ElementID string `json:"elementId"`
		Timestamp string `json:"timestamp"`
	} `json:"elements"`
}

type streamGatewayEvent struct {
	Error *struct {
		Message string `json:"message"`
		Code    int    `json:"code"`
	} `json:"error"`
	Result struct {
		Header  *gatewayHeader `json:"header"`
		Chunk   *gatewayChunk  `json:"chunk"`
		Trailer *struct {
			Completion string `json:"completion"`
		} `json:"trailer"`
	} `json:"result"`
}

type bydbQLGatewayEvent struct {
	Error *struct {
		Message string `json:"message"`
		Code    int    `json:"code"`
	} `json:"error"`
	Result struct {
		Header *struct {
			Header     *gatewayHeader `json:"header"`
			ResultType string         `json:"resultType"`
		} `json:"header"`
		StreamChunk *gatewayChunk `json:"streamChunk"`
		Trailer     *struct {
			Completion string `json:"completion"`
		} `json:"trailer"`
	} `json:"result"`
}

func postJSONStream[E any](path string, payload any) (int, []E) {
	body, err := json.Marshal(payload)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	target := url.URL{Scheme: "http", Host: gatewayAddr, Path: path}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(body))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	response, err := client.Do(request)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	defer response.Body.Close()
	var events []E
	for lines := json.NewDecoder(response.Body); ; {
		var event E
		err = lines.Decode(&event)
		if errors.Is(err, io.EOF) {
			return response.StatusCode, events
		}
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		events = append(events, event)
	}
}

type windowWriteRow struct {
	id     string
	offset time.Duration
}

const windowStreamName = "sw_window"

func createWindowStream() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	reg := databasev1.NewStreamRegistryServiceClient(casesstream.SharedContext.Connection)
	got, err := reg.Get(ctx, &databasev1.StreamRegistryServiceGetRequest{
		Metadata: &commonv1.Metadata{Group: "default", Name: "sw"},
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	cloned := got.GetStream()
	cloned.Metadata = &commonv1.Metadata{Group: "default", Name: windowStreamName}
	_, err = reg.Create(ctx, &databasev1.StreamRegistryServiceCreateRequest{Stream: cloned})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func writeStandaloneElements(base time.Time, serviceID string, rows []windowWriteRow) {
	sendBatch := func(batch []windowWriteRow) {
		gomega.Eventually(func(innerGm gomega.Gomega) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			wc, err := streamv1.NewStreamServiceClient(casesstream.SharedContext.Connection).Write(ctx)
			innerGm.Expect(err).NotTo(gomega.HaveOccurred())
			spec := []*streamv1.TagFamilySpec{
				{Name: "data", TagNames: []string{"data_binary"}},
				{Name: "searchable", TagNames: []string{"trace_id", "state", "service_id", "service_instance_id", "duration"}},
			}
			for i, r := range batch {
				req := &streamv1.WriteRequest{
					MessageId: uint64(i + 1),
					Element: &streamv1.ElementValue{
						ElementId: r.id,
						Timestamp: timestamppb.New(base.Add(r.offset)),
						TagFamilies: []*modelv1.TagFamilyForWrite{
							{Tags: []*modelv1.TagValue{{Value: &modelv1.TagValue_BinaryData{BinaryData: []byte("b")}}}},
							{Tags: []*modelv1.TagValue{
								{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: r.id}}},
								{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: 1}}},
								{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: serviceID}}},
								{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "inst-1"}}},
								{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: int64(i)}}},
							}},
						},
					},
				}
				if i == 0 {
					req.Metadata = &commonv1.Metadata{Group: "default", Name: windowStreamName}
					req.TagFamilySpec = spec
				}
				innerGm.Expect(wc.Send(req)).To(gomega.Succeed())
			}
			innerGm.Expect(wc.CloseSend()).To(gomega.Succeed())
			stream_test_data.ExpectWriteSucceeded(innerGm, wc)
		}, flags.EventuallyTimeout).Should(gomega.Succeed())
	}
	if len(rows) == 0 {
		return
	}
	// Prime the newly created stream's discovery cache with a single atomic write first.
	sendBatch(rows[:1])
	if len(rows) > 1 {
		sendBatch(rows[1:])
	}
}

var _ = ginkgo.Describe("Streamed stream queries and gateway in standalone", ginkgo.Ordered, func() {
	var windowBase time.Time
	const serviceID = "standalone-stream-window-svc"

	ginkgo.BeforeAll(func() {
		// Use a dedicated stream so default/sw cases with MinInt64..MaxInt64 never see window fixtures.
		createWindowStream()
		windowBase = casesstream.SharedContext.BaseTime
		writeStandaloneElements(windowBase, serviceID, []windowWriteRow{
			{id: "win-dup", offset: 0},
			{id: "win-dup", offset: 0},                    // same-ts duplicate
			{id: "win-dup", offset: 5 * time.Millisecond}, // within W=10ms, must not refresh anchor 0
			{id: "win-dup", offset: 10 * time.Millisecond},
			{id: "win-dup", offset: 11 * time.Millisecond}, // outside W=10ms from anchor 0
			{id: "win-uniq", offset: 12 * time.Millisecond},
		})
	})

	windowQuery := func(sort modelv1.Sort, limit, offset uint32) *streamv1.QueryRequest {
		return &streamv1.QueryRequest{
			Groups: []string{"default"},
			Name:   windowStreamName,
			TimeRange: &modelv1.TimeRange{
				Begin: timestamppb.New(windowBase.Add(-time.Minute)),
				End:   timestamppb.New(windowBase.Add(time.Minute)),
			},
			OrderBy: &modelv1.QueryOrder{Sort: sort},
			Criteria: &modelv1.Criteria{
				Exp: &modelv1.Criteria_Condition{
					Condition: &modelv1.Condition{
						Name:  "service_id",
						Op:    modelv1.Condition_BINARY_OP_EQ,
						Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: serviceID}}},
					},
				},
			},
			Projection: &modelv1.TagProjection{
				TagFamilies: []*modelv1.TagProjection_TagFamily{
					{Name: "searchable", Tags: []string{"trace_id"}},
				},
			},
			Limit:  limit,
			Offset: offset,
		}
	}

	ginkgo.It("supports stream_deduplication_window in ASC, DESC, and W=0", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		// Exact query-wide dedup drops all duplicates of win-dup.
		exact, err := stream_test_data.CollectStream(ctx, gomega.Default, casesstream.SharedContext.Connection,
			&streamv1.StreamQueryRequest{Query: windowQuery(modelv1.Sort_SORT_ASC, 10, 0)})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(exact.Header.GetResultSemantics()).To(gomega.Equal(modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT))
		gomega.Expect(exact.Rows).To(gomega.HaveLen(2))

		// W=10ms ASC keeps 0ms, 11ms (win-dup) and 12ms (win-uniq).
		w10 := uint64((10 * time.Millisecond).Nanoseconds())
		ascWin, err := stream_test_data.CollectStream(ctx, gomega.Default, casesstream.SharedContext.Connection,
			&streamv1.StreamQueryRequest{
				Query:   windowQuery(modelv1.Sort_SORT_ASC, 10, 0),
				Options: &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: w10}},
			})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(ascWin.Header.GetResultSemantics()).To(gomega.Equal(modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_STREAM_TIMESTAMP_WINDOW))
		gomega.Expect(ascWin.Header.GetEffectiveOptions().GetStreamDeduplicationWindow().GetMaxTimestampDistanceNs()).To(gomega.Equal(w10))
		var ascOffsets []int64
		for _, el := range ascWin.Rows {
			ascOffsets = append(ascOffsets, el.GetTimestamp().AsTime().Sub(windowBase).Milliseconds())
		}
		gomega.Expect(ascOffsets).To(gomega.Equal([]int64{0, 11, 12}))

		// W=10ms DESC anchors win-dup at 11ms (non-refreshing across 10ms, 5ms), expires at 0ms.
		descWin, err := stream_test_data.CollectStream(ctx, gomega.Default, casesstream.SharedContext.Connection,
			&streamv1.StreamQueryRequest{
				Query:   windowQuery(modelv1.Sort_SORT_DESC, 10, 0),
				Options: &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: w10}},
			})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		var descOffsets []int64
		for _, el := range descWin.Rows {
			descOffsets = append(descOffsets, el.GetTimestamp().AsTime().Sub(windowBase).Milliseconds())
		}
		gomega.Expect(descOffsets).To(gomega.Equal([]int64{12, 11, 0}))

		// W=0 drops only same-timestamp duplicates (0ms once, then 5, 10, 11, 12).
		w0Win, err := stream_test_data.CollectStream(ctx, gomega.Default, casesstream.SharedContext.Connection,
			&streamv1.StreamQueryRequest{
				Query:   windowQuery(modelv1.Sort_SORT_ASC, 10, 0),
				Options: &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: 0}},
			})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		var w0Offsets []int64
		for _, el := range w0Win.Rows {
			w0Offsets = append(w0Offsets, el.GetTimestamp().AsTime().Sub(windowBase).Milliseconds())
		}
		gomega.Expect(w0Offsets).To(gomega.Equal([]int64{0, 5, 10, 11, 12}))

		// Index order + window rejects with InvalidArgument.
		idxReq := windowQuery(modelv1.Sort_SORT_ASC, 10, 0)
		idxReq.OrderBy = &modelv1.QueryOrder{IndexRuleName: "duration", Sort: modelv1.Sort_SORT_ASC}
		_, err = stream_test_data.CollectStream(ctx, gomega.Default, casesstream.SharedContext.Connection,
			&streamv1.StreamQueryRequest{
				Query:   idxReq,
				Options: &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: w10}},
			})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.InvalidArgument))
	})

	ginkgo.It("streams NDJSON over POST /api/v1/stream/data/stream and POST /api/v1/bydbql/query/stream", func() {
		begin := windowBase.Add(-time.Minute).Format(time.RFC3339Nano)
		end := windowBase.Add(time.Minute).Format(time.RFC3339Nano)
		baseQuery := map[string]any{
			"groups":    []string{"default"},
			"name":      windowStreamName,
			"timeRange": map[string]any{"begin": begin, "end": end},
			"criteria": map[string]any{
				"condition": map[string]any{
					"name":  "service_id",
					"op":    "BINARY_OP_EQ",
					"value": map[string]any{"str": map[string]any{"value": serviceID}},
				},
			},
			"projection": map[string]any{
				"tagFamilies": []any{map[string]any{"name": "searchable", "tags": []string{"trace_id"}}},
			},
		}

		// LIMIT_REACHED (limit=1 < 2 unique elements).
		limQuery := mapsClone(baseQuery)
		limQuery["limit"] = 1
		code, events := postJSONStream[streamGatewayEvent]("/api/v1/stream/data/stream", map[string]any{
			"query":   limQuery,
			"options": map[string]any{"maxChunkRows": 1},
		})
		gomega.Expect(code).To(gomega.Equal(http.StatusOK))
		gomega.Expect(events).To(gomega.HaveLen(3))
		gomega.Expect(events[0].Result.Header.ResultSemantics).To(gomega.Equal("STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT"))
		gomega.Expect(events[1].Result.Chunk.Elements).To(gomega.HaveLen(1))
		gomega.Expect(events[2].Result.Trailer.Completion).To(gomega.Equal("STREAM_COMPLETION_LIMIT_REACHED"))

		// EXHAUSTED + stream_deduplication_window.
		winQuery := mapsClone(baseQuery)
		winQuery["limit"] = 10
		w10Str := "10000000"
		code, events = postJSONStream[streamGatewayEvent]("/api/v1/stream/data/stream", map[string]any{
			"query": winQuery,
			"options": map[string]any{
				"maxChunkRows":              1,
				"streamDeduplicationWindow": map[string]any{"maxTimestampDistanceNs": w10Str},
			},
		})
		gomega.Expect(code).To(gomega.Equal(http.StatusOK))
		gomega.Expect(events).To(gomega.HaveLen(5))
		gomega.Expect(events[0].Result.Header.ResultSemantics).To(gomega.Equal("STREAM_RESULT_SEMANTICS_STREAM_TIMESTAMP_WINDOW"))
		gomega.Expect(events[0].Result.Header.EffectiveOptions.StreamDeduplicationWindow.MaxTimestampDistanceNs).To(gomega.Equal(w10Str))
		gomega.Expect(events[4].Result.Trailer.Completion).To(gomega.Equal("STREAM_COMPLETION_EXHAUSTED"))

		// Invalid index order + stream_deduplication_window -> HTTP 400.
		badQuery := mapsClone(baseQuery)
		badQuery["orderBy"] = map[string]any{"indexRuleName": "duration"}
		code, _ = postJSONStream[streamGatewayEvent]("/api/v1/stream/data/stream", map[string]any{
			"query":   badQuery,
			"options": map[string]any{"streamDeduplicationWindow": map[string]any{"maxTimestampDistanceNs": w10Str}},
		})
		gomega.Expect(code).To(gomega.Equal(http.StatusBadRequest))

		// BydbQL stream query on STREAM model: LIMIT 1 (maxChunkRows=1).
		bydbQLParams := []any{
			map[string]any{"timestamp": begin},
			map[string]any{"timestamp": end},
			map[string]any{"str": map[string]any{"value": serviceID}},
		}
		code, qlEvents := postJSONStream[bydbQLGatewayEvent]("/api/v1/bydbql/query/stream", map[string]any{
			"query": map[string]any{
				"query":  fmt.Sprintf("SELECT trace_id FROM STREAM %s IN default TIME BETWEEN ? AND ? WHERE service_id = ? LIMIT 1", windowStreamName),
				"params": bydbQLParams,
			},
			"options": map[string]any{"maxChunkRows": 1},
		})
		gomega.Expect(code).To(gomega.Equal(http.StatusOK))
		gomega.Expect(qlEvents).To(gomega.HaveLen(3))
		gomega.Expect(qlEvents[0].Result.Header.ResultType).To(gomega.Equal("STREAM_QUERY_RESULT_TYPE_STREAM"))
		gomega.Expect(qlEvents[0].Result.Header.Header.ResultSemantics).To(gomega.Equal("STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT"))
		gomega.Expect(qlEvents[1].Result.StreamChunk.Elements).To(gomega.HaveLen(1))
		gomega.Expect(qlEvents[2].Result.Trailer.Completion).To(gomega.Equal("STREAM_COMPLETION_LIMIT_REACHED"))

		// BydbQL stream query: LIMIT 0 short-circuits with zero chunks.
		code, qlEvents = postJSONStream[bydbQLGatewayEvent]("/api/v1/bydbql/query/stream", map[string]any{
			"query": map[string]any{
				"query":  fmt.Sprintf("SELECT trace_id FROM STREAM %s IN default TIME BETWEEN ? AND ? WHERE service_id = ? LIMIT 0", windowStreamName),
				"params": bydbQLParams,
			},
		})
		gomega.Expect(code).To(gomega.Equal(http.StatusOK))
		gomega.Expect(qlEvents).To(gomega.HaveLen(2))
		gomega.Expect(qlEvents[0].Result.Header.ResultType).To(gomega.Equal("STREAM_QUERY_RESULT_TYPE_STREAM"))
		gomega.Expect(qlEvents[0].Result.Header.Header.ShortCircuit).To(gomega.BeTrue())
		gomega.Expect(qlEvents[1].Result.Trailer.Completion).To(gomega.Equal("STREAM_COMPLETION_SHORT_CIRCUITED"))

		// BydbQL stream query: streamDeduplicationWindow.
		code, qlEvents = postJSONStream[bydbQLGatewayEvent]("/api/v1/bydbql/query/stream", map[string]any{
			"query": map[string]any{
				"query":  fmt.Sprintf("SELECT trace_id FROM STREAM %s IN default TIME BETWEEN ? AND ? WHERE service_id = ? ORDER BY ASC LIMIT 10", windowStreamName),
				"params": bydbQLParams,
			},
			"options": map[string]any{
				"maxChunkRows":              1,
				"streamDeduplicationWindow": map[string]any{"maxTimestampDistanceNs": w10Str},
			},
		})
		gomega.Expect(code).To(gomega.Equal(http.StatusOK))
		gomega.Expect(qlEvents).To(gomega.HaveLen(5))
		gomega.Expect(qlEvents[0].Result.Header.ResultType).To(gomega.Equal("STREAM_QUERY_RESULT_TYPE_STREAM"))
		gomega.Expect(qlEvents[0].Result.Header.Header.ResultSemantics).To(gomega.Equal("STREAM_RESULT_SEMANTICS_STREAM_TIMESTAMP_WINDOW"))
		gomega.Expect(qlEvents[0].Result.Header.Header.EffectiveOptions.StreamDeduplicationWindow.MaxTimestampDistanceNs).To(gomega.Equal(w10Str))
		gomega.Expect(qlEvents[4].Result.Trailer.Completion).To(gomega.Equal("STREAM_COMPLETION_EXHAUSTED"))

		// BydbQL stream query: ORDER BY duration ASC + streamDeduplicationWindow -> HTTP 400.
		code, _ = postJSONStream[bydbQLGatewayEvent]("/api/v1/bydbql/query/stream", map[string]any{
			"query": map[string]any{
				"query":  fmt.Sprintf("SELECT trace_id FROM STREAM %s IN default TIME BETWEEN ? AND ? WHERE service_id = ? ORDER BY duration ASC LIMIT 10", windowStreamName),
				"params": bydbQLParams,
			},
			"options": map[string]any{"streamDeduplicationWindow": map[string]any{"maxTimestampDistanceNs": w10Str}},
		})
		gomega.Expect(code).To(gomega.Equal(http.StatusBadRequest))
	})

	ginkgo.It("matches unary BydbQL for OAP log-query shape in ASC and DESC", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		begin := timestamppb.New(windowBase.Add(-time.Minute))
		end := timestamppb.New(windowBase.Add(time.Minute))
		qlClient := bydbqlv1.NewBydbQLServiceClient(casesstream.SharedContext.Connection)
		for _, dir := range []string{"ASC", "DESC"} {
			req := &bydbqlv1.QueryRequest{
				Query: fmt.Sprintf(
					"SELECT trace_id, service_id, extended_tags FROM STREAM sw IN default TIME BETWEEN ? AND ? "+
						"WHERE service_id = ? AND extended_tags HAVING (?) ORDER BY %s LIMIT ? OFFSET ?",
					dir),
				Params: []*modelv1.TagValue{
					{Value: &modelv1.TagValue_Timestamp{Timestamp: begin}},
					{Value: &modelv1.TagValue_Timestamp{Timestamp: end}},
					{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "webapp_id"}}},
					{Value: &modelv1.TagValue_StrArray{StrArray: &modelv1.StrArray{Value: []string{"c"}}}},
					{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: 2}}},
					{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: 1}}},
				},
			}
			unary, err := qlClient.Query(ctx, req)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			unaryRows := unary.GetStreamResult().GetElements()
			gomega.Expect(unaryRows).To(gomega.HaveLen(2))

			streamed, err := stream_test_data.CollectQLStream(ctx, gomega.Default, casesstream.SharedContext.Connection,
				&bydbqlv1.StreamQueryRequest{Query: req, Options: &modelv1.StreamOptions{MaxChunkRows: 1}}, 2)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(streamed.Header.GetResultSemantics()).To(gomega.Equal(modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT))
			gomega.Expect(cmp.Diff(unaryRows, streamed.Rows, protocmp.Transform())).To(gomega.BeEmpty(), "direction %s", dir)
		}
	})
})

func mapsClone(src map[string]any) map[string]any {
	out := make(map[string]any, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}
