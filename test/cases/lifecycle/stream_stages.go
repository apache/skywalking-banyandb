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

package lifecycle_test

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
	traceTestData "github.com/apache/skywalking-banyandb/test/cases/trace/data"
)

// verifyStreamOverStages queries a trace that a migration split over two stages. The warm stage holds trace-1 with
// span-1 and span-2 and, at a later time, trace-2 with span-3. This adds span-4 of trace-1 to the hot stage.
func verifyStreamOverStages(traceGroup, traceResource string, oldest time.Time) {
	conn, err := grpchelper.Conn(SharedContext.LiaisonAddr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	defer func() { _ = conn.Close() }()
	client := tracev1.NewTraceServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	now := timestamp.NowMilli()
	writer, err := client.Write(ctx)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	str := func(v string) *modelv1.TagValue {
		return &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: v}}}
	}
	gomega.Expect(writer.Send(&tracev1.WriteRequest{
		Metadata: &commonv1.Metadata{Group: traceGroup, Name: traceResource},
		Tags:     []*modelv1.TagValue{str("trace-1"), str("span-4"), {Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(now)}}},
		Span:     []byte("span-span-4"),
		Version:  4,
	})).To(gomega.Succeed())
	drainWriteAcks(writer.Recv, writer.CloseSend)

	// entries renders every trace as its ID and its spans, whose order is unspecified.
	entries := func(traces []*tracev1.Trace) []string {
		out := make([]string, 0, len(traces))
		for _, trace := range traces {
			ids := make([]string, 0, len(trace.GetSpans()))
			for _, span := range trace.GetSpans() {
				gomega.Expect(string(span.GetSpan())).To(gomega.Equal("span-" + span.GetSpanId()))
				gomega.Expect(span.GetTags()).To(gomega.HaveLen(2))
				for _, tag := range span.GetTags() {
					want := trace.GetTraceId()
					if tag.GetKey() == "span_id" {
						want = span.GetSpanId()
					}
					gomega.Expect(tag.GetValue().GetStr().GetValue()).To(gomega.Equal(want))
				}
				ids = append(ids, span.GetSpanId())
			}
			slices.Sort(ids)
			out = append(out, trace.GetTraceId()+": "+strings.Join(ids, " "))
		}
		return out
	}
	newQuery := func(stages ...string) *tracev1.QueryRequest {
		return &tracev1.QueryRequest{
			Groups: []string{traceGroup}, Name: traceResource, Limit: 10, Stages: stages,
			TimeRange:     &modelv1.TimeRange{Begin: timestamppb.New(oldest), End: timestamppb.New(now.Add(time.Minute))},
			TagProjection: []string{"trace_id", "span_id"},
			OrderBy:       &modelv1.QueryOrder{IndexRuleName: "cross_segment_timestamp", Sort: modelv1.Sort_SORT_ASC},
		}
	}
	gomega.Eventually(func(innerGm gomega.Gomega) {
		resp, queryErr := client.Query(ctx, newQuery("hot"))
		innerGm.Expect(queryErr).NotTo(gomega.HaveOccurred())
		innerGm.Expect(entries(resp.GetTraces())).To(gomega.Equal([]string{"trace-1: span-4"}))
	}, flags.EventuallyTimeout).Should(gomega.Succeed())

	const (
		warmTrace1 = "trace-1: span-1 span-2"
		warmTrace2 = "trace-2: span-3"
		hotTrace1  = "trace-1: span-4"
		wholeTrace = "trace-1: span-1 span-2 span-4"
		equivalent = modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT
		runs       = modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_TRACE_EQUAL_KEY_RUNS
	)
	window := newQuery("hot", "warm")
	window.Offset, window.Limit = 2, 1
	byTraceID := newQuery("hot", "warm")
	byTraceID.OrderBy = nil
	byTraceID.Criteria = &modelv1.Criteria{Exp: &modelv1.Criteria_Condition{Condition: &modelv1.Condition{
		Name: "trace_id", Op: modelv1.Condition_BINARY_OP_IN,
		Value: &modelv1.TagValue{Value: &modelv1.TagValue_StrArray{StrArray: &modelv1.StrArray{Value: []string{"trace-2", "trace-1"}}}},
	}}}
	for _, tc := range []struct {
		query     *tracev1.QueryRequest
		name      string
		unary     []string
		streamed  []string
		semantics modelv1.StreamResultSemantics
	}{
		{
			name: "key order over both stages", query: newQuery("hot", "warm"), semantics: runs,
			unary: []string{wholeTrace, warmTrace2}, streamed: []string{warmTrace1, warmTrace2, hotTrace1},
		},
		{name: "offset and limit count entries", query: window, semantics: runs, unary: []string{}, streamed: []string{hotTrace1}},
		{
			name: "key order in one stage", query: newQuery("warm"), semantics: equivalent,
			unary: []string{warmTrace1, warmTrace2}, streamed: []string{warmTrace1, warmTrace2},
		},
		{
			name: "trace ID order over both stages", query: byTraceID, semantics: equivalent,
			unary: []string{wholeTrace, warmTrace2}, streamed: []string{wholeTrace, warmTrace2},
		},
	} {
		ginkgo.By("streaming in " + tc.name)
		resp, queryErr := client.Query(ctx, tc.query)
		gomega.Expect(queryErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(entries(resp.GetTraces())).To(gomega.Equal(tc.unary))
		result, streamErr := traceTestData.CollectStream(ctx, gomega.Default, conn, &tracev1.StreamQueryRequest{Query: tc.query})
		gomega.Expect(streamErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(result.Header.GetResultSemantics()).To(gomega.Equal(tc.semantics))
		gomega.Expect(entries(result.Traces)).To(gomega.Equal(tc.streamed))
		if tc.query.GetOffset() == 0 {
			gomega.Expect(entries(traceTestData.RegroupTraces(result.Traces))).To(gomega.Equal(tc.unary))
		}
	}

	ginkgo.By("streaming the BydbQL query over both stages")
	result, err := traceTestData.CollectQLStream(ctx, gomega.Default, conn, &bydbqlv1.StreamQueryRequest{Query: &bydbqlv1.QueryRequest{
		Query: "SELECT trace_id, span_id FROM TRACE " + traceResource + " IN " + traceGroup +
			" ON hot, warm STAGES TIME BETWEEN ? AND ? ORDER BY cross_segment_timestamp ASC LIMIT 10",
		Params: []*modelv1.TagValue{
			{Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(oldest)}},
			{Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(now.Add(time.Minute))}},
		},
	}}, 10)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(result.Header.GetResultSemantics()).To(gomega.Equal(runs))
	gomega.Expect(entries(result.Traces)).To(gomega.Equal([]string{warmTrace1, warmTrace2, hotTrace1}))
}
