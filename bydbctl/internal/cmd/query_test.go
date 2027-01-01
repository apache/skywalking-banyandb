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

package cmd_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"

	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	bydbctl "github.com/apache/skywalking-banyandb/bydbctl/internal/cmd"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/helpers"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
	test_cases "github.com/apache/skywalking-banyandb/test/cases"
	cases_measure_data "github.com/apache/skywalking-banyandb/test/cases/measure/data"
	cases_stream_data "github.com/apache/skywalking-banyandb/test/cases/stream/data"
	cases_trace_data "github.com/apache/skywalking-banyandb/test/cases/trace/data"
)

const (
	streamedStatement = "query: SELECT () FROM TRACE sw IN test-trace-group TIME > '-15m' ORDER BY timestamp DESC"
	streamPath        = "/api/v1/bydbql/query/stream"
)

// sharedOutput is an output that a test reads while the command writes it.
type sharedOutput struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (o *sharedOutput) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.Write(p)
}

func (o *sharedOutput) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.String()
}

// runQuery runs "bydbctl query" and writes its output to out. It returns what the command printed as messages.
func runQuery(ctx context.Context, out io.Writer, addr, input string, args ...string) (string, error) {
	root := &cobra.Command{Use: "root"}
	bydbctl.RootCmdFlags(root) //nolint:contextcheck // the commands take the context of ExecuteContext
	root.SetArgs(append([]string{"query", "-a", addr, "-f", "-"}, args...))
	root.SetIn(strings.NewReader(input))
	root.SetOut(out)
	var messages bytes.Buffer
	root.SetErr(&messages)
	err := root.ExecuteContext(ctx)
	return messages.String(), err
}

// relayGateway serves the streaming route in front of the real one. relay gets the lines of the real response.
func relayGateway(target string, relay func(w http.ResponseWriter, r *http.Request, lines *bufio.Reader)) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer GinkgoRecover()
		Expect(r.URL.Path).To(Equal(streamPath))
		upstream, err := http.NewRequestWithContext(r.Context(), http.MethodPost, target+streamPath, r.Body)
		Expect(err).NotTo(HaveOccurred())
		resp, err := http.DefaultTransport.RoundTrip(upstream)
		Expect(err).NotTo(HaveOccurred())
		defer resp.Body.Close()
		w.WriteHeader(resp.StatusCode)
		relay(w, r, bufio.NewReader(resp.Body))
	}))
}

// passLine forwards one line and flushes it.
func passLine(w http.ResponseWriter, lines *bufio.Reader, want string) {
	line, err := lines.ReadString('\n')
	Expect(err).NotTo(HaveOccurred())
	Expect(line).To(ContainSubstring(want))
	_, err = io.WriteString(w, line)
	Expect(err).NotTo(HaveOccurred())
	Expect(http.NewResponseController(w).Flush()).To(Succeed())
}

func resultOf(output string) *bydbqlv1.QueryResponse {
	resp := &bydbqlv1.QueryResponse{}
	helpers.UnmarshalYAML([]byte(output), resp)
	return resp
}

func tracesOf(output string) []*tracev1.Trace {
	result := resultOf(output).GetTraceResult()
	Expect(result).NotTo(BeNil(), output)
	return result.GetTraces()
}

func measureResultOf(output string) *measurev1.QueryResponse {
	result := resultOf(output).GetMeasureResult()
	Expect(result).NotTo(BeNil(), output)
	return result
}

func streamResultOf(output string) *streamv1.QueryResponse {
	result := resultOf(output).GetStreamResult()
	Expect(result).NotTo(BeNil(), output)
	return result
}

// sameTraces compares two results. The order of the spans of a trace is unspecified.
func sameTraces(want, got []*tracev1.Trace) string {
	return cmp.Diff(want, got, protocmp.Transform(), cmpopts.EquateEmpty(),
		protocmp.SortRepeated(func(a, b *tracev1.Span) bool {
			return a.GetSpanId()+string(a.GetSpan()) < b.GetSpanId()+string(b.GetSpan())
		}))
}

// expectSameTraces compares a streamed trace result with that of the plain query. It returns the number of rows.
func expectSameTraces(g Gomega, plain, streamed, messages string) int {
	want, got := tracesOf(plain), tracesOf(streamed)
	entries := len(got)
	if strings.Contains(messages, "join the rows by trace ID") {
		got = cases_trace_data.RegroupTraces(got)
	}
	g.Expect(sameTraces(want, got)).To(BeEmpty())
	return entries
}

// expectSameMeasureResult compares a streamed measure result with that of the plain query, including the order of the
// rows. It returns the number of rows.
func expectSameMeasureResult(g Gomega, plain, streamed, _ string) int {
	want, got := measureResultOf(plain), measureResultOf(streamed)
	g.Expect(cmp.Diff(want, got, protocmp.Transform(), cmpopts.EquateEmpty())).To(BeEmpty())
	return len(got.GetDataPoints())
}

func expectSameStreamResult(g Gomega, plain, streamed, _ string) int {
	want, got := streamResultOf(plain), streamResultOf(streamed)
	g.Expect(cmp.Diff(want, got, protocmp.Transform(), cmpopts.EquateEmpty())).To(BeEmpty())
	return len(got.GetElements())
}

// expectSameResult compares the streamed result of a request with that of the plain query. It returns the number of rows.
func expectSameResult(g Gomega, addr, input string, compare func(g Gomega, plain, streamed, messages string) int, row proto.Message) int {
	var plain, streamed, rows bytes.Buffer
	_, plainErr := runQuery(context.Background(), &plain, addr, input)
	messages, streamErr := runQuery(context.Background(), &streamed, addr, input, "--stream")
	if plainErr != nil {
		g.Expect(streamErr).To(HaveOccurred())
		g.Expect(streamed.String()).To(BeEmpty())
		return 0
	}
	g.Expect(streamErr).NotTo(HaveOccurred())
	g.Expect(messages).To(HavePrefix("stream complete: "))
	entries := compare(g, plain.String(), streamed.String(), messages)

	_, rowsErr := runQuery(context.Background(), &rows, addr, input, "--stream", "--output", "ndjson")
	g.Expect(rowsErr).NotTo(HaveOccurred())
	g.Expect(strings.Count(rows.String(), "\n")).To(Equal(entries), "ndjson has one line per row")
	for line := range strings.Lines(rows.String()) {
		g.Expect(protojson.Unmarshal([]byte(line), row)).To(Succeed())
	}
	return entries
}

// lineBreakingTexts are stored values with the line breaks of YAML that are not "\n". If a printer misses these breaks, the
// text after them is read as YAML: the quote of the first value then hides the rows up to the quote of the third one.
var lineBreakingTexts = []string{"x\n\u2028k: \"", "victim", `end"`, "x\n\u2029y"}

func textTag(text string) *modelv1.Tag {
	return &modelv1.Tag{Key: "text", Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: text}}}}
}

func lineBreakingMeasureResult() *bydbqlv1.QueryResponse {
	result := &measurev1.QueryResponse{Trace: &commonv1.Trace{}}
	for _, text := range lineBreakingTexts {
		result.DataPoints = append(result.DataPoints, &measurev1.DataPoint{
			TagFamilies: []*modelv1.TagFamily{{Name: "default", Tags: []*modelv1.Tag{textTag(text)}}},
		})
		result.Trace.Spans = append(result.Trace.Spans, &commonv1.Span{Message: text})
	}
	return &bydbqlv1.QueryResponse{Result: &bydbqlv1.QueryResponse_MeasureResult{MeasureResult: result}}
}

func lineBreakingTraceResult() *bydbqlv1.QueryResponse {
	result := &tracev1.QueryResponse{TraceQueryResult: &commonv1.Trace{}}
	for _, text := range lineBreakingTexts {
		result.Traces = append(result.Traces, &tracev1.Trace{Spans: []*tracev1.Span{{Tags: []*modelv1.Tag{textTag(text)}}}})
		result.TraceQueryResult.Spans = append(result.TraceQueryResult.Spans, &commonv1.Span{Message: text})
	}
	return &bydbqlv1.QueryResponse{Result: &bydbqlv1.QueryResponse_TraceResult{TraceResult: result}}
}

// streamOf returns the events that stream a measure or trace result.
func streamOf(result *bydbqlv1.QueryResponse) []*bydbqlv1.StreamQueryResponse {
	header := &bydbqlv1.StreamQueryHeader{
		Header:     &modelv1.StreamHeader{ResultSemantics: modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT},
		ResultType: bydbqlv1.StreamQueryResultType_STREAM_QUERY_RESULT_TYPE_MEASURE,
	}
	chunk := &bydbqlv1.StreamQueryResponse{Event: &bydbqlv1.StreamQueryResponse_MeasureChunk{
		MeasureChunk: &measurev1.DataPointChunk{DataPoints: result.GetMeasureResult().GetDataPoints()},
	}}
	executionTrace := result.GetMeasureResult().GetTrace()
	if traces := result.GetTraceResult(); traces != nil {
		header.ResultType = bydbqlv1.StreamQueryResultType_STREAM_QUERY_RESULT_TYPE_TRACE
		chunk.Event = &bydbqlv1.StreamQueryResponse_TraceChunk{TraceChunk: &tracev1.TraceChunk{Traces: traces.GetTraces()}}
		executionTrace = traces.GetTraceQueryResult()
	}
	return []*bydbqlv1.StreamQueryResponse{
		{Event: &bydbqlv1.StreamQueryResponse_Header{Header: header}},
		chunk,
		{Event: &bydbqlv1.StreamQueryResponse_Trailer{Trailer: &modelv1.StreamTrailer{
			TraceQueryResult: executionTrace, Completion: modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED,
		}}},
	}
}

var _ = Describe("BydbQL query", Ordered, func() {
	var addr, window, statement, limited, measureStatement, streamStatement, streamLimited string
	var timeRange *modelv1.TimeRange
	BeforeAll(func() {
		grpcAddr, httpAddr, closeServer := setup.Standalone(nil)
		DeferCleanup(closeServer)
		addr = httpSchema + httpAddr
		base := timestamp.NowMilli().Truncate(time.Minute)
		begin, end := base.Add(-15*time.Minute), base.Add(time.Hour)
		timeRange = &modelv1.TimeRange{Begin: timestamppb.New(begin), End: timestamppb.New(end)}
		window = fmt.Sprintf("TIME BETWEEN '%s' AND '%s'", begin.Format(time.RFC3339), end.Format(time.RFC3339))
		// The window is fixed, because the fixtures also have rows in the near future.
		statement = "query: SELECT () FROM TRACE sw IN test-trace-group " + window + " ORDER BY timestamp DESC"
		limited = statement + " LIMIT 5"
		measureStatement = "query: SELECT * FROM MEASURE service_cpm_minute IN sw_metric " + window
		streamStatement = "query: SELECT trace_id FROM STREAM sw IN default " + window + " ORDER BY TIME DESC"
		streamLimited = streamStatement + " LIMIT 5"
		test_cases.Initialize(grpcAddr, base)
		Eventually(func(g Gomega) {
			var out bytes.Buffer
			_, err := runQuery(context.Background(), &out, addr, limited)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(tracesOf(out.String())).To(HaveLen(5))
			out.Reset()
			_, err = runQuery(context.Background(), &out, addr, streamLimited)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(streamResultOf(out.String()).GetElements()).To(HaveLen(5))
		}, flags.EventuallyTimeout).Should(Succeed())
	})

	DescribeTable("streams the result of the plain query for every fixture", func(
		qlFS fs.FS, minWithRows int, compare func(g Gomega, plain, streamed, messages string) int, row proto.Message,
	) {
		files, err := fs.Glob(qlFS, "input/*.ql")
		Expect(err).NotTo(HaveOccurred())
		withRows := 0
		for _, file := range files {
			By(path.Base(file))
			content, readErr := fs.ReadFile(qlFS, file)
			Expect(readErr).NotTo(HaveOccurred())
			query, params, extractErr := helpers.ExtractQL(string(content))
			Expect(extractErr).NotTo(HaveOccurred())
			// Both commands must see one window: the one of the file ends at the time of the query.
			query, params, windowErr := helpers.QLOverTimeRange(query, params, timeRange)
			Expect(windowErr).NotTo(HaveOccurred())
			input, marshalErr := protojson.Marshal(&bydbqlv1.QueryRequest{Query: query, Params: params})
			Expect(marshalErr).NotTo(HaveOccurred())

			// The writes become visible one after another, also between two commands.
			entries := 0
			Eventually(func(g Gomega) {
				entries = expectSameResult(g, addr, string(input), compare, row)
			}, flags.EventuallyTimeout).Should(Succeed(), path.Base(file))
			if entries > 0 {
				withRows++
			}
		}
		Expect(withRows).To(BeNumerically(">", minWithRows), "most fixtures must select rows")
	},
		Entry("trace", cases_trace_data.QLFS(), 20, expectSameTraces, &tracev1.Trace{}),
		Entry("measure", cases_measure_data.QLFS(), 100, expectSameMeasureResult, &measurev1.DataPoint{}),
		Entry("stream", cases_stream_data.QLFS(), 50, expectSameStreamResult, &streamv1.Element{}),
	)

	It("prints an empty measure result and its execution trace like the plain query", func() {
		var plain, streamed bytes.Buffer
		_, err := runQuery(context.Background(), &plain, addr, measureStatement+" WHERE id = 'no-such-service'")
		Expect(err).NotTo(HaveOccurred())
		messages, err := runQuery(context.Background(), &streamed, addr, measureStatement+" WHERE id = 'no-such-service'", "--stream")
		Expect(err).NotTo(HaveOccurred())
		Expect(messages).To(Equal("stream complete: 0 rows, exhausted\n"))
		Expect(streamed.String()).To(MatchYAML(plain.String()))

		streamed.Reset()
		_, err = runQuery(context.Background(), &streamed, addr, measureStatement+" WITH QUERY_TRACE LIMIT 2", "--stream")
		Expect(err).NotTo(HaveOccurred())
		result := measureResultOf(streamed.String())
		Expect(result.GetTrace().GetSpans()).NotTo(BeEmpty())
		Expect(result.GetDataPoints()).To(HaveLen(2))
	})

	DescribeTable("prints the rows before the stream ends", func(query func() string, chunkKey, rowMarker string, count func(string) int) {
		var out sharedOutput
		gateway := relayGateway(addr, func(w http.ResponseWriter, _ *http.Request, lines *bufio.Reader) {
			passLine(w, lines, `"header"`)
			Expect(out.String()).To(BeEmpty())
			passLine(w, lines, chunkKey)
			Eventually(out.String, flags.EventuallyTimeout).Should(ContainSubstring(rowMarker))
			passLine(w, lines, `"trailer"`)
		})
		defer gateway.Close()
		messages, err := runQuery(context.Background(), &out, gateway.URL, query(), "--stream")
		Expect(err).NotTo(HaveOccurred())
		Expect(messages).To(Equal("stream complete: 5 rows, limit_reached\n"))
		Expect(count(out.String())).To(Equal(5))
	},
		Entry("trace", func() string { return limited }, `"traceChunk"`, "traceId: ", func(out string) int { return len(tracesOf(out)) }),
		Entry("stream", func() string { return streamLimited }, `"streamChunk"`, "elementId: ", func(out string) int { return len(streamResultOf(out).GetElements()) }),
	)

	It("prints an empty result and the execution trace like the plain query", func() {
		for _, tc := range []struct {
			check func(output string)
			base  string
		}{
			{
				base: statement,
				check: func(output string) {
					resp := resultOf(output).GetTraceResult()
					Expect(resp.GetTraceQueryResult().GetSpans()).NotTo(BeEmpty())
					Expect(resp.GetTraces()).To(HaveLen(5))
				},
			},
			{
				base: streamStatement,
				check: func(output string) {
					resp := streamResultOf(output)
					Expect(resp.GetTrace().GetSpans()).NotTo(BeEmpty())
					Expect(resp.GetElements()).To(HaveLen(5))
				},
			},
		} {
			var plain, streamed bytes.Buffer
			_, err := runQuery(context.Background(), &plain, addr, tc.base+" LIMIT 0")
			Expect(err).NotTo(HaveOccurred())
			messages, err := runQuery(context.Background(), &streamed, addr, tc.base+" LIMIT 0", "--stream")
			Expect(err).NotTo(HaveOccurred())
			Expect(messages).To(Equal("stream complete: 0 rows, short_circuited\n"))
			Expect(streamed.String()).To(MatchYAML(plain.String()))

			streamed.Reset()
			_, err = runQuery(context.Background(), &streamed, addr, tc.base+" WITH QUERY_TRACE LIMIT 5", "--stream")
			Expect(err).NotTo(HaveOccurred())
			tc.check(streamed.String())
		}
	})

	It("keeps streamed YAML valid when values contain Unicode line separators and control characters", func() {
		values := []string{"x\n\u2028k: \"", "a\x7fb", "c\u0080\u0085\u009f\ufffe\ufffff", "a \u2028 b", "a\u2028--- ", "victim", "end\"", "x\n\u2029y"}
		traceMsg := "t\n\u2028\x7f\u009finjected: 1"
		elements := make([]*streamv1.Element, len(values))
		for i, v := range values {
			elements[i] = &streamv1.Element{
				ElementId: fmt.Sprintf("e%d", i+1),
				TagFamilies: []*modelv1.TagFamily{{
					Name: "default",
					Tags: []*modelv1.Tag{{Key: "k", Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: v}}}}},
				}},
			}
		}
		events := []*bydbqlv1.StreamQueryResponse{
			{Event: &bydbqlv1.StreamQueryResponse_Header{Header: &bydbqlv1.StreamQueryHeader{
				Header:     &modelv1.StreamHeader{ResultSemantics: modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT},
				ResultType: bydbqlv1.StreamQueryResultType_STREAM_QUERY_RESULT_TYPE_STREAM,
			}}},
			{Event: &bydbqlv1.StreamQueryResponse_StreamChunk{StreamChunk: &streamv1.ElementChunk{Elements: elements}}},
			{Event: &bydbqlv1.StreamQueryResponse_Trailer{Trailer: &modelv1.StreamTrailer{
				Completion:       modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED,
				TraceQueryResult: &commonv1.Trace{Spans: []*commonv1.Span{{Message: traceMsg}}},
			}}},
		}
		var payload bytes.Buffer
		for _, event := range events {
			raw, marshalErr := protojson.Marshal(event)
			Expect(marshalErr).NotTo(HaveOccurred())
			payload.WriteString(`{"result":`)
			payload.Write(raw)
			payload.WriteString("}\n")
		}
		// Ensure protojson left DEL and C1 controls unescaped on the wire, as the gateway does.
		Expect(payload.String()).To(ContainSubstring("\x7f"))
		Expect(payload.String()).To(ContainSubstring("\u009f"))

		gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			defer GinkgoRecover()
			_, err := w.Write(payload.Bytes())
			Expect(err).NotTo(HaveOccurred())
		}))
		defer gateway.Close()

		var out bytes.Buffer
		messages, err := runQuery(context.Background(), &out, gateway.URL, streamLimited, "--stream")
		Expect(err).NotTo(HaveOccurred())
		Expect(messages).To(Equal(fmt.Sprintf("stream complete: %d rows, exhausted\n", len(values))))
		result := streamResultOf(out.String())
		Expect(result.GetElements()).To(HaveLen(len(values)))
		for i, want := range values {
			Expect(result.GetElements()[i].GetTagFamilies()[0].GetTags()[0].GetValue().GetStr().GetValue()).To(Equal(want))
		}
		Expect(result.GetTrace().GetSpans()).To(HaveLen(1))
		Expect(result.GetTrace().GetSpans()[0].GetMessage()).To(Equal(traceMsg))
	})

	DescribeTable("fails when the stream breaks after a chunk", func(last, message string) {
		gateway := relayGateway(addr, func(w http.ResponseWriter, _ *http.Request, lines *bufio.Reader) {
			passLine(w, lines, `"header"`)
			passLine(w, lines, `"traceChunk"`)
			_, err := io.WriteString(w, last)
			Expect(err).NotTo(HaveOccurred())
		})
		defer gateway.Close()
		var out bytes.Buffer
		messages, err := runQuery(context.Background(), &out, gateway.URL, limited, "--stream")
		Expect(err).To(MatchError(ContainSubstring(message)))
		Expect(err).To(MatchError(ContainSubstring("the 5 rows already printed are an incomplete result")))
		Expect(messages).NotTo(ContainSubstring("stream complete"))
		Expect(out.String()).To(ContainSubstring("traceId: "))
	},
		Entry("error envelope", `{"error":{"code":14,"message":"node n1 is lost","details":[]}}`+"\n", "Unavailable: node n1 is lost"),
		Entry("no trailer", "", "the stream ended without a trailer"),
		Entry("cut line", `{"result":{"trai`, "the stream broke"),
		Entry("unknown event", `{"result":{"future":{}}}`+"\n", "unexpected event"),
		Entry("rows of a measure", `{"result":{"measureChunk":{"dataPoints":[{}]}}}`+"\n", "unexpected event"),
		Entry("rows of a stream", `{"result":{"streamChunk":{"elements":[{}]}}}`+"\n", "unexpected event"),
		Entry("unknown completion", `{"result":{"trailer":{"completion":"STREAM_COMPLETION_FUTURE"}}}`+"\n", "does not know the completion"),
	)

	It("fails when a measure stream sends rows of another model", func() {
		gateway := relayGateway(addr, func(w http.ResponseWriter, _ *http.Request, lines *bufio.Reader) {
			passLine(w, lines, `"STREAM_QUERY_RESULT_TYPE_MEASURE"`)
			passLine(w, lines, `"measureChunk"`)
			_, err := io.WriteString(w, `{"result":{"traceChunk":{"traces":[{}]}}}`+"\n")
			Expect(err).NotTo(HaveOccurred())
		})
		defer gateway.Close()
		var out bytes.Buffer
		_, err := runQuery(context.Background(), &out, gateway.URL, measureStatement+" LIMIT 2", "--stream")
		Expect(err).To(MatchError(ContainSubstring("unexpected event")))
		Expect(err).To(MatchError(ContainSubstring("the 2 rows already printed are an incomplete result")))
	})

	DescribeTable("keeps stored text with unusual line breaks inside its value", func(
		result *bydbqlv1.QueryResponse, compare func(g Gomega, plain, streamed, messages string) int, row proto.Message,
	) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer GinkgoRecover()
			if r.URL.Path != streamPath {
				body, err := protojson.Marshal(result)
				Expect(err).NotTo(HaveOccurred())
				_, err = w.Write(body)
				Expect(err).NotTo(HaveOccurred())
				return
			}
			for _, event := range streamOf(result) {
				line, err := protojson.Marshal(event)
				Expect(err).NotTo(HaveOccurred())
				_, err = fmt.Fprintf(w, `{"result":%s}`+"\n", line)
				Expect(err).NotTo(HaveOccurred())
			}
		}))
		defer server.Close()
		Expect(expectSameResult(Default, server.URL, limited, compare, row)).To(Equal(len(lineBreakingTexts)))

		var streamed bytes.Buffer
		_, err := runQuery(context.Background(), &streamed, server.URL, limited, "--stream")
		Expect(err).NotTo(HaveOccurred())
		Expect(cmp.Diff(result, resultOf(streamed.String()), protocmp.Transform())).To(BeEmpty())
	},
		Entry("trace", lineBreakingTraceResult(), expectSameTraces, &tracev1.Trace{}),
		Entry("measure", lineBreakingMeasureResult(), expectSameMeasureResult, &measurev1.DataPoint{}),
	)

	It("fails when a stream query receives rows of another model or trace-only semantics", func() {
		gateway := relayGateway(addr, func(w http.ResponseWriter, _ *http.Request, lines *bufio.Reader) {
			passLine(w, lines, `"STREAM_QUERY_RESULT_TYPE_STREAM"`)
			passLine(w, lines, `"streamChunk"`)
			_, err := io.WriteString(w, `{"result":{"traceChunk":{"traces":[{}]}}}`+"\n")
			Expect(err).NotTo(HaveOccurred())
		})
		defer gateway.Close()
		var out bytes.Buffer
		_, err := runQuery(context.Background(), &out, gateway.URL, streamLimited, "--stream")
		Expect(err).To(MatchError(ContainSubstring("unexpected event")))
		Expect(err).To(MatchError(ContainSubstring("the 5 rows already printed are an incomplete result")))

		badSemantics := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			defer GinkgoRecover()
			line := `{"result":{"header":{"header":{"resultSemantics":"STREAM_RESULT_SEMANTICS_TRACE_EQUAL_KEY_RUNS"},` +
				`"resultType":"STREAM_QUERY_RESULT_TYPE_STREAM"}}}` + "\n"
			_, writeErr := io.WriteString(w, line)
			Expect(writeErr).NotTo(HaveOccurred())
		}))
		defer badSemantics.Close()
		out.Reset()
		_, err = runQuery(context.Background(), &out, badSemantics.URL, streamLimited, "--stream")
		Expect(err).To(MatchError(ContainSubstring("does not know the result semantics")))
		Expect(out.String()).To(BeEmpty())
	})

	It("cancels the request", func() {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var out sharedOutput
		requestEnded := make(chan struct{})
		gateway := relayGateway(addr, func(w http.ResponseWriter, r *http.Request, lines *bufio.Reader) {
			passLine(w, lines, `"header"`)
			passLine(w, lines, `"traceChunk"`)
			Eventually(out.String, flags.EventuallyTimeout).Should(ContainSubstring("traceId: "))
			cancel()
			<-r.Context().Done()
			close(requestEnded)
		})
		defer gateway.Close()
		_, err := runQuery(ctx, &out, gateway.URL, limited, "--stream")
		Expect(err).To(MatchError(ContainSubstring("the query was canceled")))
		Expect(err).To(MatchError(ContainSubstring("incomplete result")))
		Expect(errors.Is(err, context.Canceled)).To(BeTrue())
		Eventually(requestEnded, flags.EventuallyTimeout).Should(BeClosed())
	})

	It("does not fall back to the plain query", func() {
		var out bytes.Buffer
		// A newer server may stream a type that this command does not know.
		newer := relayGateway(addr, func(w http.ResponseWriter, _ *http.Request, _ *bufio.Reader) {
			_, writeErr := io.WriteString(w, `{"result":{"header":{"resultType":"STREAM_QUERY_RESULT_TYPE_FUTURE"}}}`+"\n")
			Expect(writeErr).NotTo(HaveOccurred())
		})
		defer newer.Close()
		_, err := runQuery(context.Background(), &out, newer.URL, limited, "--stream")
		Expect(err).To(MatchError(ContainSubstring("cannot print the result type")))
		Expect(err).To(MatchError(ContainSubstring("without --stream")))
		_, err = runQuery(context.Background(), &out, addr, "query: SELECT * FROM PROPERTY ui_menu IN sw", "--stream")
		Expect(err).To(MatchError(ContainSubstring("the server cannot stream this query")))
		Expect(err).To(MatchError(ContainSubstring("without --stream")))

		// The real router of a server without the route answers like this for any unknown path.
		var paths []string
		older := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer GinkgoRecover()
			paths = append(paths, r.URL.Path)
			resp, postErr := http.Post(addr+"/api/v1/bydbql/no-such-route", "application/json", r.Body)
			Expect(postErr).NotTo(HaveOccurred())
			defer resp.Body.Close()
			w.WriteHeader(resp.StatusCode)
			_, _ = io.Copy(w, resp.Body)
		}))
		defer older.Close()
		_, err = runQuery(context.Background(), &out, older.URL, limited, "--stream")
		Expect(err).To(MatchError(ContainSubstring("it is older than 0.13.0")))
		Expect(paths).To(Equal([]string{streamPath}))
		Expect(out.String()).To(BeEmpty())
	})

	It("reports an invalid request", func() {
		var out bytes.Buffer
		_, err := runQuery(context.Background(), &out, addr, "query: NOT A QUERY", "--stream")
		Expect(err).To(MatchError(ContainSubstring("InvalidArgument: failed to parse query")))
		_, err = runQuery(context.Background(), &out, addr, limited, "--stream", "--output", "table")
		Expect(err).To(MatchError(ContainSubstring("unknown output")))
		_, err = runQuery(context.Background(), &out, addr, limited, "--output", "ndjson")
		Expect(err).To(MatchError(ContainSubstring("--output requires --stream")))
	})
})
