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

package querybench

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

const (
	envConversation = "DQB_CONV"

	outcomeSucceeded = "succeeded"
	outcomeMismatch  = "mismatch"
	outcomeRefused   = "refused: "

	// conversationQuietBytes is how much is written before the servers get time to catch up.
	conversationQuietBytes = 256 << 20
	conversationTimeout    = 2 * time.Hour
	conversationVisibility = 5 * time.Minute
)

// limitedTraceClient receives at most limit bytes per message.
type limitedTraceClient struct {
	tracev1.TraceServiceClient
	limit int
}

func (c limitedTraceClient) Query(ctx context.Context, req *tracev1.QueryRequest, opts ...grpc.CallOption) (*tracev1.QueryResponse, error) {
	return c.TraceServiceClient.Query(ctx, req, append(opts, grpc.MaxCallRecvMsgSize(c.limit))...)
}

func (c limitedTraceClient) StreamQuery(ctx context.Context, req *tracev1.StreamQueryRequest,
	opts ...grpc.CallOption,
) (tracev1.TraceService_StreamQueryClient, error) {
	return c.TraceServiceClient.StreamQuery(ctx, req, append(opts, grpc.MaxCallRecvMsgSize(c.limit))...)
}

// conversationSample is one call. A whole-trace response says nothing about the first span, so the first latency is that of
// the first complete trace. Only a succeeded call has one.
type conversationSample struct {
	Case                 string  `json:"case"`
	Mode                 string  `json:"mode"`
	Outcome              string  `json:"outcome"`
	Error                string  `json:"error,omitempty"`
	FirstCompleteTraceMs float64 `json:"first_complete_trace_ms,omitempty"`
	CompletionMs         float64 `json:"completion_ms"`
	PayloadBytes         uint64  `json:"payload_bytes,omitempty"`
	Repeat               int     `json:"repeat"`
	Traces               int     `json:"traces"`
	Spans                int     `json:"spans"`
}

type conversationReport struct {
	Revision    string               `json:"revision"`
	GoVersion   string               `json:"go_version"`
	CPULimit    string               `json:"cpu_limit"`
	MemoryLimit string               `json:"memory_limit"`
	Profile     string               `json:"profile"`
	Variant     string               `json:"variant"`
	Visibility  []string             `json:"visibility"`
	Samples     []conversationSample `json:"samples"`
	Seed        uint64               `json:"seed"`
	RawBytes    uint64               `json:"raw_bytes"`
	Count       int                  `json:"count"`
	Traces      int                  `json:"traces"`
	Spans       int                  `json:"spans"`
	ReceiveMax  int                  `json:"client_receive_bytes"`
	NodeBytes   int                  `json:"node_allowed_bytes"`
	DataNodes   int                  `json:"data_nodes"`
	Repeats     int                  `json:"repeats"`
}

// conversationCall runs one query in one mode. dead and oomKills tell what happened to the servers during the call.
func conversationCall(ctx context.Context, client tracev1.TraceServiceClient, tc *streamCompareCase, mode string,
	servers func() (dead []string, oomKills int),
) conversationSample {
	call := callUnary
	if mode == modeStreaming {
		call = callStreaming
	}
	started := time.Now()
	result, err := call(ctx, client, tc)
	if err != nil {
		result.completion = time.Since(started)
	}
	dead, kills := servers()
	sample := conversationSample{
		Case: tc.name, Mode: mode, Outcome: unaryOutcome(err, dead, kills), CompletionMs: milliseconds(result.completion),
		PayloadBytes: result.bytes, Traces: result.got.traces, Spans: result.got.spans,
	}
	if err != nil {
		sample.Error = err.Error()
	} else if sample.Outcome == outcomeSucceeded && !result.match {
		sample.Outcome = outcomeMismatch
	}
	if sample.Outcome == outcomeSucceeded {
		sample.FirstCompleteTraceMs = milliseconds(result.first)
	}
	return sample
}

// failed reports whether the sample fails the run. A refusal for its size or for a resource is a result of the baseline.
func (s *conversationSample) failed() bool {
	return s.Outcome != outcomeSucceeded && !strings.HasPrefix(s.Outcome, outcomeRefused)
}

func (r *conversationReport) markdown() string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Whole-trace query baseline of a conversation workload\n\n%s, revision %s, %s CPUs and %s memory for all processes, "+
		"%d data nodes with --allowed-bytes=%d.\n\n", r.GoVersion, r.Revision, r.CPULimit, r.MemoryLimit, r.DataNodes, r.NodeBytes)
	fmt.Fprintf(&b, "Profile %s, count %d, seed %d, variant %s: %d traces, %d spans, %d raw payload bytes. Client receive limit %d bytes.\n\n",
		r.Profile, r.Count, r.Seed, r.Variant, r.Traces, r.Spans, r.RawBytes, r.ReceiveMax)
	fmt.Fprintf(&b, "Visibility before the samples, by repetition: %s. The samples follow these queries, so the servers are warm.\n\n",
		strings.Join(r.Visibility, "; "))
	b.WriteString("| Repetition | Case | Mode | Outcome | Traces | Spans | First complete trace ms | Completion ms | Response bytes |\n" +
		"| ---: | --- | --- | --- | ---: | ---: | ---: | ---: | ---: |\n")
	for _, s := range r.Samples {
		first := "n/a"
		if s.Outcome == outcomeSucceeded {
			first = fmt.Sprintf("%.2f", s.FirstCompleteTraceMs)
		}
		fmt.Fprintf(&b, "| %d | %s | %s | %s | %d | %d | %s | %.2f | %d |\n", s.Repeat+1, s.Case, s.Mode, s.Outcome, s.Traces, s.Spans,
			first, s.CompletionMs, s.PayloadBytes)
	}
	return b.String()
}

func writeConversationJSON(path string, value any) error {
	body, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(body, '\n'), 0o600)
}

// TestTraceConversationBaseline records how the unary and the whole-trace streamed query answer a conversation workload.
// Every repetition starts new servers and writes the data again.
func TestTraceConversationBaseline(t *testing.T) {
	if !getBool(envConversation) {
		t.Skipf("set %s=1 and invoke run-docker.sh to run the conversation baseline", envConversation)
	}
	if !getBool(envInContainer) {
		t.Fatalf("%s=1 requires a container; invoke run-docker.sh", envConversation)
	}
	w, receive, err := conversationFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	repeats, err := conversationRepeatsFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	gomega.RegisterTestingT(t)
	if err = logger.Init(logger.Logging{Env: "dev", Level: "warn"}); err != nil {
		t.Fatal(err)
	}
	dir := getString(envReportDir, defaultReportDir)
	manifest, want := w.manifest()
	if err = os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err = writeConversationJSON(filepath.Join(dir, "trace-conversation-manifest.json"), manifest); err != nil {
		t.Fatal(err)
	}
	report := &conversationReport{
		Revision: os.Getenv("DQB_REVISION"), GoVersion: runtime.Version(), CPULimit: os.Getenv(envCPULimit), MemoryLimit: os.Getenv(envMemoryLimit),
		Profile: w.Profile, Variant: w.Variant, Seed: w.Seed, Count: w.Count, Traces: manifest.Traces, Spans: manifest.Spans,
		RawBytes: manifest.RawBytes, ReceiveMax: receive, NodeBytes: streamCompareNodeBytes, DataNodes: streamCompareNodes,
		Repeats: repeats,
	}
	for repeat := range report.Repeats {
		runConversationRepeat(t, dir, w, want, repeat, report)
		if err = writeConversationJSON(filepath.Join(dir, "trace-conversation-baseline.json"), report); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, "trace-conversation-baseline.md"), []byte(report.markdown()), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, s := range report.Samples {
		if s.failed() {
			t.Errorf("repetition %d %s/%s: %s: %s", s.Repeat+1, s.Case, s.Mode, s.Outcome, s.Error)
		}
	}
}

func runConversationRepeat(t *testing.T, dir string, w conversationWorkload, want traceChecksum, repeat int, report *conversationReport) {
	logDir := filepath.Join(dir, "logs", fmt.Sprintf("conversation-%d", repeat))
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		t.Fatal(err)
	}
	model := traceCompareModel(traceBenchTTLDays)
	if w.Profile != profileReference {
		model = compareModel{preload: w.preloadConversationSchema, kind: schema.KindTrace, scan: model.scan}
	}
	cluster := startStreamCompareCluster(t, logDir, model)
	defer cluster.stop()
	base := time.Now().Truncate(time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), conversationTimeout)
	defer cancel()
	cases := writeConversationCases(ctx, t, cluster, w, want, base)
	if err := cluster.recordSeededRSS(); err != nil {
		t.Fatal(err)
	}
	report.Visibility = append(report.Visibility, waitConversationVisible(ctx, t, cluster, &cases[len(cases)-1]))
	client := limitedTraceClient{TraceServiceClient: tracev1.NewTraceServiceClient(cluster.conn), limit: report.ReceiveMax}
	kills := oomKills()
	servers := func() ([]string, int) {
		var dead []string
		for _, server := range cluster.servers {
			if server.exited() {
				dead = append(dead, server.role)
			}
		}
		return dead, oomKills() - kills
	}
	// A failed unary query can leave the liaison over its memory limit, so the unary ones come last.
	for _, mode := range []string{modeStreaming, modeUnary} {
		for i := range cases {
			sample := conversationCall(ctx, client, &cases[i], mode, servers)
			sample.Repeat = repeat
			report.Samples = append(report.Samples, sample)
			t.Logf("%d %s/%s: %s first=%.2fms completion=%.2fms %s", repeat, sample.Case, mode, sample.Outcome,
				sample.FirstCompleteTraceMs, sample.CompletionMs, sample.Error)
		}
	}
}

// writeConversationCases writes the workload and returns its queries, the one over all its traces last.
func writeConversationCases(ctx context.Context, t *testing.T, cluster *streamCompareCluster, w conversationWorkload,
	want traceChecksum, base time.Time,
) []streamCompareCase {
	client := tracev1.NewTraceServiceClient(cluster.conn)
	if w.Profile == profileReference {
		cfg := w.referenceConfig()
		// The schema reaches the liaison a moment after it is healthy.
		gomega.Eventually(func() error {
			_, err := writeTraceData(ctx, cluster.conn, cfg, w.Count, base)
			return err
		}, 10*time.Minute, time.Second).Should(gomega.Succeed())
		// by_id, window_100 and full.
		return streamCompareCases(cfg, deriveTraceShape(w.Count, cfg.SpansPerTrace, cfg.SpanDist), base)[:3]
	}
	pending := 0
	for start := 0; start < w.spans(); {
		end := w.batchEnd(start)
		write := func() error { return w.writeBatch(ctx, client, base, start, end) }
		if start == 0 {
			gomega.Eventually(write, time.Minute, time.Second).Should(gomega.Succeed())
		} else if err := write(); err != nil {
			t.Fatalf("cannot write spans %d to %d: %v", start, end, err)
		}
		for ; start < end; start++ {
			pending += w.spanSize(start)
		}
		if pending >= conversationQuietBytes {
			if err := cluster.waitQuiet(3); err != nil {
				t.Fatal(err)
			}
			pending = 0
		}
	}
	return []streamCompareCase{{name: "conversation", query: w.query(base), want: want, workers: 1}}
}

// waitConversationVisible streams all traces, with the receive limit of the connection, until they are the written ones.
// A refusal ends the wait, as no query can then tell whether the data is complete.
func waitConversationVisible(ctx context.Context, t *testing.T, cluster *streamCompareCluster, tc *streamCompareCase) string {
	client := tracev1.NewTraceServiceClient(cluster.conn)
	deadline := time.Now().Add(conversationVisibility)
	for {
		callCtx, cancel := context.WithDeadline(ctx, deadline)
		call, err := callStreaming(callCtx, client, tc)
		cancel()
		if err == nil && call.match {
			return "verified"
		}
		if outcome := unaryOutcome(err, nil, 0); strings.HasPrefix(outcome, outcomeRefused) {
			return "unverified, " + outcome
		}
		if time.Now().After(deadline) {
			t.Fatalf("the data is not complete: got %+v, want %+v, error %v", call.got, tc.want, err)
		}
		time.Sleep(time.Second)
	}
}

// conversationResponse is the answer of a correct server to the query of all traces of a small workload.
func conversationResponse(w conversationWorkload) []*tracev1.Trace {
	schemaTags := w.schemaTags()
	var traces []*tracev1.Trace
	for idx := range w.spans() {
		if idx%w.spansPerTrace() == 0 {
			traces = append(traces, &tracev1.Trace{TraceId: w.traceID(idx)})
		}
		values := w.tags(time.Time{}, idx)
		span := &tracev1.Span{SpanId: w.spanID(idx), Span: w.payload(idx)}
		for _, name := range w.projection() {
			for i, spec := range schemaTags {
				if spec.GetName() == name {
					span.Tags = append(span.Tags, &modelv1.Tag{Key: name, Value: values[i]})
				}
			}
		}
		trace := traces[len(traces)-1]
		trace.Spans = append(trace.Spans, span)
	}
	return traces
}

func checksumOf(traces []*tracev1.Trace) traceChecksum {
	var c traceChecksum
	for _, trace := range traces {
		c.add(trace)
	}
	return c
}

type refusingTraceClient struct {
	tracev1.TraceServiceClient
	err error
}

func (c refusingTraceClient) Query(context.Context, *tracev1.QueryRequest, ...grpc.CallOption) (*tracev1.QueryResponse, error) {
	return nil, c.err
}

func TestTraceConversationProfiles(t *testing.T) {
	t.Run("fixed sizes", checkConversationFixedSizes)
	t.Run("reference corpus", checkConversationReferenceCorpus)
	t.Run("mixed sizes", checkConversationMixedSizes)
	t.Run("growing history", checkConversationGrowingHistory)
	t.Run("repeatability", checkConversationRepeatability)
	t.Run("missing and altered data", checkConversationAlteredData)
	t.Run("bounded batches", checkConversationBoundedBatches)
	t.Run("settings", checkConversationSettings)
	t.Run("unary and streamed outcomes", checkConversationOutcomes)
}

func testWorkload(profile string, count int) conversationWorkload {
	return conversationWorkload{Profile: profile, Variant: variantRepeated, Count: count, Seed: 7}
}

// checkSpanSizes compares the generated payloads with the sizes of the design.
func checkSpanSizes(t *testing.T, w conversationWorkload, want map[int]int) {
	t.Helper()
	if err := w.validate(); err != nil {
		t.Fatal(err)
	}
	got := make(map[int]int)
	for idx := range w.spans() {
		got[len(w.payload(idx))]++
	}
	if !maps.Equal(got, want) {
		t.Fatalf("%s: span sizes are %v, want %v", w.Profile, got, want)
	}
}

func checkConversationFixedSizes(t *testing.T) {
	checkSpanSizes(t, testWorkload(profileSmall, 100), map[int]int{2048: 100})
	checkSpanSizes(t, testWorkload(profileFixedPrompt, 16), map[int]int{262144: 16})
	checkSpanSizes(t, testWorkload(profileReference, 1000), map[int]int{128: 1000})
	variation := testWorkload(profileSmall, 100)
	variation.Variant = variantVariation
	checkSpanSizes(t, variation, map[int]int{2048: 100})
}

func checkConversationReferenceCorpus(t *testing.T) {
	w := testWorkload(profileReference, 1000)
	m, sum := w.manifest()
	if m.Traces != 50 || len(m.TraceEntries) != 50 || m.TraceEntries[49].Spans != 20 || m.RawBytes != 128000 {
		t.Fatalf("got %d traces of %d spans and %d bytes", m.Traces, m.TraceEntries[49].Spans, m.RawBytes)
	}
	// The existing comparison derives the same expectation from the data of the published benchmark.
	cfg := w.referenceConfig()
	full := fullScanCase(cfg, deriveTraceShape(1000, 20, spanDistUniform), time.Unix(1700000000, 0))
	if sum != full.want {
		t.Fatalf("checksum is %+v, want %+v", sum, full.want)
	}
}

func checkConversationMixedSizes(t *testing.T) {
	w := testWorkload(profileMixed, 300)
	var orders [3][]int
	for block := range orders {
		counts := make(map[int]int)
		total := 0
		for idx := block * 100; idx < (block+1)*100; idx++ {
			size := len(w.payload(idx))
			orders[block] = append(orders[block], size)
			counts[size]++
			total += size
		}
		if want := map[int]int{2 << 10: 80, 64 << 10: 15, 1 << 20: 4, 8 << 20: 1}; !maps.Equal(counts, want) || total != 13729792 {
			t.Fatalf("block %d: %v, %d bytes", block, counts, total)
		}
	}
	other := w
	other.Seed++
	var otherOrder []int
	for idx := range 100 {
		otherOrder = append(otherOrder, other.spanSize(idx))
	}
	if reflect.DeepEqual(orders[0], orders[1]) || reflect.DeepEqual(orders[0], otherOrder) {
		t.Fatal("the shuffle does not depend on the block and the seed")
	}
}

func checkConversationGrowingHistory(t *testing.T) {
	reset, noReset := testWorkload(profileHistoryReset, 250), testWorkload(profileHistoryGrowth, 250)
	prompt := func(w conversationWorkload, turn int) int { return len(w.payload(turn * 4)) }
	for _, tc := range []struct{ turn, reset, noReset int }{
		{turn: 0, reset: 8 << 10, noReset: 8 << 10},
		{turn: 1, reset: 40 << 10, noReset: 40 << 10},
		{turn: 63, reset: 2024 << 10, noReset: 2024 << 10},
		{turn: 64, reset: 8 << 10, noReset: 2 << 20},
		{turn: 200, reset: (8 + 32*8) << 10, noReset: 2 << 20},
	} {
		if got := prompt(reset, tc.turn); got != tc.reset {
			t.Errorf("reset turn %d: prompt of %d bytes, want %d", tc.turn, got, tc.reset)
		}
		if got := prompt(noReset, tc.turn); got != tc.noReset {
			t.Errorf("no reset turn %d: prompt of %d bytes, want %d", tc.turn, got, tc.noReset)
		}
	}
	others := make(map[int]bool)
	for idx := range reset.spans() {
		if idx%4 != 0 {
			others[reset.spanSize(idx)] = true
		}
	}
	if want := map[int]bool{2 << 10: true, 16 << 10: true, 64 << 10: true}; !maps.Equal(others, want) {
		t.Fatalf("the other spans have the sizes %v", others)
	}
	if reset.spans() != 1000 {
		t.Fatalf("250 turns have %d spans", reset.spans())
	}
}

func checkConversationRepeatability(t *testing.T) {
	for _, variant := range []string{variantRepeated, variantVariation} {
		w := testWorkload(profileHistoryReset, 3)
		w.Variant = variant
		first, firstSum := w.manifest()
		second, secondSum := w.manifest()
		if !reflect.DeepEqual(first, second) || firstSum != secondSum || first.Version != 1 || first.Seed != 7 {
			t.Fatalf("%s: two generations differ", variant)
		}
		other := w
		other.Seed++
		if _, sum := other.manifest(); sum == firstSum {
			t.Fatalf("%s: the seed does not change the data", variant)
		}
	}
}

func checkConversationAlteredData(t *testing.T) {
	w := testWorkload(profileSmall, 8)
	_, want := w.manifest()
	if got := checksumOf(conversationResponse(w)); got != want {
		t.Fatalf("correct data: %+v, want %+v", got, want)
	}
	for name, change := range map[string]func(*tracev1.Trace){
		"lost span":   func(trace *tracev1.Trace) { trace.Spans = trace.Spans[1:] },
		"one byte":    func(trace *tracev1.Trace) { trace.Spans[3].Span[2000] ^= 1 },
		"short span":  func(trace *tracev1.Trace) { trace.Spans[3].Span = trace.Spans[3].Span[:2047] },
		"span id":     func(trace *tracev1.Trace) { trace.Spans[3].SpanId = "other" },
		"changed tag": func(trace *tracev1.Trace) { trace.Spans[3].Tags[1].Value = intTagValue(99) },
		"lost null":   func(trace *tracev1.Trace) { trace.Spans[0].Tags[4].Value = strTagValue("") },
	} {
		traces := conversationResponse(w)
		change(traces[0])
		if checksumOf(traces) == want {
			t.Errorf("the checksum missed: %s", name)
		}
	}
}

func checkConversationBoundedBatches(t *testing.T) {
	for _, w := range []conversationWorkload{testWorkload(profileSmall, 100000), testWorkload(profileMixed, 1000), testWorkload(profileHistoryGrowth, 250)} {
		start := 0
		for start < w.spans() {
			end := w.batchEnd(start)
			size := 0
			for idx := start; idx < end; idx++ {
				size += w.spanSize(idx)
			}
			if end <= start || end-start > 1000 || size > 16<<20 {
				t.Fatalf("%s: batch %d to %d of %d bytes", w.Profile, start, end, size)
			}
			start = end
		}
		if start != w.spans() {
			t.Fatalf("%s: the batches end at %d of %d", w.Profile, start, w.spans())
		}
	}
}

func checkConversationSettings(t *testing.T) {
	t.Setenv(envConversationProfile, profileHistoryGrowth)
	t.Setenv(envConversationCount, "65")
	t.Setenv(envConversationSeed, "9")
	t.Setenv(envConversationVariant, variantVariation)
	// Empty selects the default, whatever the caller has exported.
	t.Setenv(envConversationReceive, "")
	w, receive, err := conversationFromEnv()
	if want := (conversationWorkload{Profile: profileHistoryGrowth, Variant: variantVariation, Count: 65, Seed: 9}); err != nil || w != want || receive != 50<<20 {
		t.Fatalf("got %+v, %d, %v", w, receive, err)
	}
	t.Setenv(envConversationCount, "many")
	if _, _, err = conversationFromEnv(); err == nil {
		t.Fatal("a count that is no number was accepted")
	}
	variation := testWorkload(profileReference, 1000)
	variation.Variant = variantVariation
	for _, invalid := range []conversationWorkload{
		variation, testWorkload(profileReference, 30), testWorkload(profileMixed, 150), testWorkload(profileSmall, 0), testWorkload("a5", 100),
	} {
		if invalid.validate() == nil {
			t.Errorf("accepted %+v", invalid)
		}
	}
}

func checkConversationOutcomes(t *testing.T) {
	w := testWorkload(profileSmall, 8)
	_, want := w.manifest()
	tc := streamCompareCase{name: "conversation", query: w.query(time.Unix(1700000000, 0)), want: want}
	alive := func() ([]string, int) { return nil, 0 }
	altered := conversationResponse(w)
	altered[0].Spans[0].Span[100] ^= 1
	for _, mode := range []string{modeUnary, modeStreaming} {
		good := conversationCall(t.Context(), &cannedTraceClient{traces: conversationResponse(w)}, &tc, mode, alive)
		if good.Outcome != "succeeded" || good.failed() || good.Spans != 8 {
			t.Errorf("%s: %+v", mode, good)
		}
		bad := conversationCall(t.Context(), &cannedTraceClient{traces: altered}, &tc, mode, alive)
		if bad.Outcome != "mismatch" || !bad.failed() || bad.FirstCompleteTraceMs != 0 {
			t.Errorf("%s: altered data: %+v", mode, bad)
		}
	}
	for _, refusal := range []struct {
		err    error
		want   string
		failed bool
	}{
		{err: status.Error(codes.ResourceExhausted, "grpc: received message larger than max (9 vs. 4)"), want: "refused: gRPC message limit"},
		{err: status.Error(codes.Internal, "broken"), want: "failed: Internal", failed: true},
	} {
		got := conversationCall(t.Context(), refusingTraceClient{err: refusal.err}, &tc, modeUnary, alive)
		if got.Outcome != refusal.want || got.failed() != refusal.failed || got.FirstCompleteTraceMs != 0 || got.Error == "" {
			t.Errorf("%v: %+v", refusal.err, got)
		}
	}
}
