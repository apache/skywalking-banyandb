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
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/pprof/profile"
	"github.com/onsi/gomega"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

const (
	envStreamLarge      = "DQB_STREAM_LARGE"
	envStreamLargeSpans = "DQB_STREAM_LARGE_SPANS"

	// streamLargeSpans is the size of the large scan. A unary query cannot return it.
	streamLargeSpans = 10000000
	// streamLargeHeldMiB is the most memory that the streamed scan may hold on any server.
	streamLargeHeldMiB = 64
	// streamLargeGrowthShare is the share of --allowed-bytes by which the peak RSS of a server may grow over its baseline
	// during the first streamed scan.
	streamLargeGrowthShare = 0.25
	// streamLargeTTLDays keeps all the data. Its spans are one second apart and cover 116 days, and a write removes the
	// segments that are older than the TTL before it.
	streamLargeTTLDays = 365
	// streamLargeRepeats is the fewest repetitions that can pass.
	streamLargeRepeats = 3

	apiNative = "native"
	apiBydbQL = "BydbQL"
)

// streamLargeSample is one API in one repetition. It has servers of its own: the first query they get is the streamed scan,
// and the unary one comes last, because a failed unary scan can leave the liaison over its memory limit.
type streamLargeSample struct {
	GrowthMiB       map[string]float64 `json:"growth_mib"`
	HeldMiB         map[string]float64 `json:"held_mib"`
	AttributedMiB   map[string]float64 `json:"attributed_mib"`
	LiveGrowthMiB   map[string]float64 `json:"live_growth_mib"`
	IdleLiveMiB     map[string]float64 `json:"idle_live_mib"`
	PeakLiveMiB     map[string]float64 `json:"peak_live_mib"`
	HeapProfiles    map[string]int     `json:"heap_profiles"`
	HeapErrors      map[string]int     `json:"heap_profile_errors"`
	BaselineMiB     map[string]float64 `json:"baseline_mib"`
	CPUSeconds      map[string]float64 `json:"cpu_seconds"`
	API             string             `json:"api"`
	StreamError     string             `json:"stream_error,omitempty"`
	UnaryError      string             `json:"unary_error,omitempty"`
	UnaryOutcome    string             `json:"unary_outcome"`
	Dead            []string           `json:"dead_servers,omitempty"`
	Repeat          int                `json:"repeat"`
	Traces          int                `json:"traces"`
	Spans           int                `json:"spans"`
	Elements        int                `json:"elements,omitempty"`
	FirstSeconds    float64            `json:"first_seconds"`
	ScanSeconds     float64            `json:"scan_seconds"`
	PayloadBytes    uint64             `json:"payload_bytes"`
	OOMKills        int                `json:"oom_kills"`
	Match           bool               `json:"match"`
	UnarySucceeded  bool               `json:"unary_succeeded"`
	UnaryPeakLiaMiB float64            `json:"unary_peak_liaison_mib"`
}

// streamLargeReport is the machine-readable result of the large scan.
type streamLargeReport struct {
	GoVersion     string              `json:"go_version"`
	Revision      string              `json:"revision"`
	CPULimit      string              `json:"cpu_limit"`
	MemoryLimit   string              `json:"memory_limit"`
	Engine        string              `json:"engine"`
	Samples       []streamLargeSample `json:"samples"`
	BaseNanos     int64               `json:"base_nanos"`
	Spans         int                 `json:"spans"`
	Elements      int                 `json:"elements,omitempty"`
	DedupWindowNS uint64              `json:"dedup_window_ns,omitempty"`
	SpanBytes     int                 `json:"span_bytes"`
	NodeBytes     int                 `json:"node_allowed_bytes"`
}

// TestTraceStreamLarge is the memory gate of the streamed trace query: a full scan that a unary query cannot answer completes,
// the scan holds no more than a fixed amount of memory on any server, and no server grows by more than a fixed share of its
// memory limit.
func TestTraceStreamLarge(t *testing.T) {
	runStreamLargeReport(t, engineTrace, runStreamLarge)
}

// runStreamLargeReport runs every API of the engine in every repetition and judges the gates.
func runStreamLargeReport(t *testing.T, engine string, runOne func(t *testing.T, dir, api string, repeat int, report *streamLargeReport) streamLargeSample) {
	if !getBool(envStreamLarge) {
		t.Skipf("set %s=1 and invoke run-docker.sh to run the large streamed %s scan", envStreamLarge, engine)
	}
	if !getBool(envInContainer) {
		t.Fatalf("%s=1 requires a container; invoke run-docker.sh", envStreamLarge)
	}
	gomega.RegisterTestingT(t)
	if err := logger.Init(logger.Logging{Env: "dev", Level: "warn"}); err != nil {
		t.Fatal(err)
	}
	report := &streamLargeReport{
		Engine: engine, GoVersion: runtime.Version(), Revision: os.Getenv("DQB_REVISION"), CPULimit: os.Getenv(envCPULimit), MemoryLimit: os.Getenv(envMemoryLimit),
		BaseNanos: time.Now().Truncate(time.Minute).UnixNano(), NodeBytes: streamCompareNodeBytes, SpanBytes: getInt(envSpanBytes, 128),
		Spans: getInt(envStreamLargeSpans, streamLargeSpans),
	}
	if engine == engineStream {
		report.Elements = report.Spans
		report.DedupWindowNS = uint64(streamLargeDedupWindow.Nanoseconds())
	}
	dir := getString(envReportDir, defaultReportDir)
	for repeat := range getInt(envStreamRepeats, streamLargeRepeats) {
		for _, api := range report.apis() {
			report.Samples = append(report.Samples, runOne(t, dir, api, repeat, report))
			if err := report.write(dir); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, gate := range report.gates() {
		if gate.verdict != "pass" {
			t.Errorf("%s: %s", gate.name, gate.verdict)
		}
	}
}

func runStreamLarge(t *testing.T, dir, api string, repeat int, report *streamLargeReport) streamLargeSample {
	logDir := filepath.Join(dir, "logs", fmt.Sprintf("large-%s-%d", api, repeat))
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cluster := startStreamCompareCluster(t, logDir, traceCompareModel(streamLargeTTLDays))
	defer cluster.stop()
	cfg := Config{
		Engine: engineTrace, Cardinality: report.Spans, SpansPerTrace: defaultSpansPerTrace, SpanDist: spanDistUniform,
		FilterSelectivity: defaultSelectivity, SpanBytes: report.SpanBytes, Writers: defaultWriters,
	}
	base := time.Unix(0, report.BaseNanos)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Hour)
	defer cancel()
	written := time.Now()
	shape := deriveTraceShape(report.Spans, cfg.SpansPerTrace, cfg.SpanDist)
	writer := tracev1.NewTraceServiceClient(cluster.conn)
	if err := cluster.writeSlices(ctx, shape.TraceCount, cfg.SpansPerTrace, func(ctx context.Context, first, end int) error {
		return writeTraceRange(ctx, writer, cfg, shape, first, end, base)
	}); err != nil {
		t.Fatal(err)
	}
	t.Logf("%s/%d: wrote %d spans in %s", api, repeat, report.Spans, time.Since(written).Round(time.Second))
	full := fullScanCase(cfg, shape, base)
	// A limit of more than 100,000 traces is refused as such, so the scan asks for every trace, as a client lists them all.
	full.query = proto.Clone(full.query).(*tracev1.QueryRequest)
	full.query.Limit = math.MaxInt32
	var client tracev1.TraceServiceClient = tracev1.NewTraceServiceClient(cluster.conn)
	if api == apiBydbQL {
		client = bydbqlTraceClient{client: bydbqlv1.NewBydbQLServiceClient(cluster.conn)}
	}
	return cluster.largeSample(ctx, t, api, repeat,
		func() (streamCompareCall, error) { return callStreaming(ctx, client, &full) },
		func() (streamCompareCall, error) { return callUnary(ctx, client, &full) })
}

// largeSample measures the streamed scan as the first query of the servers, and then the unary one.
func (c *streamCompareCluster) largeSample(ctx context.Context, t *testing.T, api string, repeat int,
	streamed, unary func() (streamCompareCall, error),
) streamLargeSample {
	if err := c.recordSeededRSS(); err != nil {
		t.Fatal(err)
	}
	kills := oomKills()
	sample := streamLargeSample{
		API: api, Repeat: repeat, GrowthMiB: make(map[string]float64), BaselineMiB: make(map[string]float64), CPUSeconds: make(map[string]float64),
	}
	heaps, err := c.startHeldWatch(ctx, filepath.Join(getString(envReportDir, defaultReportDir), "heap", fmt.Sprintf("%s-%d", api, repeat)))
	if err != nil {
		t.Fatal(err)
	}
	usage := c.startUsage()
	started := time.Now()
	call, err := streamed()
	c.finishUsage(usage)
	heaps.finish(ctx, &sample)
	if err != nil {
		sample.StreamError = err.Error()
		call.completion = time.Since(started)
	}
	sample.Match, sample.Traces, sample.Spans = call.match, call.got.traces, call.got.spans
	sample.FirstSeconds, sample.ScanSeconds, sample.PayloadBytes = call.first.Seconds(), call.completion.Seconds(), call.bytes
	for role, used := range usage {
		sample.BaselineMiB[role] = float64(used.IdleRSSBytes) / (1 << 20)
		sample.GrowthMiB[role] = (float64(used.PeakRSSBytes) - float64(used.IdleRSSBytes)) / (1 << 20)
		sample.CPUSeconds[role] = used.CPUSeconds
	}
	t.Logf("%s/%d: streamed %d rows in %.1fs, match %t, held %v, growth %v %s", api, repeat, sample.Spans, sample.ScanSeconds, sample.Match,
		sample.HeldMiB, sample.GrowthMiB, sample.StreamError)

	usage = c.startUsage()
	_, err = unary()
	c.finishUsage(usage)
	sample.UnaryPeakLiaMiB = float64(usage["liaison"].PeakRSSBytes) / (1 << 20)
	sample.UnarySucceeded = err == nil
	if err != nil {
		sample.UnaryError = err.Error()
	}
	for _, server := range c.servers {
		if server.exited() {
			sample.Dead = append(sample.Dead, server.role)
		}
	}
	sample.OOMKills = oomKills() - kills
	sample.UnaryOutcome = unaryOutcome(err, sample.Dead, sample.OOMKills)
	t.Logf("%s/%d: unary: %s: %s", api, repeat, sample.UnaryOutcome, sample.UnaryError)
	return sample
}

// streamLargeSlice is how many rows are written before the servers get time to catch up.
const streamLargeSlice = 1000000

// writeSlices writes count traces or entities of rowsEach rows and waits after every slice until the servers have stored it.
// They reject writes under memory pressure when they get all of it at once, and a repeated write would duplicate rows.
func (c *streamCompareCluster) writeSlices(ctx context.Context, count, rowsEach int, writeRange func(ctx context.Context, first, end int) error) error {
	step := max(1, streamLargeSlice/rowsEach)
	for start := 0; start < count; start += step {
		end := min(start+step, count)
		perWriter := (end - start + defaultWriters - 1) / defaultWriters
		write := func() error {
			group, groupCtx := errgroup.WithContext(ctx)
			for first := start; first < end; first += perWriter {
				group.Go(func() error {
					return writeRange(groupCtx, first, min(first+perWriter, end))
				})
			}
			return group.Wait()
		}
		if start == 0 {
			// The schema reaches the liaison a moment after it is healthy.
			gomega.Eventually(write, time.Minute, time.Second).Should(gomega.Succeed())
		} else if err := write(); err != nil {
			return fmt.Errorf("cannot write %d to %d: %w", start, end, err)
		}
		if err := c.waitQuiet(3); err != nil {
			return err
		}
	}
	return nil
}

// streamQueryFrames are the functions under which a streamed trace, measure or stream scan allocates: the query packages and processors, the
// scan of a data node and its sink, the stream of the liaison, its senders and its receivers from the data nodes, and the
// gRPC transport. The transport serves other calls too, and all of it is counted.
var streamQueryFrames = regexp.MustCompile(`skywalking-banyandb/(pkg/query|banyand/query|banyand/dquery)[/.]|` +
	`banyand/stream\.\(\*(streamVecScan|orderedTSVecScan|orderedIndexVecScan)\)|banyand/stream\.\(\*stream\)\.queryVectorized|` +
	`banyand/trace\.\(\*queryResult\)\.loadTraceCursors|banyand/measure\.\(\*(decodePool|queryResult|windowScan)\)|` +
	`banyand/queue/sub\.\(\*server\)\.Scan$|banyand/queue/sub\.\(\*scanSink\)|` +
	`banyand/queue/pub\.\(\*nodeStream\)|banyand/queue/pub\.\(\*pub\)\.(Scatter|openScan)|` +
	`banyand/liaison/grpc\.\(\*(traceService|measureService|streamService|bydbQLService)\)\.(StreamQuery|streamTraces|streamDataPoints|streamElements|relayElements)|` +
	`banyand/liaison/grpc\.(newStreamSender|\(\*streamSender\)|\(\*resultStream)|` +
	`google\.golang\.org/grpc/internal/transport\.|google\.golang\.org/grpc\.\(\*parser\)`)

// heapSplit is the live heap of a process at its last collection and the part of it that the streamed scan allocated, in bytes.
type heapSplit struct {
	live  float64
	query float64
}

func readHeap(ctx context.Context, addr string) (heapSplit, *profile.Profile, error) {
	var split heapSplit
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/debug/pprof/heap", http.NoBody)
	if err != nil {
		return split, nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return split, nil, err
	}
	defer resp.Body.Close()
	prof, err := profile.Parse(resp.Body)
	if err != nil {
		return split, nil, err
	}
	index := slices.IndexFunc(prof.SampleType, func(t *profile.ValueType) bool { return t.Type == "inuse_space" })
	if index < 0 {
		return split, nil, errors.New("the heap profile has no inuse_space")
	}
	for _, sample := range prof.Sample {
		value := float64(sample.Value[index])
		split.live += value
		if slices.ContainsFunc(sample.Location, func(location *profile.Location) bool {
			return slices.ContainsFunc(location.Line, func(line profile.Line) bool {
				return line.Function != nil && streamQueryFrames.MatchString(line.Function.Name)
			})
		}) {
			split.query += value
		}
	}
	return split, prof, nil
}

// writeHeapProfile preserves evidence for diagnosing a failed memory gate.
func writeHeapProfile(dir, name string, prof *profile.Profile) error {
	f, err := os.Create(filepath.Join(dir, name+".pb.gz"))
	if err != nil {
		return err
	}
	writeErr := prof.Write(f)
	return errors.Join(writeErr, f.Close())
}

// heldWatch takes a heap profile of every server every half second while the streamed scan runs. The memory that the scan holds
// on a server is the larger of what its functions allocated and is still live, and how much the whole live heap grew over
// the idle one, so what it leaves to other parts of the process counts as well.
type heldWatch struct {
	profileDir string
	cancel     context.CancelFunc
	idle       map[string]heapSplit
	peak       map[string]heapSplit
	samples    map[string]int
	errors     map[string]int
	servers    []*serverProcess
	group      sync.WaitGroup
	mu         sync.Mutex
}

func (c *streamCompareCluster) startHeldWatch(ctx context.Context, profileDir string) (*heldWatch, error) {
	if err := os.MkdirAll(profileDir, 0o755); err != nil {
		return nil, err
	}
	w := &heldWatch{profileDir: profileDir, idle: make(map[string]heapSplit), peak: make(map[string]heapSplit), samples: make(map[string]int), errors: make(map[string]int)}
	for _, server := range c.servers {
		idle, prof, err := readHeap(ctx, server.pprof)
		if err != nil {
			return nil, fmt.Errorf("cannot read the idle heap of %s: %w", server.role, err)
		}
		if err = writeHeapProfile(profileDir, server.role+"-idle", prof); err != nil {
			return nil, err
		}
		w.idle[server.role] = idle
	}
	ctx, w.cancel = context.WithCancel(ctx)
	for _, server := range c.servers {
		w.group.Add(1)
		go func() {
			defer w.group.Done()
			ticker := time.NewTicker(heldWatchInterval)
			defer ticker.Stop()
			for {
				w.read(ctx, server, true)
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
	}
	w.servers = c.servers
	return w, nil
}

// heldWatchInterval is how often the heap of every server is read during the scan.
const heldWatchInterval = 500 * time.Millisecond

// read takes a heap profile of a server. Only one taken during the scan counts as a profile, and a read that failed, apart
// from one that the end of the scan canceled, is an error.
func (w *heldWatch) read(ctx context.Context, server *serverProcess, during bool) {
	split, prof, err := readHeap(ctx, server.pprof)
	w.mu.Lock()
	defer w.mu.Unlock()
	if err != nil {
		if ctx.Err() == nil {
			w.errors[server.role]++
		}
		return
	}
	peak := w.peak[server.role]
	for name, increased := range map[string]bool{"live": split.live > peak.live, "query": split.query > peak.query} {
		if increased {
			if err = writeHeapProfile(w.profileDir, server.role+"-peak-"+name, prof); err != nil {
				w.errors[server.role]++
			}
		}
	}
	w.peak[server.role] = heapSplit{live: max(peak.live, split.live), query: max(peak.query, split.query)}
	if during {
		w.samples[server.role]++
	}
}

func (w *heldWatch) finish(ctx context.Context, sample *streamLargeSample) {
	w.cancel()
	w.group.Wait()
	// The profile shows the heap at the last collection, which can be one of the scan.
	for _, server := range w.servers {
		w.read(ctx, server, false)
	}
	sample.HeldMiB, sample.AttributedMiB, sample.LiveGrowthMiB = make(map[string]float64), make(map[string]float64), make(map[string]float64)
	sample.IdleLiveMiB, sample.PeakLiveMiB = make(map[string]float64), make(map[string]float64)
	sample.HeapProfiles, sample.HeapErrors = make(map[string]int), make(map[string]int)
	for role, idle := range w.idle {
		peak := w.peak[role]
		sample.HeapProfiles[role], sample.HeapErrors[role] = w.samples[role], w.errors[role]
		sample.AttributedMiB[role] = peak.query / (1 << 20)
		sample.IdleLiveMiB[role], sample.PeakLiveMiB[role] = idle.live/(1<<20), peak.live/(1<<20)
		sample.LiveGrowthMiB[role] = (peak.live - idle.live) / (1 << 20)
		sample.HeldMiB[role] = max(sample.AttributedMiB[role], sample.LiveGrowthMiB[role])
	}
}

// exited reports whether the process ended before it was stopped.
func (p *serverProcess) exited() bool {
	body, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", p.command.Process.Pid))
	if err != nil {
		return true
	}
	// It stays a zombie until it is waited for.
	fields := strings.Fields(string(body[strings.LastIndexByte(string(body), ')')+1:]))
	return len(fields) == 0 || fields[0] == "Z"
}

// oomKills returns how many processes of the container the kernel has killed for want of memory.
func oomKills() int {
	body, err := os.ReadFile("/sys/fs/cgroup/memory.events")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(body), "\n") {
		if value, ok := strings.CutPrefix(line, "oom_kill "); ok {
			kills, _ := strconv.Atoi(value)
			return kills
		}
	}
	return 0
}

// unaryOutcome tells a refusal from a crash.
func unaryOutcome(err error, dead []string, oomKills int) string {
	var message string
	if err != nil {
		message = status.Convert(err).Message()
	}
	switch {
	case oomKills > 0:
		return "killed by the kernel for memory: " + strings.Join(dead, ", ")
	case len(dead) > 0:
		return "server exited: " + strings.Join(dead, ", ")
	case err == nil:
		return "succeeded"
	case strings.Contains(message, "larger than max"):
		return "refused: gRPC message limit"
	case status.Code(err) == codes.ResourceExhausted && strings.Contains(message, "per_query_limit"):
		return "refused: per-query memory limit"
	case status.Code(err) == codes.ResourceExhausted:
		return "refused: other resource limit"
	case strings.Contains(message, "trace scan timed out"):
		return "failed: scan time limit"
	case status.Code(err) == codes.DeadlineExceeded:
		return "failed: timeout"
	default:
		return "failed: " + status.Code(err).String()
	}
}

type streamLargeGate struct {
	name    string
	verdict string
}

// apis are the APIs that stream the engine.
func (r *streamLargeReport) apis() []string {
	if r.Engine == engineMeasure || r.Engine == engineStream {
		return []string{apiNative}
	}
	return []string{apiNative, apiBydbQL}
}

// unit is what the rows of the engine are called.
func (r *streamLargeReport) unit() string {
	if r.Engine == engineStream {
		return "elements"
	}
	if r.Engine == engineMeasure {
		return "data points"
	}
	return "spans"
}

// gates judges every repetition. One that misses a gate fails it, whatever the others did.
func (r *streamLargeReport) gates() []streamLargeGate {
	var out []streamLargeGate
	judge := func(name string, samples []streamLargeSample, miss func(*streamLargeSample) string) {
		gate := streamLargeGate{name: name, verdict: "pass"}
		var misses []string
		for i := range samples {
			if reason := miss(&samples[i]); reason != "" {
				misses = append(misses, fmt.Sprintf("repetition %d %s", samples[i].Repeat+1, reason))
			}
		}
		switch {
		case len(misses) > 0:
			gate.verdict = "FAIL: " + strings.Join(misses, "; ")
		case r.Spans != streamLargeSpans:
			gate.verdict = fmt.Sprintf("inconclusive: the gate is for %d %s", streamLargeSpans, r.unit())
		case len(samples) < streamLargeRepeats:
			gate.verdict = fmt.Sprintf("inconclusive: %d of at least %d repetitions", len(samples), streamLargeRepeats)
		}
		out = append(out, gate)
	}
	for _, api := range r.apis() {
		samples := slices.DeleteFunc(slices.Clone(r.Samples), func(s streamLargeSample) bool { return s.API != api })
		judge(api+": the unary full scan does not succeed", samples, func(s *streamLargeSample) string {
			if s.UnarySucceeded {
				return "succeeded"
			}
			if r.Engine == engineStream && !strings.HasPrefix(s.UnaryOutcome, "refused: ") {
				return "did not establish a clean capacity refusal: " + s.UnaryOutcome
			}
			return ""
		})
		judge(api+": the streamed full scan is complete and correct", samples, func(s *streamLargeSample) string {
			switch {
			case s.StreamError != "":
				return s.StreamError
			case !s.Match:
				return fmt.Sprintf("returned wrong data: %d %s", s.Spans, r.unit())
			}
			return ""
		})
		judge(fmt.Sprintf("%s: the streamed scan holds at most %d MiB on every server", api, streamLargeHeldMiB), samples,
			func(s *streamLargeSample) string {
				var over []string
				for _, role := range streamLargeServers {
					held, measured := s.HeldMiB[role]
					switch {
					case !measured || s.HeapProfiles[role] == 0:
						over = append(over, role+" not measured")
					case s.HeapErrors[role] > 0:
						over = append(over, fmt.Sprintf("%s missed %d heap profiles", role, s.HeapErrors[role]))
					case held > streamLargeHeldMiB:
						over = append(over, fmt.Sprintf("%s %.1f MiB", role, held))
					}
				}
				return strings.Join(over, ", ")
			})
		limit := r.growthLimitMiB()
		judge(fmt.Sprintf("%s: no server grows by more than %.0f MiB, %.0f%% of its memory limit, during the first streamed scan", api, limit,
			100*streamLargeGrowthShare), samples,
			func(s *streamLargeSample) string {
				var over []string
				for _, role := range streamLargeServers {
					growth, measured := s.GrowthMiB[role]
					if !measured || s.BaselineMiB[role] <= 0 {
						over = append(over, role+" not measured")
					} else if limit <= 0 || growth > limit {
						over = append(over, fmt.Sprintf("%s +%.1f MiB", role, growth))
					}
				}
				return strings.Join(over, ", ")
			})
	}
	return out
}

var streamLargeServers = []string{"data-0", "data-1", "liaison"}

// growthLimitMiB is the most by which a server may grow: a share of the memory limit of every server.
func (r *streamLargeReport) growthLimitMiB() float64 {
	return streamLargeGrowthShare * float64(r.NodeBytes) / (1 << 20)
}

func (r *streamLargeReport) write(dir string) error {
	body, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(dir, r.Engine+"-stream-large.json"), append(body, '\n'), 0o600); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, r.Engine+"-stream-large.md"), []byte(r.markdown()), 0o600)
}

func (r *streamLargeReport) markdown() string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Large streamed %s scan\n\n%s, revision %s, %s CPUs and %s memory for all processes, %d %s", r.Engine,
		r.GoVersion, r.Revision, r.CPULimit, r.MemoryLimit, r.Spans, r.unit())
	if r.Engine == engineTrace {
		fmt.Fprintf(&b, " of %d bytes", r.SpanBytes)
	}
	b.WriteString(".\n\n")
	if r.Engine == engineStream {
		b.WriteString("Timestamp-ordered elements use a fixed 20 ms deduplication window and unique IDs spaced 1 ms apart. " +
			"Query-wide exact deduplication and index-key ordering are outside this memory gate. Native service only; no BydbQL claim. " +
			"Each repetition starts fresh servers; the first data query is streaming, followed by unary on the same fixture. " +
			"Only a clean resource refusal establishes the unary capacity limit; timeouts, crashes and OOM kills fail that gate.\n\n")
	}
	b.WriteString("| Gate | Result |\n| --- | --- |\n")
	for _, gate := range r.gates() {
		fmt.Fprintf(&b, "| %s | %s |\n", gate.name, gate.verdict)
	}
	fmt.Fprintf(&b, "\nMemory that the streamed scan holds, in MiB: the larger of the live heap that its goroutines allocated and the growth "+
		"of the whole live heap over the idle one, at the peak of heap profiles taken every half second and once after the scan. It may be %d MiB.\n\n", streamLargeHeldMiB)
	b.WriteString("| API | Repetition | data-0 | data-1 | liaison | Profiles during the scan | Failed reads |\n| --- | ---: | --- | --- | --- | --- | --- |\n")
	for _, s := range r.Samples {
		fmt.Fprintf(&b, "| %s | %d |", s.API, s.Repeat+1)
		for _, role := range streamLargeServers {
			fmt.Fprintf(&b, " %.1f (allocated %.1f, live %.0f to %.0f) |", s.HeldMiB[role], s.AttributedMiB[role], s.IdleLiveMiB[role], s.PeakLiveMiB[role])
		}
		fmt.Fprintf(&b, " %d, %d, %d | %d, %d, %d |\n", s.HeapProfiles["data-0"], s.HeapProfiles["data-1"], s.HeapProfiles["liaison"],
			s.HeapErrors["data-0"], s.HeapErrors["data-1"], s.HeapErrors["liaison"])
	}
	fmt.Fprintf(&b, "\nPeak RSS of the first streamed scan over the RSS before it, in MiB, with the baseline in brackets. The servers may grow by "+
		"%.0f MiB.\n\n", r.growthLimitMiB())
	b.WriteString("| API | Repetition | data-0 | data-1 | liaison | client | Rows | Correct | First s | Scan s | Rows/s | Data node CPU s | Unary |\n" +
		"| --- | ---: | --- | --- | --- | --- | ---: | --- | ---: | ---: | ---: | --- | --- |\n")
	for _, s := range r.Samples {
		fmt.Fprintf(&b, "| %s | %d |", s.API, s.Repeat+1)
		for _, role := range append(slices.Clone(streamLargeServers), roleClient) {
			fmt.Fprintf(&b, " +%.1f (%.0f) |", s.GrowthMiB[role], s.BaselineMiB[role])
		}
		fmt.Fprintf(&b, " %d | %t | %.2f | %.1f | %.0f | %.1f, %.1f | %s |\n", s.Spans, s.Match, s.FirstSeconds, s.ScanSeconds,
			float64(s.Spans)/max(s.ScanSeconds, 0.001), s.CPUSeconds["data-0"], s.CPUSeconds["data-1"], s.UnaryOutcome)
	}
	b.WriteString("\n## Unary errors\n\n")
	for _, s := range r.Samples {
		fmt.Fprintf(&b, "- %s, repetition %d, liaison peak RSS %.0f MiB, %d OOM kills: `%s`\n", s.API, s.Repeat+1, s.UnaryPeakLiaMiB, s.OOMKills, s.UnaryError)
	}
	return b.String()
}

func TestStreamLargeGates(t *testing.T) {
	good := func(api string, repeat int) streamLargeSample {
		return streamLargeSample{
			API: api, Repeat: repeat, Match: true, Traces: 2, Spans: 40, UnaryError: "refused",
			HeldMiB:      map[string]float64{"data-0": 64, "data-1": 20, "liaison": 30},
			HeapProfiles: map[string]int{"data-0": 30, "data-1": 30, "liaison": 30},
			GrowthMiB:    map[string]float64{"data-0": 384, "data-1": 90, "liaison": -3, roleClient: 500},
			BaselineMiB:  map[string]float64{"data-0": 50, "data-1": 50, "liaison": 50, roleClient: 50},
		}
	}
	const (
		gateUnary = iota
		gateComplete
		gateHeld
		gateGrowth
		gatesPerAPI
	)
	for _, tc := range []struct {
		change  func(*streamLargeSample)
		name    string
		verdict string
		gate    int
		repeats int
	}{
		{name: "at the limits", repeats: 3, gate: gateHeld, verdict: "pass"},
		{name: "two repetitions", repeats: 2, gate: gateHeld, verdict: "inconclusive"},
		{
			name: "held on one data node once", repeats: 3, gate: gateHeld, verdict: "FAIL: repetition 2 data-0 64.1 MiB",
			change: func(s *streamLargeSample) { s.HeldMiB["data-0"] = 64.1 },
		},
		{
			name: "held on the liaison", repeats: 3, gate: gateHeld, verdict: "FAIL: repetition 2 liaison 65.0 MiB",
			change: func(s *streamLargeSample) { s.HeldMiB["liaison"] = 65 },
		},
		{
			name: "no heap profile", repeats: 3, gate: gateHeld, verdict: "FAIL: repetition 2 data-1 not measured",
			change: func(s *streamLargeSample) { s.HeapProfiles["data-1"] = 0 },
		},
		{
			name: "a failed heap profile", repeats: 3, gate: gateHeld, verdict: "FAIL: repetition 2 data-0 missed 1 heap profiles",
			change: func(s *streamLargeSample) { s.HeapErrors = map[string]int{"data-0": 1} },
		},
		{
			name: "no held value", repeats: 3, gate: gateHeld, verdict: "FAIL: repetition 2 liaison not measured",
			change: func(s *streamLargeSample) { delete(s.HeldMiB, "liaison") },
		},
		{
			name: "growth of one data node once", repeats: 3, gate: gateGrowth, verdict: "FAIL: repetition 2 data-0 +384.1 MiB",
			change: func(s *streamLargeSample) { s.GrowthMiB["data-0"] = 384.1 },
		},
		{
			name: "growth of the liaison", repeats: 3, gate: gateGrowth, verdict: "FAIL: repetition 2 liaison +400.0 MiB",
			change: func(s *streamLargeSample) { s.GrowthMiB["liaison"] = 400 },
		},
		{
			name: "no growth measurement", repeats: 3, gate: gateGrowth, verdict: "FAIL: repetition 2 data-1 not measured",
			change: func(s *streamLargeSample) { delete(s.GrowthMiB, "data-1") },
		},
		{
			name: "no baseline", repeats: 3, gate: gateGrowth, verdict: "FAIL: repetition 2 data-1 not measured",
			change: func(s *streamLargeSample) { s.BaselineMiB["data-1"] = 0 },
		},
		{name: "wrong data", repeats: 3, gate: gateComplete, verdict: "FAIL: repetition 2 returned wrong data", change: func(s *streamLargeSample) { s.Match = false }},
		{name: "failed stream", repeats: 3, gate: gateComplete, verdict: "FAIL: repetition 2 timed out", change: func(s *streamLargeSample) { s.StreamError = "timed out" }},
		{name: "unary answered", repeats: 3, gate: gateUnary, verdict: "FAIL: repetition 2 succeeded", change: func(s *streamLargeSample) { s.UnarySucceeded = true }},
	} {
		for apiIdx, api := range []string{apiNative, apiBydbQL} {
			report := &streamLargeReport{Spans: streamLargeSpans, NodeBytes: streamCompareNodeBytes}
			for repeat := range tc.repeats {
				for _, each := range []string{apiNative, apiBydbQL} {
					sample := good(each, repeat)
					if each == api && repeat == 1 && tc.change != nil {
						tc.change(&sample)
					}
					report.Samples = append(report.Samples, sample)
				}
			}
			gates := report.gates()
			if len(gates) != 2*gatesPerAPI {
				t.Fatalf("got %d gates", len(gates))
			}
			for i, gate := range gates {
				want := "pass"
				if tc.repeats < streamLargeRepeats {
					want = "inconclusive"
				}
				if i == gatesPerAPI*apiIdx+tc.gate {
					want = tc.verdict
				}
				if !strings.HasPrefix(gate.verdict, want) {
					t.Errorf("%s, %s, %s: got %q, want %q", tc.name, api, gate.name, gate.verdict, want)
				}
			}
		}
	}
	noLimit := &streamLargeReport{Spans: streamLargeSpans}
	for repeat := range streamLargeRepeats {
		noLimit.Samples = append(noLimit.Samples, good(apiNative, repeat), good(apiBydbQL, repeat))
	}
	if gate := noLimit.gates()[gateGrowth]; !strings.HasPrefix(gate.verdict, "FAIL") {
		t.Errorf("a report without the memory limit: %s", gate.verdict)
	}
	smaller := &streamLargeReport{Spans: 1000, NodeBytes: streamCompareNodeBytes}
	for repeat := range 2 * streamLargeRepeats {
		smaller.Samples = append(smaller.Samples, good([]string{apiNative, apiBydbQL}[repeat%2], repeat/2))
	}
	for name, report := range map[string]*streamLargeReport{"no run": {Spans: streamLargeSpans, NodeBytes: streamCompareNodeBytes}, "a smaller scan": smaller} {
		for _, gate := range report.gates() {
			if !strings.HasPrefix(gate.verdict, "inconclusive") {
				t.Errorf("%s, %s: %s", name, gate.name, gate.verdict)
			}
		}
	}
}

func TestUnaryOutcome(t *testing.T) {
	refused := func(message string) error { return status.Error(codes.ResourceExhausted, message) }
	for _, tc := range []struct {
		err   error
		want  string
		dead  []string
		kills int
	}{
		{want: "succeeded"},
		{err: refused("query memory pool exhausted: per_query_limit (limit 1 bytes)"), want: "refused: per-query memory limit"},
		{err: refused("query memory pool exhausted"), want: "refused: other resource limit"},
		{err: refused("grpc: received message larger than max (5 vs. 4)"), want: "refused: gRPC message limit"},
		{err: status.Error(codes.DeadlineExceeded, "late"), want: "failed: timeout"},
		{err: errors.New("broken"), want: "failed: Unknown"},
		{err: status.Error(codes.Unknown, "scan on node a failed: trace scan timed out: context deadline exceeded"), want: "failed: scan time limit"},
		{err: status.Error(codes.Unavailable, "EOF"), dead: []string{"liaison"}, want: "server exited: liaison"},
		{err: status.Error(codes.Unavailable, "EOF"), dead: []string{"liaison"}, kills: 1, want: "killed by the kernel for memory: liaison"},
	} {
		if got := unaryOutcome(tc.err, tc.dead, tc.kills); got != tc.want {
			t.Errorf("%v: got %q, want %q", tc.err, got, tc.want)
		}
	}
}
