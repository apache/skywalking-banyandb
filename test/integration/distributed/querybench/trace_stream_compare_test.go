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
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/helpers"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
)

const (
	envStreamCompare     = "DQB_STREAM_COMPARE"
	envStreamCompareNode = "DQB_STREAM_COMPARE_NODE"
	envStreamRepeats     = "DQB_STREAM_REPEATS"
	envStreamSeconds     = "DQB_STREAM_CASE_SECONDS"
	envStreamSizes       = "DQB_CARDINALITIES"
	envStreamModes       = "DQB_STREAM_MODES"

	modeUnary     = "unary"
	modeStreaming = "streaming"

	roleClient = "client"

	streamCompareNodes      = 2
	streamCompareNodeBytes  = 1536 << 20
	streamCompareMaxSamples = 400
	streamComparePointCalls = 200
	streamCompareCancels    = 20
	streamCompareReceive    = 512 << 20
)

// TestTraceStreamCompareNode is not a test. It is one server process of TestTraceStreamCompare, which runs every role in
// a process of its own to tell the resources of the roles and the client apart.
func TestTraceStreamCompareNode(t *testing.T) {
	encoded := os.Getenv(envStreamCompareNode)
	if encoded == "" {
		t.Skip("started by TestTraceStreamCompare only")
	}
	gomega.RegisterTestingT(t)
	var nodeFlags []string
	if err := json.Unmarshal([]byte(encoded), &nodeFlags); err != nil {
		t.Fatal(err)
	}
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGUSR1)
	closeNode := setup.CMD(nodeFlags...)
	for received := range signals {
		if received == syscall.SIGTERM {
			break
		}
		// The comparison asks for it before it reads the memory of an idle server.
		debug.FreeOSMemory()
	}
	closeNode()
}

// TestTraceStreamCompare compares the unary and the streamed trace query on the same data. Every repetition starts new
// processes, writes the data again and alternates which mode runs first.
func TestTraceStreamCompare(t *testing.T) {
	runStreamCompareReport(t, engineTrace, "1000,10000,100000,1000000,2000000", runStreamCompare)
}

// runStreamCompareReport runs the comparison of a model at every size and repetition and writes its report after each.
func runStreamCompareReport(t *testing.T, model, sizes string,
	run func(t *testing.T, dir string, size, repeat int, report *streamCompareReport) []streamCompareSample,
) {
	if !getBool(envStreamCompare) {
		t.Skipf("set %s=1 and invoke run-docker.sh to compare unary with streamed %s queries", envStreamCompare, model)
	}
	if !getBool(envInContainer) {
		t.Fatalf("%s=1 requires a container; invoke run-docker.sh", envStreamCompare)
	}
	gomega.RegisterTestingT(t)
	if err := logger.Init(logger.Logging{Env: "dev", Level: "warn"}); err != nil {
		t.Fatal(err)
	}
	report := &streamCompareReport{
		Model: model, Repeats: getInt(envStreamRepeats, 5), CaseSeconds: getInt(envStreamSeconds, 10),
		GoVersion: runtime.Version(), CPULimit: os.Getenv(envCPULimit), MemoryLimit: os.Getenv(envMemoryLimit),
		Revision: os.Getenv("DQB_REVISION"), BaseNanos: time.Now().Truncate(time.Minute).UnixNano(), NodeBytes: streamCompareNodeBytes,
	}
	dir := getString(envReportDir, defaultReportDir)
	for _, field := range strings.Split(getString(envStreamSizes, sizes), ",") {
		size, err := strconv.Atoi(strings.TrimSpace(field))
		if err != nil {
			t.Fatalf("invalid %s: %v", envStreamSizes, err)
		}
		for repeat := range report.Repeats {
			report.Samples = append(report.Samples, run(t, dir, size, repeat, report)...)
			if err = report.write(dir); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, sample := range report.Samples {
		if sample.Mismatches > 0 {
			t.Errorf("%s/%d/%s: %d results differ from the data that was written", sample.Case, sample.Spans, sample.Mode, sample.Mismatches)
		}
	}
}

// serverProcess is one role of the cluster.
type serverProcess struct {
	command *exec.Cmd
	role    string
	pprof   string
}

func startServer(t *testing.T, role, logPath string, gomaxprocs int, nodeFlags ...string) *serverProcess {
	t.Helper()
	ports, err := test.AllocateFreePorts(2)
	if err != nil {
		t.Fatal(err)
	}
	pprofAddr := fmt.Sprintf("127.0.0.1:%d", ports[0])
	nodeFlags = append(nodeFlags, "--pprof-listener-addr="+pprofAddr, fmt.Sprintf("--observability-listener-addr=127.0.0.1:%d", ports[1]),
		fmt.Sprintf("--allowed-bytes=%d", streamCompareNodeBytes), "--logging-level=warn",
		"--schema-registry-mode="+setup.ModeProperty, "--node-discovery-mode="+setup.ModeFile,
		"--node-host-provider=flag", "--node-host=127.0.0.1")
	encoded, err := json.Marshal(nodeFlags)
	if err != nil {
		t.Fatal(err)
	}
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	command := exec.Command(os.Args[0], "-test.run=^TestTraceStreamCompareNode$", "-test.timeout=0") //nolint:gosec // starts this test binary again
	command.Env = append(os.Environ(), envStreamCompareNode+"="+string(encoded), fmt.Sprintf("GOMAXPROCS=%d", gomaxprocs))
	command.Stdout, command.Stderr = logFile, logFile
	if err = command.Start(); err != nil {
		t.Fatal(err)
	}
	_ = logFile.Close()
	return &serverProcess{command: command, role: role, pprof: pprofAddr}
}

func (p *serverProcess) stop() {
	_ = p.command.Process.Signal(syscall.SIGTERM)
	killer := time.AfterFunc(40*time.Second, func() { _ = p.command.Process.Kill() })
	defer killer.Stop()
	_ = p.command.Wait()
}

// scanning reports whether a scan runs in the process: whether marker is on one of its stacks.
func (p *serverProcess) scanning(marker string) (bool, error) {
	resp, err := http.Get("http://" + p.pprof + "/debug/pprof/goroutine?debug=1") //nolint:noctx // a probe of a local process
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return strings.Contains(string(body), marker), err
}

// memStats returns the bytes and objects the process has allocated since it started.
func (p *serverProcess) memStats() (allocBytes, mallocs uint64, err error) {
	resp, err := http.Get("http://" + p.pprof + "/debug/pprof/heap?debug=1") //nolint:noctx // a probe of a local process
	if err != nil {
		return 0, 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	for _, line := range strings.Split(string(body), "\n") {
		if value, ok := strings.CutPrefix(line, "# TotalAlloc = "); ok {
			allocBytes, _ = strconv.ParseUint(value, 10, 64)
		}
		if value, ok := strings.CutPrefix(line, "# Mallocs = "); ok {
			mallocs, _ = strconv.ParseUint(value, 10, 64)
		}
	}
	return allocBytes, mallocs, err
}

// compareModel is what the comparison cluster loads, and the function on the stack of a data node that scans it.
type compareModel struct {
	preload func(context.Context, schema.Registry) error
	scan    string
	kind    schema.Kind
}

func traceCompareModel(ttlDays uint32) compareModel {
	return compareModel{preload: preloadTraceBenchSchema(defaultShardNum, ttlDays), kind: schema.KindTrace, scan: "traceQueryProcessor).Rev"}
}

type streamCompareCluster struct {
	conn *grpc.ClientConn
	// seededRSS is the RSS of every process after the data was written and before the first query.
	seededRSS map[string]uint64
	root      string
	scan      string
	servers   []*serverProcess
}

func startStreamCompareCluster(t *testing.T, logDir string, model compareModel) *streamCompareCluster {
	t.Helper()
	root, err := os.MkdirTemp("", "stream-compare")
	if err != nil {
		t.Fatal(err)
	}
	cluster := &streamCompareCluster{root: root, scan: model.scan}
	writer := setup.NewDiscoveryFileWriter(root)
	config := setup.PropertyClusterConfig(writer)
	dialOptions := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	healthy := func(addr string) {
		gomega.Eventually(helpers.HealthCheck(addr, 10*time.Second, 10*time.Second, dialOptions...), time.Minute, 200*time.Millisecond).Should(gomega.Succeed())
	}
	for i := range streamCompareNodes {
		ports, portErr := test.AllocateFreePorts(4)
		if portErr != nil {
			t.Fatal(portErr)
		}
		data := filepath.Join(root, fmt.Sprintf("data-%d", i))
		role := fmt.Sprintf("data-%d", i)
		cluster.servers = append(cluster.servers, startServer(t, role, filepath.Join(logDir, role+".log"), 2, "data",
			"--grpc-host=localhost", fmt.Sprintf("--grpc-port=%d", ports[0]), fmt.Sprintf("--property-repair-gossip-grpc-port=%d", ports[1]),
			fmt.Sprintf("--http-port=%d", ports[2]), "--schema-server-grpc-host=127.0.0.1", fmt.Sprintf("--schema-server-grpc-port=%d", ports[3]),
			"--stream-root-path="+data, "--measure-root-path="+data, "--property-root-path="+data, "--trace-root-path="+data,
			"--schema-server-root-path="+data, "--node-discovery-file-path="+writer.Path()))
		healthy(fmt.Sprintf("localhost:%d", ports[0]))
		config.AddSchemaServerAddr(fmt.Sprintf("127.0.0.1:%d", ports[3]))
		writer.AddNode(fmt.Sprintf("127.0.0.1:%d", ports[0]), fmt.Sprintf("127.0.0.1:%d", ports[0]))
	}
	setup.PreloadSchemaViaProperty(config, model.preload)
	config.AddLoadedKinds(model.kind)
	ports, err := test.AllocateFreePorts(3)
	if err != nil {
		t.Fatal(err)
	}
	data := filepath.Join(root, "liaison")
	cluster.servers = append(cluster.servers, startServer(t, "liaison", filepath.Join(logDir, "liaison.log"), 2, "liaison",
		"--grpc-host=localhost", fmt.Sprintf("--grpc-port=%d", ports[0]), "--http-host=localhost", fmt.Sprintf("--http-port=%d", ports[1]),
		"--liaison-server-grpc-host=localhost", fmt.Sprintf("--liaison-server-grpc-port=%d", ports[2]),
		fmt.Sprintf("--http-grpc-addr=localhost:%d", ports[0]),
		"--stream-root-path="+data, "--measure-root-path="+data, "--trace-root-path="+data, "--node-discovery-file-path="+writer.Path()))
	address := fmt.Sprintf("localhost:%d", ports[0])
	healthy(address)
	writer.AddNode(fmt.Sprintf("127.0.0.1:%d", ports[2]), fmt.Sprintf("127.0.0.1:%d", ports[2]))
	cluster.conn, err = grpchelper.Conn(address, 10*time.Second, append(dialOptions, grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(streamCompareReceive)))...)
	if err != nil {
		t.Fatal(err)
	}
	return cluster
}

func (c *streamCompareCluster) stop() {
	_ = c.conn.Close()
	for i := len(c.servers) - 1; i >= 0; i-- {
		c.servers[i].stop()
	}
	_ = os.RemoveAll(c.root)
}

// idle waits until no process scans and returns how long that took.
func (c *streamCompareCluster) idle(limit time.Duration) (time.Duration, error) {
	start := time.Now()
	for time.Since(start) < limit {
		busy := false
		for _, server := range c.servers {
			scanning, err := server.scanning(c.scan)
			if err != nil {
				return 0, err
			}
			busy = busy || scanning
		}
		if !busy {
			return time.Since(start), nil
		}
		time.Sleep(5 * time.Millisecond)
	}
	return 0, fmt.Errorf("the servers still scan after %s", limit)
}

// roleUsage is what one process used while a case ran. The idle RSS is the one before the first query, so memory that an
// earlier query left behind counts as growth.
type roleUsage struct {
	CPUSeconds    float64 `json:"cpu_seconds"`
	IdleRSSBytes  uint64  `json:"idle_rss_bytes"`
	PeakRSSBytes  uint64  `json:"peak_rss_bytes"`
	AllocBytes    uint64  `json:"alloc_bytes"`
	Mallocs       uint64  `json:"mallocs"`
	startCPUTicks float64
	startAlloc    uint64
	startMallocs  uint64
}

// allocations returns the bytes and objects every process has allocated since it started.
func (c *streamCompareCluster) allocations() map[string][2]uint64 {
	var client runtime.MemStats
	runtime.ReadMemStats(&client)
	out := map[string][2]uint64{roleClient: {client.TotalAlloc, client.Mallocs}}
	for _, server := range c.servers {
		// A failed read leaves zeros, and the report shows no allocations for the role.
		allocBytes, mallocs, _ := server.memStats()
		out[server.role] = [2]uint64{allocBytes, mallocs}
	}
	return out
}

func (c *streamCompareCluster) pids() map[string]int {
	pids := map[string]int{roleClient: os.Getpid()}
	for _, server := range c.servers {
		pids[server.role] = server.command.Process.Pid
	}
	return pids
}

func processStatus(pid int, field string) uint64 {
	body, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(body), "\n") {
		if value, ok := strings.CutPrefix(line, field+":"); ok {
			kib, _ := strconv.ParseUint(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(value), "kB")), 10, 64)
			return kib << 10
		}
	}
	return 0
}

func processCPU(pid int) float64 {
	body, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0
	}
	fields := strings.Fields(string(body[strings.LastIndexByte(string(body), ')')+1:]))
	if len(fields) < 13 {
		return 0
	}
	user, _ := strconv.ParseFloat(fields[11], 64)
	system, _ := strconv.ParseFloat(fields[12], 64)
	const ticksPerSecond = 100
	return (user + system) / ticksPerSecond
}

// waitQuiet waits until the servers have done next to nothing for the given number of seconds.
func (c *streamCompareCluster) waitQuiet(quiet int) error {
	pids := c.pids()
	serverCPU := func() (total float64) {
		for role, pid := range pids {
			if role != roleClient {
				total += processCPU(pid)
			}
		}
		return total
	}
	deadline := time.Now().Add(5 * time.Minute)
	for calm, last := 0, serverCPU(); calm < quiet; {
		if time.Now().After(deadline) {
			return errors.New("the servers are still busy 5 minutes after the writes")
		}
		time.Sleep(time.Second)
		now := serverCPU()
		// The servers use a little CPU even without any work.
		if now-last < 0.1 {
			calm++
		} else {
			calm = 0
		}
		last = now
	}
	return nil
}

// recordSeededRSS waits until the servers finished the work that follows the writes, lets every process return its
// garbage to the system and records the RSS that is left. No query may run before it.
func (c *streamCompareCluster) recordSeededRSS() error {
	// Longer than the 5 seconds after which the servers flush what was written last.
	if err := c.waitQuiet(10); err != nil {
		return err
	}
	pids := c.pids()
	for _, server := range c.servers {
		if err := server.command.Process.Signal(syscall.SIGUSR1); err != nil {
			return fmt.Errorf("cannot free the memory of %s: %w", server.role, err)
		}
	}
	debug.FreeOSMemory()
	time.Sleep(2 * time.Second)
	c.seededRSS = make(map[string]uint64, len(pids))
	for role, pid := range pids {
		c.seededRSS[role] = processStatus(pid, "VmRSS")
	}
	return nil
}

func (c *streamCompareCluster) startUsage() map[string]*roleUsage {
	debug.FreeOSMemory()
	usage := make(map[string]*roleUsage)
	allocs := c.allocations()
	for role, pid := range c.pids() {
		// Writing 5 resets the peak, so it belongs to this case.
		_ = os.WriteFile(fmt.Sprintf("/proc/%d/clear_refs", pid), []byte("5"), 0o200)
		usage[role] = &roleUsage{
			IdleRSSBytes: c.seededRSS[role], startCPUTicks: processCPU(pid), startAlloc: allocs[role][0], startMallocs: allocs[role][1],
		}
	}
	return usage
}

func (c *streamCompareCluster) finishUsage(usage map[string]*roleUsage) {
	allocs := c.allocations()
	for role, pid := range c.pids() {
		usage[role].PeakRSSBytes = processStatus(pid, "VmHWM")
		usage[role].CPUSeconds = processCPU(pid) - usage[role].startCPUTicks
		if allocs[role][0] >= usage[role].startAlloc {
			usage[role].AllocBytes, usage[role].Mallocs = allocs[role][0]-usage[role].startAlloc, allocs[role][1]-usage[role].startMallocs
		}
	}
}

// traceChecksum is a checksum of ordered traces that needs no more than the current trace. The spans of a trace have no
// order, so their hashes are added up.
type traceChecksum struct {
	sum    uint64
	traces int
	spans  int
}

func (c *traceChecksum) add(trace *tracev1.Trace) {
	var spans uint64
	for _, span := range trace.GetSpans() {
		var tags uint64
		for _, tag := range span.GetTags() {
			tags += tagChecksum(tag.GetKey(), tag.GetValue())
		}
		spans += spanChecksum(span.GetSpanId(), span.GetSpan(), tags)
	}
	c.addTrace(trace.GetTraceId(), spans, len(trace.GetSpans()))
}

func (c *traceChecksum) addTrace(id string, spans uint64, count int) {
	h := fnv.New64a()
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[:8], c.sum)
	binary.LittleEndian.PutUint64(buf[8:], spans)
	_, _ = h.Write(buf[:])
	_, _ = h.Write([]byte(id))
	c.sum = h.Sum64()
	c.traces++
	c.spans += count
}

// spanChecksum takes the sum of the checksums of the projected tags, which have no order either.
func spanChecksum(id string, payload []byte, tags uint64) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(id))
	_, _ = h.Write(payload)
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], tags)
	_, _ = h.Write(buf[:])
	return h.Sum64()
}

func tagChecksum(name string, value *modelv1.TagValue) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(name))
	body, err := proto.MarshalOptions{Deterministic: true}.Marshal(value)
	if err != nil {
		panic(fmt.Sprintf("cannot encode the value of tag %s: %v", name, err))
	}
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(body)
	return h.Sum64()
}

// streamCompareCase is one query and its result as the data generator knows it.
type streamCompareCase struct {
	query   *tracev1.QueryRequest
	options *modelv1.StreamOptions
	name    string
	want    traceChecksum
	workers int
	calls   int
	delay   time.Duration
	// streamingOnly marks a case without a unary counterpart.
	streamingOnly bool
	// cold marks a case that runs without a warmup.
	cold bool
}

// expectedChecksum is the checksum of the traces as the generator wrote them, with the projected tags.
func expectedChecksum(cfg Config, shape traceShape, base time.Time, projection []string, traceIndexes []int) traceChecksum {
	// The order of the values that traceTags returns.
	written := []string{
		traceTagTraceID, traceTagState, traceTagServiceID, traceTagServiceInstanceID, traceTagEndpointID, traceTagDuration, traceTagSpanID, traceTagTimestamp,
	}
	targetMatches := max(1, int(math.Round(float64(shape.TraceCount)*cfg.FilterSelectivity)))
	var out traceChecksum
	for _, traceIdx := range traceIndexes {
		id := traceIDForIndex(traceIdx)
		serviceID := traceServiceID(traceIdx, targetMatches, traceServiceCardinality(cfg.Cardinality))
		var spans uint64
		for spanIdx := range shape.SpansByTrace[traceIdx] {
			values := traceTags(base, uint64(shape.Offsets[traceIdx]+spanIdx+1), traceIdx, spanIdx, id, serviceID, cfg.Cardinality)
			var tags uint64
			for _, name := range projection {
				tags += tagChecksum(name, values[slices.Index(written, name)])
			}
			spans += spanChecksum(fmt.Sprintf("%s-span-%04d", id, spanIdx), traceSpanPayload(cfg.SpanBytes, id, spanIdx), tags)
		}
		out.addTrace(id, spans, shape.SpansByTrace[traceIdx])
	}
	return out
}

// fullScanCase returns every trace in timestamp order.
func fullScanCase(cfg Config, shape traceShape, base time.Time) streamCompareCase {
	return streamCompareCases(cfg, shape, base)[2]
}

func streamCompareCases(cfg Config, shape traceShape, base time.Time) []streamCompareCase {
	newQuery := func(limit int) *tracev1.QueryRequest {
		return &tracev1.QueryRequest{
			Groups: []string{benchTraceGroupName}, Name: benchTraceName, Limit: uint32(limit),
			TimeRange:     &modelv1.TimeRange{Begin: timestamppb.New(time.Unix(0, 0)), End: timestamppb.New(base.Add(365 * 24 * time.Hour))},
			TagProjection: []string{traceTagServiceID},
		}
	}
	all := make([]int, shape.TraceCount)
	for i := range all {
		all[i] = i
	}
	byID := newQuery(1)
	point := shape.TraceCount / 2
	byID.Criteria = traceCondition(traceTagTraceID, modelv1.Condition_BINARY_OP_IN, strArrayTagValue([]string{traceIDForIndex(point)}))
	window := newQuery(100)
	window.TagProjection = []string{
		traceTagTraceID, traceTagServiceID, traceTagServiceInstanceID, traceTagEndpointID, traceTagDuration, traceTagState, traceTagSpanID, traceTagTimestamp,
	}
	window.OrderBy = &modelv1.QueryOrder{IndexRuleName: traceIndexTimestamp, Sort: modelv1.Sort_SORT_ASC}
	full := newQuery(shape.TraceCount)
	full.OrderBy = window.OrderBy
	want := func(query *tracev1.QueryRequest, traceIndexes []int) traceChecksum {
		return expectedChecksum(cfg, shape, base, query.GetTagProjection(), traceIndexes)
	}
	fullWant := want(full, all)
	cases := []streamCompareCase{
		{name: "by_id", query: byID, want: want(byID, all[point:point+1]), workers: 1, calls: streamComparePointCalls},
		{name: "window_100", query: window, want: want(window, all[:min(100, len(all))]), workers: 1, calls: streamComparePointCalls},
		{name: "full", query: full, want: fullWant, workers: 1},
	}
	if cfg.Cardinality == 100000 {
		cases = append(cases,
			streamCompareCase{name: "window_100_c4", query: window, want: cases[1].want, workers: 4, calls: streamComparePointCalls},
			streamCompareCase{name: "window_100_c16", query: window, want: cases[1].want, workers: 16, calls: streamComparePointCalls},
			streamCompareCase{name: "full_c4", query: full, want: fullWant, workers: 4},
			streamCompareCase{name: "full_rows_16", query: full, want: fullWant, workers: 1, streamingOnly: true, options: &modelv1.StreamOptions{MaxChunkRows: 16}},
			streamCompareCase{
				name: "full_bytes_8m", query: full, want: fullWant, workers: 1, streamingOnly: true,
				options: &modelv1.StreamOptions{MaxChunkRows: 4096, MaxChunkBytes: 8 << 20},
			},
			streamCompareCase{name: "full_slow_reader", query: full, want: fullWant, workers: 1, calls: 1, delay: 100 * time.Millisecond, streamingOnly: true},
		)
	}
	return cases
}

// compareRun is one case of any model in one mode, as runStreamCompareCase runs it.
type compareRun struct {
	call    func(context.Context) (streamCompareCall, error)
	name    string
	workers int
	calls   int
	rows    int
	spans   int
	cold    bool
}

// run is the case in the given mode.
func (tc *streamCompareCase) run(client tracev1.TraceServiceClient, mode string) compareRun {
	call := callUnary
	if mode == modeStreaming {
		call = callStreaming
	}
	return compareRun{
		call: func(ctx context.Context) (streamCompareCall, error) { return call(ctx, client, tc) },
		name: tc.name, workers: tc.workers, calls: tc.calls, rows: tc.want.traces, spans: tc.want.spans, cold: tc.cold,
	}
}

type streamCompareCall struct {
	first      time.Duration
	completion time.Duration
	chunks     uint64
	bytes      uint64
	got        traceChecksum
	match      bool
}

func callUnary(ctx context.Context, client tracev1.TraceServiceClient, tc *streamCompareCase) (streamCompareCall, error) {
	start := time.Now()
	resp, err := client.Query(ctx, tc.query)
	if err != nil {
		return streamCompareCall{}, err
	}
	call := streamCompareCall{first: time.Since(start), chunks: 1, bytes: uint64(proto.Size(resp))}
	var got traceChecksum
	for _, trace := range resp.GetTraces() {
		got.add(trace)
	}
	call.completion = time.Since(start)
	call.got, call.match = got, got == tc.want
	return call, nil
}

func callStreaming(ctx context.Context, client tracev1.TraceServiceClient, tc *streamCompareCase) (streamCompareCall, error) {
	start := time.Now()
	stream, err := client.StreamQuery(ctx, &tracev1.StreamQueryRequest{Query: tc.query, Options: tc.options})
	if err != nil {
		return streamCompareCall{}, err
	}
	var call streamCompareCall
	var got traceChecksum
	var stats *modelv1.StreamStats
	for {
		event, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			// What had arrived until then tells how far the scan was.
			call.got = got
			return call, recvErr
		}
		if trailer := event.GetTrailer(); trailer != nil {
			stats = trailer.GetStats()
		}
		traces := event.GetChunk().GetTraces()
		if len(traces) == 0 {
			continue
		}
		if call.first == 0 {
			call.first = time.Since(start)
		}
		for _, trace := range traces {
			got.add(trace)
		}
		time.Sleep(tc.delay)
	}
	call.completion = time.Since(start)
	call.chunks, call.bytes = stats.GetChunks(), stats.GetBytes()
	call.got, call.match = got, got == tc.want && stats.GetRows() == uint64(got.traces)
	return call, nil
}

// streamCompareSample is one case in one mode of one repetition. The raw latencies are kept.
type streamCompareSample struct {
	Usage           map[string]*roleUsage `json:"usage"`
	Case            string                `json:"case"`
	Mode            string                `json:"mode"`
	Failure         string                `json:"failure,omitempty"`
	FirstMs         []float64             `json:"first_ms"`
	CompletionMs    []float64             `json:"completion_ms"`
	CleanupMs       []float64             `json:"cleanup_ms,omitempty"`
	Spans           int                   `json:"spans"`
	Repeat          int                   `json:"repeat"`
	Workers         int                   `json:"workers"`
	Successes       int                   `json:"successes"`
	Failures        int                   `json:"failures"`
	Mismatches      int                   `json:"mismatches"`
	ResultTraces    int                   `json:"result_traces"`
	ResultSpans     int                   `json:"result_spans"`
	Chunks          uint64                `json:"chunks"`
	PayloadBytes    uint64                `json:"payload_bytes"`
	ElapsedSeconds  float64               `json:"elapsed_seconds"`
	QueriesPerSec   float64               `json:"queries_per_second"`
	CPUPerQueryData float64               `json:"cpu_seconds_per_query_data"`
}

func runStreamCompare(t *testing.T, dir string, spans, repeat int, report *streamCompareReport) []streamCompareSample {
	logDir := filepath.Join(dir, "logs", fmt.Sprintf("%d-%d", spans, repeat))
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cluster := startStreamCompareCluster(t, logDir, traceCompareModel(traceBenchTTLDays))
	defer cluster.stop()
	cfg := Config{
		Engine: engineTrace, Cardinality: spans, SpansPerTrace: defaultSpansPerTrace, SpanDist: spanDistUniform, FilterSelectivity: defaultSelectivity,
		SpanBytes: getInt(envSpanBytes, 128), Writers: defaultWriters,
	}
	base := time.Unix(0, report.BaseNanos)
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	// The schema reaches the liaison a moment after it is healthy.
	gomega.Eventually(func() error {
		_, err := writeTraceData(ctx, cluster.conn, cfg, spans, base)
		return err
	}, 10*time.Minute, time.Second).Should(gomega.Succeed())
	shape := deriveTraceShape(spans, cfg.SpansPerTrace, cfg.SpanDist)
	cases := streamCompareCases(cfg, shape, base)
	client := tracev1.NewTraceServiceClient(cluster.conn)
	full := cases[2]
	if err := cluster.recordSeededRSS(); err != nil {
		t.Fatal(err)
	}
	// The first query of the servers is a full streamed scan, whose memory nothing else can have left behind.
	memory := full
	memory.name, memory.cold = caseFullMemory, true
	samples := []streamCompareSample{runStreamCompareCase(ctx, t, cluster, memory.run(client, modeStreaming), modeStreaming, spans, repeat, report.CaseSeconds)}
	gomega.Eventually(func() error {
		// The streamed query works at every size, and the result is checked against the written data.
		call, err := callStreaming(ctx, client, &full)
		if err == nil && !call.match {
			err = fmt.Errorf("the data is not complete yet: got %+v, want %+v", call.got, full.want)
		}
		return err
	}, 2*time.Minute, time.Second).Should(gomega.Succeed())

	modes := compareModes(repeat)
	for i := range cases {
		for _, mode := range modes {
			if cases[i].streamingOnly && mode == modeUnary {
				continue
			}
			samples = append(samples, runStreamCompareCase(ctx, t, cluster, cases[i].run(client, mode), mode, spans, repeat, report.CaseSeconds))
		}
	}
	samples = append(samples, runStreamCompareCancel(ctx, t, cluster, client, &full, spans, repeat))
	// The BydbQL cases come last, so the native ones run as they do without them.
	qlClient := bydbqlTraceClient{client: bydbqlv1.NewBydbQLServiceClient(cluster.conn)}
	qlCases := bydbqlCases(cases)
	for i := range qlCases {
		for _, mode := range modes {
			samples = append(samples, runStreamCompareCase(ctx, t, cluster, qlCases[i].run(qlClient, mode), mode, spans, repeat, report.CaseSeconds))
		}
	}
	return samples
}

// compareModes returns the modes to measure, in turns with another one first. A unary query over its limit can leave the
// liaison above its memory limit, where it rejects every query. One mode alone measures a size that only that mode can answer.
func compareModes(repeat int) []string {
	modes := strings.Split(getString(envStreamModes, modeUnary+","+modeStreaming), ",")
	if repeat%2 == 1 {
		slices.Reverse(modes)
	}
	return modes
}

func runStreamCompareCase(ctx context.Context, t *testing.T, cluster *streamCompareCluster, tc compareRun, mode string,
	spans, repeat, seconds int,
) streamCompareSample {
	warmups := 3
	if tc.cold {
		warmups = 0
	}
	for range warmups {
		if _, err := tc.call(ctx); err != nil {
			break
		}
	}
	if _, err := cluster.idle(time.Minute); err != nil {
		t.Fatal(err)
	}
	sample := streamCompareSample{Case: tc.name, Mode: mode, Spans: spans, Repeat: repeat, Workers: tc.workers, ResultTraces: tc.rows, ResultSpans: tc.spans}
	usage := cluster.startUsage()
	calls := tc.calls
	deadline := time.Now().Add(time.Hour)
	if calls == 0 {
		calls = streamCompareMaxSamples
		deadline = time.Now().Add(time.Duration(seconds) * time.Second)
	}
	// Without a deadline that matters this is a fixed number of calls. With one, every worker makes at least three.
	results := make([][]streamCompareCall, tc.workers)
	failures := make([][]error, tc.workers)
	var group errgroup.Group
	start := time.Now()
	for worker := range tc.workers {
		group.Go(func() error {
			for n := 0; n < max(1, calls/tc.workers) && (n < 3 || time.Now().Before(deadline)); n++ {
				result, err := tc.call(ctx)
				if err != nil {
					failures[worker] = append(failures[worker], err)
					continue
				}
				results[worker] = append(results[worker], result)
			}
			return nil
		})
	}
	_ = group.Wait()
	sample.ElapsedSeconds = time.Since(start).Seconds()
	cluster.finishUsage(usage)
	sample.Usage = usage
	for _, result := range slices.Concat(results...) {
		sample.Successes++
		if !result.match {
			sample.Mismatches++
		}
		sample.FirstMs = append(sample.FirstMs, milliseconds(result.first))
		sample.CompletionMs = append(sample.CompletionMs, milliseconds(result.completion))
		sample.Chunks, sample.PayloadBytes = result.chunks, result.bytes
	}
	for _, err := range slices.Concat(failures...) {
		sample.Failures++
		sample.Failure = fmt.Sprintf("%s: %.160s", status.Code(err), err)
	}
	sample.finish()
	t.Logf("size=%d repeat=%d %s/%s: ok=%d failed=%d first=%.2fms completion=%.2fms %s", spans, repeat, tc.name, mode,
		sample.Successes, sample.Failures, median(sample.FirstMs), median(sample.CompletionMs), sample.Failure)
	return sample
}

// runStreamCompareCancel cancels the full scan after its first chunk and waits until every server is idle.
func runStreamCompareCancel(ctx context.Context, t *testing.T, cluster *streamCompareCluster, client tracev1.TraceServiceClient,
	tc *streamCompareCase, spans, repeat int,
) streamCompareSample {
	sample := streamCompareSample{Case: "full_cancel", Mode: modeStreaming, Spans: spans, Repeat: repeat, Workers: 1}
	usage := cluster.startUsage()
	start := time.Now()
	for range streamCompareCancels {
		cancelCtx, cancel := context.WithCancel(ctx)
		callStart := time.Now()
		stream, err := client.StreamQuery(cancelCtx, &tracev1.StreamQueryRequest{Query: tc.query})
		for err == nil {
			var event *tracev1.StreamQueryResponse
			if event, err = stream.Recv(); err == nil && event.GetChunk() != nil {
				break
			}
		}
		if err != nil {
			cancel()
			sample.Failures++
			sample.Failure = err.Error()
			continue
		}
		sample.FirstMs = append(sample.FirstMs, milliseconds(time.Since(callStart)))
		cancel()
		cleanup, idleErr := cluster.idle(time.Minute)
		if idleErr != nil {
			t.Fatal(idleErr)
		}
		sample.CleanupMs = append(sample.CleanupMs, milliseconds(cleanup))
		sample.Successes++
	}
	sample.ElapsedSeconds = time.Since(start).Seconds()
	cluster.finishUsage(usage)
	sample.Usage = usage
	sample.finish()
	return sample
}

func (s *streamCompareSample) finish() {
	if s.Successes == 0 {
		return
	}
	s.QueriesPerSec = float64(s.Successes) / s.ElapsedSeconds
	for role, usage := range s.Usage {
		if strings.HasPrefix(role, "data-") {
			s.CPUPerQueryData += usage.CPUSeconds / float64(s.Successes)
		}
	}
}

func milliseconds(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func quantile(values []float64, q float64) float64 {
	if len(values) == 0 {
		return math.NaN()
	}
	sorted := slices.Sorted(slices.Values(values))
	return sorted[min(len(sorted)-1, max(0, int(math.Ceil(q*float64(len(sorted))))-1))]
}

func median(values []float64) float64 { return quantile(values, 0.5) }

// pairedRatio is the geometric mean of the ratios of the repetitions with the bounds of its 95% confidence interval.
// Fewer than three ratios have no useful interval, so the bounds are then NaN.
func pairedRatio(ratios []float64) (mean, low, high float64) {
	// Two-sided 95% quantiles of Student's t by degrees of freedom, from 2 on.
	t95 := []float64{4.303, 3.182, 2.776, 2.571, 2.447, 2.365, 2.306, 2.262}
	if len(ratios) == 0 {
		return math.NaN(), math.NaN(), math.NaN()
	}
	n := float64(len(ratios))
	var sum, squares float64
	for _, ratio := range ratios {
		sum += math.Log(ratio)
	}
	center := sum / n
	mean = math.Exp(center)
	if len(ratios) < 3 {
		return mean, math.NaN(), math.NaN()
	}
	for _, ratio := range ratios {
		squares += (math.Log(ratio) - center) * (math.Log(ratio) - center)
	}
	margin := t95[min(len(ratios)-3, len(t95)-1)] * math.Sqrt(squares/(n-1)/n)
	return mean, math.Exp(center - margin), math.Exp(center + margin)
}

// atMost judges an upper bound on a ratio: the whole interval must be on one side of it.
func atMost(limit, low, high float64) string {
	switch {
	case high <= limit:
		return "pass"
	case low > limit:
		return "FAIL"
	default:
		return "inconclusive"
	}
}

// streamCompareReport is the machine-readable result.
type streamCompareReport struct {
	// Model is trace when it is empty.
	Model       string                `json:"model,omitempty"`
	GoVersion   string                `json:"go_version"`
	CPULimit    string                `json:"cpu_limit"`
	MemoryLimit string                `json:"memory_limit"`
	Revision    string                `json:"revision"`
	Samples     []streamCompareSample `json:"samples"`
	BaseNanos   int64                 `json:"base_nanos"`
	Repeats     int                   `json:"repeats"`
	CaseSeconds int                   `json:"case_seconds"`
	NodeBytes   int                   `json:"node_allowed_bytes"`
}

func (r *streamCompareReport) write(dir string) error {
	body, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	name := r.labels().model + "-stream-compare"
	if err = os.WriteFile(filepath.Join(dir, name+".json"), append(body, '\n'), 0o600); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, name+".md"), []byte(r.markdown()), 0o600)
}

// reportLabels name the model, the size of its data and the rows of its results. The JSON keeps the names of the trace
// report: spans is the size and result_traces the rows.
type reportLabels struct {
	model string
	size  string
	rows  string
}

func (r *streamCompareReport) labels() reportLabels {
	if r.Model == engineStream {
		return reportLabels{model: engineStream, size: "Elements", rows: "Rows"}
	}
	if r.Model == engineMeasure {
		return reportLabels{model: engineMeasure, size: "Data points", rows: "Rows"}
	}
	return reportLabels{model: engineTrace, size: "Spans", rows: "Traces"}
}

type streamCompareKey struct {
	name  string
	spans int
}

func (r *streamCompareReport) markdown() string {
	byKey := make(map[streamCompareKey]map[string][]streamCompareSample)
	var keys []streamCompareKey
	for _, sample := range r.Samples {
		key := streamCompareKey{name: sample.Case, spans: sample.Spans}
		if byKey[key] == nil {
			byKey[key] = make(map[string][]streamCompareSample)
			keys = append(keys, key)
		}
		byKey[key][sample.Mode] = append(byKey[key][sample.Mode], sample)
	}
	slices.SortStableFunc(keys, func(a, b streamCompareKey) int { return cmp.Compare(a.spans, b.spans) })
	var b strings.Builder
	labels := r.labels()
	r.writeLatencies(&b, byKey, keys)
	writeRatios(&b, byKey, keys, labels)
	writeResources(&b, byKey, keys, labels)
	writeMemoryGrowth(&b, byKey, keys, labels)
	writeCancellations(&b, byKey, keys, labels)
	return b.String()
}

type streamCompareSamples = map[streamCompareKey]map[string][]streamCompareSample

func (r *streamCompareReport) writeLatencies(b *strings.Builder, byKey streamCompareSamples, keys []streamCompareKey) {
	labels := r.labels()
	fmt.Fprintf(b, "# Unary and streamed %s queries\n\n%s, revision %s, %s CPUs and %s memory for all processes, %d repetitions.\n\n",
		labels.model, r.GoVersion, r.Revision, r.CPULimit, r.MemoryLimit, r.Repeats)
	fmt.Fprintf(b, "| %s | Case | Mode | OK/failed/wrong | %s | First p50/p95 ms | Completion p50/p95/p99 ms | Queries/s | %s/s | Chunks | Payload MiB |\n",
		labels.size, labels.rows, labels.rows)
	b.WriteString("| ---: | --- | --- | --- | ---: | --- | --- | ---: | ---: | ---: | ---: |\n")
	for _, key := range keys {
		for _, mode := range []string{modeUnary, modeStreaming} {
			samples := byKey[key][mode]
			if len(samples) == 0 {
				continue
			}
			var first, completion, rate []float64
			var ok, failed, wrong int
			for i := range samples {
				first = append(first, samples[i].FirstMs...)
				completion = append(completion, samples[i].CompletionMs...)
				rate = append(rate, samples[i].QueriesPerSec)
				ok, failed, wrong = ok+samples[i].Successes, failed+samples[i].Failures, wrong+samples[i].Mismatches
			}
			p99 := "n/a"
			if len(completion) >= 1000 {
				p99 = fmt.Sprintf("%.2f", quantile(completion, 0.99))
			}
			last := samples[len(samples)-1]
			fmt.Fprintf(b, "| %d | %s | %s | %d/%d/%d | %d | %.2f/%.2f | %.2f/%.2f/%s | %.1f | %.0f | %d | %.1f |\n", key.spans, key.name, mode, ok, failed, wrong,
				last.ResultTraces, median(first), quantile(first, 0.95), median(completion), quantile(completion, 0.95), p99, median(rate),
				median(rate)*float64(last.ResultTraces), last.Chunks, float64(last.PayloadBytes)/(1<<20))
		}
	}
}

func writeRatios(b *strings.Builder, byKey streamCompareSamples, keys []streamCompareKey, labels reportLabels) {
	b.WriteString("\n## Paired ratios, streamed over unary\n\nGeometric mean of the repetitions [95% confidence interval]. " +
		"The completion gate is at most 1.10 and the throughput gate at least 0.90, both for the whole interval.\n\n" +
		"| " + labels.size + " | Case | First result | Completion | Gate | Throughput | Gate |\n| ---: | --- | --- | --- | --- | --- | --- |\n")
	for _, key := range keys {
		var first, completion, rate []float64
		for _, unary := range byKey[key][modeUnary] {
			for _, streaming := range byKey[key][modeStreaming] {
				if unary.Repeat == streaming.Repeat && unary.Successes > 0 && streaming.Successes > 0 && unary.Failures+streaming.Failures == 0 {
					first = append(first, median(streaming.FirstMs)/median(unary.FirstMs))
					completion = append(completion, median(streaming.CompletionMs)/median(unary.CompletionMs))
					rate = append(rate, unary.QueriesPerSec/streaming.QueriesPerSec)
				}
			}
		}
		if len(byKey[key][modeUnary]) == 0 {
			continue
		}
		if len(first) == 0 {
			fmt.Fprintf(b, "| %d | %s | no pair: unary failed with `%s` | | | | |\n", key.spans, key.name, byKey[key][modeUnary][0].Failure)
			continue
		}
		fm, fl, fh := pairedRatio(first)
		cm, cl, ch := pairedRatio(completion)
		rm, rl, rh := pairedRatio(rate)
		fmt.Fprintf(b, "| %d | %s | %.2f [%.2f, %.2f] | %.2f [%.2f, %.2f] | %s | %.2f [%.2f, %.2f] | %s |\n", key.spans, key.name, fm, fl, fh,
			cm, cl, ch, atMost(1.10, cl, ch), 1/rm, 1/rh, 1/rl, atMost(1/0.9, rl, rh))
	}
}

func writeResources(b *strings.Builder, byKey streamCompareSamples, keys []streamCompareKey, labels reportLabels) {
	b.WriteString("\n## Resources by role\n\nMedian of the repetitions. Memory is the peak RSS, with its growth over the RSS before the first query in brackets. " +
		"Allocated is what the Go heap of the role allocated per query: both data nodes together, the liaison and the client.\n\n" +
		"| " + labels.size + " | Case | Mode | Data node CPU ms/query | Liaison CPU ms/query | Client CPU ms/query | Largest data node MiB | Liaison MiB | Client MiB " +
		"| Allocated MiB/query data/liaison/client |\n" +
		"| ---: | --- | --- | ---: | ---: | ---: | --- | --- | --- | --- |\n")
	for _, key := range keys {
		for _, mode := range []string{modeUnary, modeStreaming} {
			samples := byKey[key][mode]
			if len(samples) == 0 || samples[0].Successes == 0 {
				continue
			}
			cpu := func(role string) float64 {
				var values []float64
				for _, sample := range samples {
					if role == "data" {
						values = append(values, sample.CPUPerQueryData*1000)
					} else {
						values = append(values, sample.Usage[role].CPUSeconds*1000/float64(max(1, sample.Successes)))
					}
				}
				return median(values)
			}
			memory := func(roles ...string) string {
				var peaks, growth []float64
				for _, sample := range samples {
					var peak, grown float64
					for _, role := range roles {
						usage := sample.Usage[role]
						peak = max(peak, float64(usage.PeakRSSBytes)/(1<<20))
						grown = max(grown, (float64(usage.PeakRSSBytes)-float64(usage.IdleRSSBytes))/(1<<20))
					}
					peaks, growth = append(peaks, peak), append(growth, grown)
				}
				return fmt.Sprintf("%.0f (+%.0f)", median(peaks), median(growth))
			}
			allocated := func(roles ...string) float64 {
				var values []float64
				for _, sample := range samples {
					var bytes float64
					for _, role := range roles {
						bytes += float64(sample.Usage[role].AllocBytes)
					}
					values = append(values, bytes/(1<<20)/float64(max(1, sample.Successes)))
				}
				return median(values)
			}
			fmt.Fprintf(b, "| %d | %s | %s | %.1f | %.1f | %.1f | %s | %s | %s | %.1f/%.1f/%.1f |\n", key.spans, key.name, mode, cpu("data"), cpu("liaison"),
				cpu(roleClient), memory("data-0", "data-1"), memory("liaison"), memory(roleClient),
				allocated("data-0", "data-1"), allocated("liaison"), allocated(roleClient))
		}
	}
}

// memoryGrowthBase is the size the memory of the larger full scans is compared with.
const memoryGrowthBase = 100000

// caseFullMemory is the full streamed scan that runs before every other query.
const caseFullMemory = "full_memory"

func writeMemoryGrowth(b *strings.Builder, byKey streamCompareSamples, keys []streamCompareKey, labels reportLabels) {
	b.WriteString("\n## Memory growth of a full streamed scan\n\nPeak RSS of the first query of the servers over their RSS before it, " +
		"as a ratio to the same at 100000 " + strings.ToLower(labels.size) + " [95% confidence interval]. It is not a gate; the large scan is. The last column compares " +
		"the whole interval with 1.20, its earlier limit.\n\n" +
		"| " + labels.size + " | Role | Growth MiB at 100000 | Growth MiB | Ratio | At most 1.20 |\n| ---: | --- | ---: | ---: | --- | --- |\n")
	growth := func(sample *streamCompareSample, role string) float64 {
		usage := sample.Usage[role]
		// A case that stays below its idle RSS counts as 1 MiB, so the ratio exists.
		return max(1, (float64(usage.PeakRSSBytes)-float64(usage.IdleRSSBytes))/(1<<20))
	}
	bases := byKey[streamCompareKey{name: caseFullMemory, spans: memoryGrowthBase}][modeStreaming]
	for _, key := range keys {
		if key.name != caseFullMemory || key.spans <= memoryGrowthBase {
			continue
		}
		for _, role := range []string{"data-0", "data-1", "liaison", roleClient} {
			var before, after, ratios []float64
			for i := range byKey[key][modeStreaming] {
				sample := &byKey[key][modeStreaming][i]
				for j := range bases {
					if bases[j].Repeat == sample.Repeat && bases[j].Successes > 0 && sample.Successes > 0 {
						before, after = append(before, growth(&bases[j], role)), append(after, growth(sample, role))
						ratios = append(ratios, after[len(after)-1]/before[len(before)-1])
					}
				}
			}
			mean, low, high := pairedRatio(ratios)
			fmt.Fprintf(b, "| %d | %s | %.0f | %.0f | %.2f [%.2f, %.2f] | %s |\n", key.spans, role, median(before), median(after), mean, low, high, atMost(1.20, low, high))
		}
	}
}

func writeCancellations(b *strings.Builder, byKey streamCompareSamples, keys []streamCompareKey, labels reportLabels) {
	if !slices.ContainsFunc(keys, func(key streamCompareKey) bool { return key.name == "full_cancel" }) {
		return
	}
	b.WriteString("\n## Cancellation after the first chunk\n\nCleanup is the time from the cancellation until no server process scans. " +
		"The gates are one second and 10% of the data node CPU of a full streamed scan. The share is the geometric mean of the " +
		"repetitions [95% confidence interval], and the gate needs the whole interval.\n\n" +
		"| " + labels.size + " | Cancellations | Cleanup p50/max ms | Data node CPU of a full scan | Gate |\n| ---: | ---: | --- | --- | --- |\n")
	for _, key := range keys {
		if key.name != "full_cancel" {
			continue
		}
		var cleanup, share []float64
		for _, sample := range byKey[key][modeStreaming] {
			cleanup = append(cleanup, sample.CleanupMs...)
			for _, full := range byKey[streamCompareKey{name: "full", spans: key.spans}][modeStreaming] {
				if full.Repeat == sample.Repeat && full.CPUPerQueryData > 0 {
					share = append(share, sample.CPUPerQueryData/full.CPUPerQueryData)
				}
			}
		}
		mean, low, high := pairedRatio(share)
		fmt.Fprintf(b, "| %d | %d | %.1f/%.1f | %.1f%% [%.1f, %.1f] | %s |\n", key.spans, len(cleanup), median(cleanup), quantile(cleanup, 1),
			100*mean, 100*low, 100*high, atMost(0.1, low, high))
	}
}

func TestStreamCompareStatistics(t *testing.T) {
	mean, low, high := pairedRatio([]float64{0.5, 0.5, 0.5})
	if math.Abs(mean-0.5) > 1e-9 || math.Abs(low-0.5) > 1e-9 || math.Abs(high-0.5) > 1e-9 {
		t.Fatalf("equal ratios: %v [%v, %v]", mean, low, high)
	}
	// The logarithms of 1, 2 and 4 are equidistant: the mean is 2 and the margin 4.303*ln(2)/sqrt(3).
	mean, low, high = pairedRatio([]float64{1, 2, 4})
	if math.Abs(mean-2) > 1e-9 || math.Abs(high/mean-math.Exp(4.303*math.Ln2/math.Sqrt(3))) > 1e-9 || math.Abs(mean/low-high/mean) > 1e-9 {
		t.Fatalf("spread ratios: %v [%v, %v]", mean, low, high)
	}
	if _, low, _ = pairedRatio([]float64{1, 1}); !math.IsNaN(low) || atMost(1.1, low, low) != "inconclusive" {
		t.Fatal("two repetitions cannot pass a gate")
	}
	for want, bounds := range map[string][2]float64{"pass": {0.9, 1.1}, "inconclusive": {1.0, 1.2}, "FAIL": {1.2, 1.3}} {
		if got := atMost(1.1, bounds[0], bounds[1]); got != want {
			t.Fatalf("interval %v: got %s, want %s", bounds, got, want)
		}
	}
}

func TestStreamCompareMemoryGrowth(t *testing.T) {
	cluster := &streamCompareCluster{seededRSS: map[string]uint64{roleClient: 7}}
	if got := cluster.startUsage()[roleClient].IdleRSSBytes; got != 7 {
		t.Fatalf("a case starts from %d bytes, want the 7 bytes before the first query", got)
	}
	report := &streamCompareReport{}
	add := func(name string, spans, idleMiB, peakMiB int) {
		for repeat := range 3 {
			usage := make(map[string]*roleUsage)
			for _, role := range []string{"data-0", "data-1", "liaison", roleClient} {
				usage[role] = &roleUsage{IdleRSSBytes: uint64(idleMiB) << 20, PeakRSSBytes: uint64(peakMiB) << 20}
			}
			report.Samples = append(report.Samples, streamCompareSample{
				Case: name, Mode: modeStreaming, Spans: spans, Repeat: repeat, Successes: 1, FirstMs: []float64{1}, CompletionMs: []float64{1}, Usage: usage,
			})
		}
	}
	// The first scan grows by 10 MiB and by 30 MiB. Later scans find the memory already there.
	add(caseFullMemory, memoryGrowthBase, 50, 60)
	add("full", memoryGrowthBase, 60, 61)
	add(caseFullMemory, 10*memoryGrowthBase, 50, 80)
	add("full", 10*memoryGrowthBase, 80, 81)
	if want := "| 1000000 | liaison | 10 | 30 | 3.00 [3.00, 3.00] | FAIL |"; !strings.Contains(report.markdown(), want) {
		t.Fatalf("the report has no row %q:\n%s", want, report.markdown())
	}
}

func TestTraceChecksum(t *testing.T) {
	newTrace := func(id string, spans ...string) *tracev1.Trace {
		out := &tracev1.Trace{TraceId: id}
		for _, span := range spans {
			out.Spans = append(out.Spans, &tracev1.Span{SpanId: span, Span: []byte(span)})
		}
		return out
	}
	checksum := func(traces ...*tracev1.Trace) traceChecksum {
		var c traceChecksum
		for _, trace := range traces {
			c.add(trace)
		}
		return c
	}
	want := checksum(newTrace("a", "1", "2"), newTrace("b", "3"))
	if got := checksum(newTrace("a", "2", "1"), newTrace("b", "3")); got != want {
		t.Fatal("the order of the spans must not matter")
	}
	for name, got := range map[string]traceChecksum{
		"trace order": checksum(newTrace("b", "3"), newTrace("a", "1", "2")),
		"lost span":   checksum(newTrace("a", "1"), newTrace("b", "3")),
		"split trace": checksum(newTrace("a", "1"), newTrace("a", "2"), newTrace("b", "3")),
		"repeated":    checksum(newTrace("a", "1", "2"), newTrace("b", "3"), newTrace("b", "3")),
	} {
		if got == want {
			t.Fatalf("the checksum missed: %s", name)
		}
	}
}
