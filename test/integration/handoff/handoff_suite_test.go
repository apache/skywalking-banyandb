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

package handoff_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/partition"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/helpers"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
	testtrace "github.com/apache/skywalking-banyandb/pkg/test/trace"
)

const (
	nodeHost        = "127.0.0.1"
	grpcHost        = "127.0.0.1"
	traceGroup      = "test-trace-group"
	traceShardCount = 2
	// recoveryTimeout covers the health checks with their backoff and the status poll of the handoff
	// controller, which together take longer than flags.EventuallyTimeout.
	recoveryTimeout = 30 * time.Second
)

type dataNodeHandle struct {
	closeFn    func()
	dataDir    string
	addr       string
	schemaAddr string
	grpcPort   int
	gossipPort int
	schemaPort int
}

func newDataNodeHandle(dataDir string, grpcPort, gossipPort, schemaPort int) *dataNodeHandle {
	return &dataNodeHandle{
		dataDir:    dataDir,
		grpcPort:   grpcPort,
		gossipPort: gossipPort,
		schemaPort: schemaPort,
		addr:       fmt.Sprintf("%s:%d", nodeHost, grpcPort),
		schemaAddr: fmt.Sprintf("%s:%d", nodeHost, schemaPort),
	}
}

func (h *dataNodeHandle) start(discoveryFilePath string) {
	Expect(h.closeFn).To(BeNil())
	args := []string{
		"data",
		"--grpc-host=" + grpcHost,
		fmt.Sprintf("--grpc-port=%d", h.grpcPort),
		fmt.Sprintf("--property-repair-gossip-grpc-port=%d", h.gossipPort),
		"--stream-root-path=" + h.dataDir,
		"--measure-root-path=" + h.dataDir,
		"--property-root-path=" + h.dataDir,
		"--trace-root-path=" + h.dataDir,
		"--schema-server-root-path=" + h.dataDir,
		"--schema-server-grpc-host=" + nodeHost,
		fmt.Sprintf("--schema-server-grpc-port=%d", h.schemaPort),
		"--node-host-provider", "flag",
		"--node-host", nodeHost,
		"--node-labels", "type=handoff",
		"--logging-modules", "trace,sidx",
		"--logging-levels", "debug,debug",
		"--measure-flush-timeout=0s",
		"--stream-flush-timeout=0s",
		"--trace-flush-timeout=0s",
		"--node-discovery-mode=file",
		"--node-discovery-file-path=" + discoveryFilePath,
		"--node-discovery-file-fetch-interval=1s",
	}
	h.closeFn = setup.CMD(args...)

	Eventually(helpers.HealthCheck(fmt.Sprintf("%s:%d", grpcHost, h.grpcPort), 10*time.Second, 10*time.Second,
		grpc.WithTransportCredentials(insecure.NewCredentials())), flags.EventuallyTimeout).Should(Succeed())
}

func (h *dataNodeHandle) stop() {
	if h.closeFn != nil {
		h.closeFn()
		h.closeFn = nil
	}
}

type liaisonHandle struct {
	closeFn    func()
	rootPath   string
	addr       string
	httpAddr   string
	grpcPort   int
	httpPort   int
	serverPort int
}

func newLiaisonHandle(rootPath string, grpcPort, httpPort, serverPort int) *liaisonHandle {
	return &liaisonHandle{
		rootPath:   rootPath,
		grpcPort:   grpcPort,
		httpPort:   httpPort,
		serverPort: serverPort,
		addr:       fmt.Sprintf("%s:%d", grpcHost, grpcPort),
		httpAddr:   fmt.Sprintf("%s:%d", grpcHost, httpPort),
	}
}

func (l *liaisonHandle) start(discoveryFilePath string, dataNodes []string) {
	Expect(l.closeFn).To(BeNil())
	joined := strings.Join(dataNodes, ",")
	Expect(os.Setenv("BYDB_DATA_NODE_LIST", joined)).To(Succeed())
	Expect(os.Setenv("BYDB_DATA_NODE_SELECTOR", "type=handoff")).To(Succeed())
	args := []string{
		"liaison",
		"--grpc-host=" + grpcHost,
		fmt.Sprintf("--grpc-port=%d", l.grpcPort),
		"--http-host=" + grpcHost,
		fmt.Sprintf("--http-port=%d", l.httpPort),
		"--liaison-server-grpc-host=" + grpcHost,
		fmt.Sprintf("--liaison-server-grpc-port=%d", l.serverPort),
		"--http-grpc-addr=" + l.addr,
		"--node-host-provider", "flag",
		"--node-host", nodeHost,
		"--stream-root-path=" + l.rootPath,
		"--measure-root-path=" + l.rootPath,
		"--trace-root-path=" + l.rootPath,
		"--stream-flush-timeout=500ms",
		"--measure-flush-timeout=500ms",
		"--trace-flush-timeout=500ms",
		"--stream-sync-interval=1s",
		"--measure-sync-interval=1s",
		"--trace-sync-interval=1s",
		"--handoff-max-size-percent=100",
		"--logging-modules", "trace,sidx",
		"--logging-levels", "debug,debug",
		"--node-discovery-mode=file",
		"--node-discovery-file-path=" + discoveryFilePath,
		"--node-discovery-file-fetch-interval=1s",
	}

	l.closeFn = setup.CMD(args...)

	// Node discovery waits for each address that does not answer, such as a stopped data node.
	Eventually(helpers.HTTPHealthCheck(l.httpAddr, ""), recoveryTimeout).Should(Succeed())
}

func (l *liaisonHandle) stop() {
	if l.closeFn != nil {
		l.closeFn()
		l.closeFn = nil
	}
	_ = os.Unsetenv("BYDB_DATA_NODE_LIST")
	_ = os.Unsetenv("BYDB_DATA_NODE_SELECTOR")
}

type suiteInfo struct {
	LiaisonAddr       string   `json:"liaison_addr"`
	DiscoveryFilePath string   `json:"discovery_file_path"`
	HandoffRoot       string   `json:"handoff_root"`
	DataNodes         []string `json:"data_nodes"`
}

var (
	connection        *grpc.ClientConn
	goods             []gleak.Goroutine
	cleanupFunc       func()
	handoffRoot       string
	discoveryFilePath string

	dnHandles [3]*dataNodeHandle
	liaison   *liaisonHandle

	spaceDef   func()
	liaisonDef func()
	dataDefs   []func()
)

func TestHandoff(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Trace Handoff Suite", Label("integration"))
}

var _ = SynchronizedBeforeSuite(func() []byte {
	Expect(logger.Init(logger.Logging{Env: "dev", Level: flags.LogLevel})).To(Succeed())
	goods = gleak.Goroutines()

	var dir string
	var err error
	dir, spaceDef, err = test.NewSpace()
	Expect(err).NotTo(HaveOccurred())
	dfWriter := setup.NewDiscoveryFileWriter(dir)
	discoveryFilePath = dfWriter.Path()

	dataDefs = make([]func(), 0, len(dnHandles))
	for i := range dnHandles {
		dataDir, def, errDir := test.NewSpace()
		Expect(errDir).NotTo(HaveOccurred())
		dataDefs = append(dataDefs, def)
		ports, errPorts := test.AllocateFreePorts(3)
		Expect(errPorts).NotTo(HaveOccurred())
		dnHandles[i] = newDataNodeHandle(dataDir, ports[0], ports[1], ports[2])
		dnHandles[i].start(discoveryFilePath)
		dfWriter.AddNode(fmt.Sprintf("data-%d", i), dnHandles[i].addr)
	}

	liaisonPath, def, err := test.NewSpace()
	Expect(err).NotTo(HaveOccurred())
	liaisonDef = def
	liaisonPorts, err := test.AllocateFreePorts(3)
	Expect(err).NotTo(HaveOccurred())
	liaison = newLiaisonHandle(liaisonPath, liaisonPorts[0], liaisonPorts[1], liaisonPorts[2])
	nodeAddrs := dataNodeAddrs()
	liaison.start(discoveryFilePath, nodeAddrs)
	liaisonNodeAddr := fmt.Sprintf("%s:%d", nodeHost, liaisonPorts[2])
	dfWriter.AddNode(liaisonNodeAddr, liaisonNodeAddr)

	clusterConfig := setup.PropertyClusterConfig(dfWriter)
	for i := range dnHandles {
		clusterConfig.AddSchemaServerAddr(dnHandles[i].schemaAddr)
	}
	setup.PreloadSchemaViaProperty(clusterConfig, func(ctx context.Context, registry schema.Registry) error {
		return testtrace.PreloadSchema(ctx, oneReplicaRegistry{Registry: registry})
	})

	handoffRoot = filepath.Join(liaisonPath, "trace", "data", "handoff", "nodes")

	cleanupFunc = func() {
		if liaison != nil {
			liaison.stop()
		}
		for i := range dnHandles {
			if dnHandles[i] != nil {
				dnHandles[i].stop()
			}
		}
		if liaisonDef != nil {
			liaisonDef()
		}
		for _, def := range dataDefs {
			if def != nil {
				def()
			}
		}
		if spaceDef != nil {
			spaceDef()
		}
	}

	info := suiteInfo{
		LiaisonAddr:       liaison.addr,
		DiscoveryFilePath: discoveryFilePath,
		HandoffRoot:       handoffRoot,
		DataNodes:         nodeAddrs,
	}
	payload, err := json.Marshal(info)
	Expect(err).NotTo(HaveOccurred())
	return payload
}, func(data []byte) {
	var info suiteInfo
	Expect(json.Unmarshal(data, &info)).To(Succeed())
	discoveryFilePath = info.DiscoveryFilePath
	handoffRoot = info.HandoffRoot
	if liaison == nil {
		liaison = &liaisonHandle{addr: info.LiaisonAddr}
	} else {
		liaison.addr = info.LiaisonAddr
	}

	var err error
	connection, err = grpchelper.Conn(info.LiaisonAddr, 10*time.Second,
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	Expect(err).NotTo(HaveOccurred())
})

var _ = SynchronizedAfterSuite(func() {
	if connection != nil {
		Expect(connection.Close()).To(Succeed())
	}
}, func() {})

var _ = ReportAfterSuite("Trace Handoff Suite", func(report Report) {
	if report.SuiteSucceeded {
		if cleanupFunc != nil {
			cleanupFunc()
		}
		Eventually(gleak.Goroutines, flags.EventuallyTimeout).ShouldNot(gleak.HaveLeaked(goods))
	}
})

var _ = Describe("trace handoff", func() {
	It("queues a part only if it lacks copies and replays it to the recovered node", func() {
		Expect(connection).NotTo(BeNil())

		// Every shard has two copies. The first node stays up until the end.
		liveAddr, standInAddr := dnHandles[0].addr, dnHandles[2].addr
		stopNode := func(index int, active ...string) {
			GinkgoHelper()
			By(fmt.Sprintf("stopping %s", dnHandles[index].addr))
			dnHandles[index].stop()
			// A part that is synced before the liaison notices is sent to the stopped node first.
			Eventually(func() ([]string, error) {
				return activeDataNodes(connection)
			}, recoveryTimeout).Should(ConsistOf(active))
		}
		writeQueueParts := func() ([]string, error) {
			return filepath.Glob(filepath.Join(filepath.Dir(filepath.Dir(handoffRoot)), traceGroup, "shard-*", strings.Repeat("[0-9a-f]", 16)))
		}

		By("ensuring the handoff queue starts empty")
		Expect(pendingParts()).To(BeEmpty())

		stopNode(1, liveAddr, standInAddr)
		for shard := range uint32(traceShardCount) {
			By(fmt.Sprintf("writing a trace to shard %d while two nodes are up", shard))
			traceID := generateTraceIDForShard("enough-copies", shard, traceShardCount)
			writeTime := writeTrace(connection, traceID)
			Eventually(func() error {
				return queryTrace(connection, traceID, writeTime)
			}, flags.EventuallyTimeout).Should(Succeed())
		}
		// The traces may be found before their parts are flushed and synced, which takes up to 1.5 seconds.
		Consistently(pendingParts, 5*time.Second).Should(BeEmpty(), "both copies exist, so nothing may be queued for the stopped node")
		Expect(writeQueueParts()).To(BeEmpty(), "the parts must have been synced")

		stopNode(2, liveAddr)
		const targetShard = 0
		By("writing a trace while one node is up")
		traceID := generateTraceIDForShard("before-restart", targetShard, traceShardCount)
		writeTime := writeTrace(connection, traceID)
		Eventually(pendingParts, flags.EventuallyTimeout).Should(HaveLen(1), "one copy is missing")
		var targetAddr string
		for addr, count := range pendingParts() {
			Expect(count).To(Equal(1))
			targetAddr = addr
		}
		targetIndex := slices.IndexFunc(dnHandles[:], func(h *dataNodeHandle) bool { return h.addr == targetAddr })
		Expect(targetIndex).To(BeNumerically(">", 0), "only a stopped node may get the part through handoff")

		By("restarting the liaison once the part has left its write queue")
		Eventually(writeQueueParts, flags.EventuallyTimeout).Should(BeEmpty())
		liaison.stop()
		liaison.start(discoveryFilePath, dataNodeAddrs())
		Eventually(func() ([]string, error) {
			return activeDataNodes(connection)
		}, recoveryTimeout).Should(ConsistOf(liveAddr))
		Expect(pendingParts()).To(Equal(map[string]int{targetAddr: 1}))

		By("writing another trace to the same shard")
		secondTraceID := generateTraceIDForShard("after-restart", targetShard, traceShardCount)
		secondWriteTime := writeTrace(connection, secondTraceID)
		Eventually(pendingParts, flags.EventuallyTimeout).Should(Equal(map[string]int{targetAddr: 2}),
			"the part written after the restart must be queued too")
		verifyTraces := func() {
			GinkgoHelper()
			test.EventuallyConsistently(func() error {
				return errors.Join(queryTrace(connection, traceID, writeTime), queryTrace(connection, secondTraceID, secondWriteTime))
			}, flags.EventuallyTimeout).Should(Succeed())
			test.EventuallyConsistently(func() error {
				return errors.Join(queryTraceByService(connection, "handoff_service", traceID, writeTime),
					queryTraceByService(connection, "handoff_service", secondTraceID, secondWriteTime))
			}, flags.EventuallyTimeout).Should(Succeed())
		}

		By(fmt.Sprintf("restarting %s after queueing data", targetAddr))
		dnHandles[targetIndex].start(discoveryFilePath)

		By("waiting for the queue to drain")
		Eventually(pendingParts, recoveryTimeout).Should(BeEmpty())

		By("verifying the replayed traces can be queried by trace ID and by an indexed tag")
		verifyTraces()

		By("stopping the node that took the writes to ensure the traces reside on the recovered node")
		dnHandles[0].stop()
		defer dnHandles[0].start(discoveryFilePath)

		verifyTraces()
	})
})

// oneReplicaRegistry creates the groups with one replica.
type oneReplicaRegistry struct {
	schema.Registry
}

func (r oneReplicaRegistry) CreateGroup(ctx context.Context, group *commonv1.Group) (int64, error) {
	group.ResourceOpts.Replicas = 1
	return r.Registry.CreateGroup(ctx, group)
}

func dataNodeAddrs() []string {
	addrs := make([]string, 0, len(dnHandles))
	for _, handle := range dnHandles {
		addrs = append(addrs, handle.addr)
	}
	return addrs
}

// pendingParts returns the number of queued parts of each node that has any.
func pendingParts() map[string]int {
	pending := make(map[string]int)
	for _, addr := range dataNodeAddrs() {
		if count := countPendingParts(addr); count > 0 {
			pending[addr] = count
		}
	}
	return pending
}

// activeDataNodes returns the data nodes the liaison currently sends data to.
func activeDataNodes(conn *grpc.ClientConn) ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	state, err := databasev1.NewClusterStateServiceClient(conn).GetClusterState(ctx, &databasev1.GetClusterStateRequest{})
	if err != nil {
		return nil, err
	}
	return state.GetRouteTables()["tire2"].GetActive(), nil
}

func writeTrace(conn *grpc.ClientConn, traceID string) time.Time {
	client := tracev1.NewTraceServiceClient(conn)
	baseTime := time.Now().UTC().Truncate(time.Millisecond)

	tags := []*modelv1.TagValue{
		{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: traceID}}},
		{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: 1}}},
		{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "handoff_service"}}},
		{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "handoff_instance"}}},
		{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "/handoff"}}},
		{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: 321}}},
		{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "span-" + traceID}}},
		{Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(baseTime)}},
	}

	// This suite's harness hand-rolls data-node/liaison bring-up (newDataNodeHandle,
	// newLiaisonHandle) instead of going through pkg/test/setup, so it has no
	// awaitPreloadedSchemasApplied-style barrier: PreloadSchemaViaProperty runs after
	// the liaison is already serving, and even once the schema lands server-side the
	// liaison's own write cache can still lag for a moment. A lagging liaison refuses
	// the single row with a status (e.g. STATUS_NOT_FOUND) rather than a stream error,
	// so a prior Recv()-only check that ignored the status would silently accept a
	// refused write. A refused row stores nothing, so retrying the whole
	// open-stream-send-close-check sequence is safe; baseTime is fixed across
	// attempts since it is also the timestamp the caller later queries by, and it
	// stays well within the timestamp validator's wide allowed range for the
	// duration of a single recoveryTimeout window.
	Eventually(func() (string, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		stream, err := client.Write(ctx)
		if err != nil {
			return "", err
		}
		if sendErr := stream.Send(&tracev1.WriteRequest{
			Metadata: &commonv1.Metadata{Name: "sw", Group: traceGroup},
			Tags:     tags,
			Span:     []byte("span-" + traceID),
			Version:  1,
		}); sendErr != nil {
			return "", sendErr
		}
		if closeErr := stream.CloseSend(); closeErr != nil {
			return "", closeErr
		}
		resp, recvErr := stream.Recv()
		if recvErr != nil {
			return "", recvErr
		}
		return resp.GetStatus(), nil
	}, recoveryTimeout).Should(Equal(modelv1.Status_STATUS_SUCCEED.String()))

	return baseTime
}

func queryTrace(conn *grpc.ClientConn, traceID string, ts time.Time) error {
	client := tracev1.NewTraceServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	req := &tracev1.QueryRequest{
		Groups: []string{traceGroup},
		Name:   "sw",
		TimeRange: &modelv1.TimeRange{
			Begin: timestamppb.New(ts.Add(-5 * time.Minute)),
			End:   timestamppb.New(ts.Add(5 * time.Minute)),
		},
		Criteria: &modelv1.Criteria{
			Exp: &modelv1.Criteria_Condition{
				Condition: &modelv1.Condition{
					Name: "trace_id",
					Op:   modelv1.Condition_BINARY_OP_EQ,
					Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{
						Str: &modelv1.Str{Value: traceID},
					}},
				},
			},
		},
		TagProjection: []string{"trace_id"},
	}

	resp, err := client.Query(ctx, req)
	if err != nil {
		return err
	}
	if len(resp.GetTraces()) == 0 {
		return fmt.Errorf("trace %s not found", traceID)
	}
	return nil
}

func countPendingParts(nodeAddr string) int {
	sanitized := sanitizeNodeAddr(nodeAddr)
	nodeDir := filepath.Join(handoffRoot, sanitized)

	entries, err := os.ReadDir(nodeDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0
		}
		Fail(fmt.Sprintf("failed to read handoff directory %s: %v", nodeDir, err))
	}

	count := 0
	for _, entry := range entries {
		// A part is assembled in a .tmp directory first.
		if entry.IsDir() && filepath.Ext(entry.Name()) != ".tmp" {
			count++
		}
	}
	return count
}

func sanitizeNodeAddr(addr string) string {
	replacer := strings.NewReplacer(":", "_", "/", "_", "\\", "_")
	return replacer.Replace(addr)
}

func generateTraceIDForShard(prefix string, shardID uint32, shardCount uint32) string {
	for i := 0; i < 10000; i++ {
		candidate := fmt.Sprintf("handoff-trace-%s-%d-%d", prefix, shardID, i)
		if uint32(partition.TraceShardID(candidate, shardCount)) == shardID {
			return candidate
		}
	}
	Fail(fmt.Sprintf("failed to generate trace ID for shard %d", shardID))
	return ""
}

// queryTraceByService queries traces by service_id, which exercises the sidx secondary index.
// If sidx parts were replayed with MinTimestamp=0 or without their core part, the sidx data is rejected
// or dropped, and this query fails to find the trace even though core data exists.
func queryTraceByService(conn *grpc.ClientConn, serviceID, traceID string, ts time.Time) error {
	client := tracev1.NewTraceServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	req := &tracev1.QueryRequest{
		Groups: []string{traceGroup},
		Name:   "sw",
		TimeRange: &modelv1.TimeRange{
			Begin: timestamppb.New(ts.Add(-5 * time.Minute)),
			End:   timestamppb.New(ts.Add(5 * time.Minute)),
		},
		Criteria: &modelv1.Criteria{
			Exp: &modelv1.Criteria_Condition{
				Condition: &modelv1.Condition{
					Name: "service_id",
					Op:   modelv1.Condition_BINARY_OP_EQ,
					Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{
						Str: &modelv1.Str{Value: serviceID},
					}},
				},
			},
		},
		OrderBy:       &modelv1.QueryOrder{IndexRuleName: "timestamp", Sort: modelv1.Sort_SORT_DESC},
		Limit:         10,
		TagProjection: []string{"trace_id", "service_id"},
	}

	resp, queryErr := client.Query(ctx, req)
	if queryErr != nil {
		return queryErr
	}
	for _, trace := range resp.GetTraces() {
		if trace.GetTraceId() == traceID {
			return nil
		}
	}
	return fmt.Errorf("trace %s not found for service_id=%s", traceID, serviceID)
}
