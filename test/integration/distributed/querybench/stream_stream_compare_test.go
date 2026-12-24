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
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/helpers"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
	test_stream "github.com/apache/skywalking-banyandb/pkg/test/stream"
)

const (
	compareStreamGroup = "default"
	compareStreamName  = "sw"
)

type streamElementChecksum struct {
	elements     int
	unorderedSum uint64
	seqHash      uint64
}

func (c *streamElementChecksum) add(el *streamv1.Element, ordered bool) {
	h := fnv.New64a()
	_, _ = h.Write([]byte(el.GetElementId()))
	if ts := el.GetTimestamp(); ts != nil {
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], uint64(ts.AsTime().UnixNano()))
		_, _ = h.Write(buf[:])
	}
	opts := proto.MarshalOptions{Deterministic: true}
	for _, fam := range el.GetTagFamilies() {
		_, _ = h.Write([]byte(fam.GetName()))
		for _, tag := range fam.GetTags() {
			_, _ = h.Write([]byte(tag.GetKey()))
			if b, err := opts.Marshal(tag.GetValue()); err == nil {
				_, _ = h.Write(b)
			}
		}
	}
	rowHash := h.Sum64()
	c.elements++
	c.unorderedSum += rowHash
	if ordered {
		seq := fnv.New64a()
		var prev [16]byte
		binary.LittleEndian.PutUint64(prev[:8], c.seqHash)
		binary.LittleEndian.PutUint64(prev[8:], rowHash)
		_, _ = seq.Write(prev[:])
		c.seqHash = seq.Sum64()
	}
}

type streamModelCompareCase struct {
	query         *streamv1.QueryRequest
	options       *modelv1.StreamOptions
	name          string
	wantCount     int
	ordered       bool
	streamingOnly bool
}

func buildStreamCompareWorkload(base time.Time, count int) []*streamv1.Element {
	out := make([]*streamv1.Element, 0, count)
	for i := range count {
		// Repeat an element ID every 50 rows across a 20ms step to exercise window dedup.
		elemID := fmt.Sprintf("bench-el-%05d", i)
		if i%5 == 0 {
			elemID = fmt.Sprintf("bench-dup-%03d", i%10)
		}
		out = append(out, &streamv1.Element{
			ElementId: elemID,
			Timestamp: timestamppb.New(base.Add(time.Duration(i) * 5 * time.Millisecond)),
			TagFamilies: []*modelv1.TagFamily{{
				Name: "searchable",
				Tags: []*modelv1.Tag{
					{Key: "trace_id", Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: elemID}}}},
					{Key: "service_id", Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: fmt.Sprintf("svc-%d", i%4)}}}},
					{Key: "duration", Value: &modelv1.TagValue{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: int64(i)}}}},
				},
			}},
		})
	}
	return out
}

func buildStreamModelCompareCases(base time.Time, total int) []streamModelCompareCase {
	newQuery := func(limit uint32) *streamv1.QueryRequest {
		return &streamv1.QueryRequest{
			Groups: []string{compareStreamGroup},
			Name:   compareStreamName,
			Limit:  limit,
			TimeRange: &modelv1.TimeRange{
				Begin: timestamppb.New(base.Add(-time.Minute)),
				End:   timestamppb.New(base.Add(24 * time.Hour)),
			},
			OrderBy: &modelv1.QueryOrder{Sort: modelv1.Sort_SORT_ASC},
			Projection: &modelv1.TagProjection{
				TagFamilies: []*modelv1.TagProjection_TagFamily{
					{Name: "searchable", Tags: []string{"trace_id", "service_id", "duration"}},
				},
			},
		}
	}
	return []streamModelCompareCase{
		{
			name:      "window_100",
			query:     newQuery(100),
			wantCount: min(100, total),
			ordered:   true,
		},
		{
			name:      "full",
			query:     newQuery(uint32(total)),
			wantCount: total,
			ordered:   true,
		},
		{
			name:  "dedup_window",
			query: newQuery(uint32(total)),
			options: &modelv1.StreamOptions{
				StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{
					MaxTimestampDistanceNs: uint64((20 * time.Millisecond).Nanoseconds()),
				},
			},
			ordered:       true,
			streamingOnly: true,
		},
	}
}

func TestStreamCompareHelpers(t *testing.T) {
	base := time.Unix(1_700_000_000, 0).UTC()
	rows := buildStreamCompareWorkload(base, 200)
	require.Len(t, rows, 200)

	// Ordered checksum distinguishes element order; additive multiset sum preserves duplicates.
	var ordA, ordB, unordA, unordB, dupA, dupB streamElementChecksum
	for _, el := range rows[:10] {
		ordA.add(el, true)
		unordA.add(el, false)
	}
	for i := 9; i >= 0; i-- {
		ordB.add(rows[i], true)
		unordB.add(rows[i], false)
	}
	require.Equal(t, unordA, unordB)
	require.NotEqual(t, ordA, ordB)
	dupA.add(rows[1], false)
	dupB.add(rows[1], false)
	dupB.add(rows[0], false)
	dupB.add(rows[0], false)
	require.NotEqual(t, dupA.unorderedSum, dupB.unorderedSum)

	cases := buildStreamModelCompareCases(base, len(rows))
	require.Len(t, cases, 3)
	require.Equal(t, "window_100", cases[0].name)
	require.Equal(t, uint32(100), cases[0].query.GetLimit())
	require.Equal(t, "full", cases[1].name)
	require.Equal(t, uint32(200), cases[1].query.GetLimit())
	require.Equal(t, "dedup_window", cases[2].name)
	require.True(t, cases[2].streamingOnly)
	require.Equal(t, uint64((20 * time.Millisecond).Nanoseconds()),
		cases[2].options.GetStreamDeduplicationWindow().GetMaxTimestampDistanceNs())
}

// TestStreamStreamCompare compares unary Query and StreamService.StreamQuery on stream data.
func TestStreamStreamCompare(t *testing.T) {
	if !getBool(envStreamCompare) {
		t.Skipf("set %s=1 and invoke run-docker.sh to compare unary with streamed stream queries", envStreamCompare)
	}
	if !getBool(envInContainer) {
		t.Fatalf("%s=1 requires a container; invoke run-docker.sh", envStreamCompare)
	}
	gomega.RegisterTestingT(t)
	if err := logger.Init(logger.Logging{Env: "dev", Level: "warn"}); err != nil {
		t.Fatal(err)
	}
	base := time.Now().Truncate(time.Minute)
	dir := getString(envReportDir, defaultReportDir)
	for _, field := range strings.Split(getString(envStreamSizes, "1000,10000"), ",") {
		total, err := strconv.Atoi(strings.TrimSpace(field))
		if err != nil {
			t.Fatalf("invalid %s: %v", envStreamSizes, err)
		}
		runStreamModelCompare(t, dir, total, base)
	}
}

func runStreamModelCompare(t *testing.T, dir string, total int, base time.Time) {
	t.Helper()
	logDir := filepath.Join(dir, "stream-logs", strconv.Itoa(total))
	require.NoError(t, os.MkdirAll(logDir, 0o755))
	root, err := os.MkdirTemp("", "stream-model-compare")
	require.NoError(t, err)
	defer os.RemoveAll(root)

	writer := setup.NewDiscoveryFileWriter(root)
	config := setup.PropertyClusterConfig(writer)
	dialOpts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	var servers []*serverProcess
	defer func() {
		for i := len(servers) - 1; i >= 0; i-- {
			servers[i].stop()
		}
	}()
	healthy := func(addr string) {
		gomega.Eventually(helpers.HealthCheck(addr, 10*time.Second, 10*time.Second, dialOpts...), time.Minute, 200*time.Millisecond).Should(gomega.Succeed())
	}
	procs := getInt("DQB_STREAM_PROCS", 2)
	for i := range streamCompareNodes {
		ports, pErr := test.AllocateFreePorts(4)
		require.NoError(t, pErr)
		dataDir := filepath.Join(root, fmt.Sprintf("data-%d", i))
		role := fmt.Sprintf("data-%d", i)
		servers = append(servers, startServer(t, role, filepath.Join(logDir, role+".log"), procs, "data",
			"--grpc-host=localhost", fmt.Sprintf("--grpc-port=%d", ports[0]), fmt.Sprintf("--property-repair-gossip-grpc-port=%d", ports[1]),
			fmt.Sprintf("--http-port=%d", ports[2]), "--schema-server-grpc-host=127.0.0.1", fmt.Sprintf("--schema-server-grpc-port=%d", ports[3]),
			"--stream-root-path="+dataDir, "--measure-root-path="+dataDir, "--property-root-path="+dataDir, "--trace-root-path="+dataDir,
			"--schema-server-root-path="+dataDir, "--node-discovery-file-path="+writer.Path()))
		healthy(fmt.Sprintf("localhost:%d", ports[0]))
		config.AddSchemaServerAddr(fmt.Sprintf("127.0.0.1:%d", ports[3]))
		writer.AddNode(fmt.Sprintf("127.0.0.1:%d", ports[0]), fmt.Sprintf("127.0.0.1:%d", ports[0]))
	}
	setup.PreloadSchemaViaProperty(config, test_stream.PreloadSchema)
	config.AddLoadedKinds(schema.KindStream)
	ports, err := test.AllocateFreePorts(3)
	require.NoError(t, err)
	liaisonDir := filepath.Join(root, "liaison")
	servers = append(servers, startServer(t, "liaison", filepath.Join(logDir, "liaison.log"), procs, "liaison",
		"--grpc-host=localhost", fmt.Sprintf("--grpc-port=%d", ports[0]), "--http-host=localhost", fmt.Sprintf("--http-port=%d", ports[1]),
		"--liaison-server-grpc-host=localhost", fmt.Sprintf("--liaison-server-grpc-port=%d", ports[2]),
		fmt.Sprintf("--http-grpc-addr=localhost:%d", ports[0]),
		"--stream-root-path="+liaisonDir, "--measure-root-path="+liaisonDir, "--trace-root-path="+liaisonDir, "--node-discovery-file-path="+writer.Path()))
	liaisonAddr := fmt.Sprintf("localhost:%d", ports[0])
	healthy(liaisonAddr)
	writer.AddNode(fmt.Sprintf("127.0.0.1:%d", ports[2]), fmt.Sprintf("127.0.0.1:%d", ports[2]))

	conn, err := grpchelper.Conn(liaisonAddr, 10*time.Second,
		append(dialOpts, grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(streamCompareReceive)))...)
	require.NoError(t, err)
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	client := streamv1.NewStreamServiceClient(conn)
	rows := buildStreamCompareWorkload(base, total)
	writeStreamBenchData(ctx, client, rows)

	for _, tc := range buildStreamModelCompareCases(base, total) {
		var unarySum streamElementChecksum
		if !tc.streamingOnly {
			t0 := time.Now()
			resp, qErr := client.Query(ctx, tc.query)
			require.NoError(t, qErr)
			for _, el := range resp.GetElements() {
				unarySum.add(el, tc.ordered)
			}
			t.Logf("%s total=%d unary count=%d dur=%s", tc.name, total, unarySum.elements, time.Since(t0))
		}
		t0 := time.Now()
		stream, sErr := client.StreamQuery(ctx, &streamv1.StreamQueryRequest{Query: tc.query, Options: tc.options})
		require.NoError(t, sErr)
		var (
			streamSum  streamElementChecksum
			gotHeader  *modelv1.StreamHeader
			gotTrailer *modelv1.StreamTrailer
		)
		for {
			ev, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}
			require.NoError(t, recvErr)
			if h := ev.GetHeader(); h != nil {
				gotHeader = h
			}
			if tr := ev.GetTrailer(); tr != nil {
				gotTrailer = tr
			}
			for _, el := range ev.GetChunk().GetElements() {
				streamSum.add(el, tc.ordered)
			}
		}
		require.NotNil(t, gotHeader)
		require.NotNil(t, gotTrailer)
		require.Equal(t, uint64(streamSum.elements), gotTrailer.GetStats().GetRows())
		if !tc.streamingOnly {
			require.Equal(t, unarySum.elements, streamSum.elements)
			require.Equal(t, unarySum.unorderedSum, streamSum.unorderedSum)
			if tc.ordered {
				require.Equal(t, unarySum.seqHash, streamSum.seqHash)
			}
		} else {
			require.Positive(t, streamSum.elements)
		}
		t.Logf("%s total=%d stream count=%d dur=%s (%s)", tc.name, total, streamSum.elements, time.Since(t0), runtime.Version())
	}
}

func writeStreamBenchData(ctx context.Context, client streamv1.StreamServiceClient, rows []*streamv1.Element) {
	spec := []*streamv1.TagFamilySpec{{Name: "searchable", TagNames: []string{"trace_id", "service_id", "duration"}}}
	gomega.Eventually(func(innerGm gomega.Gomega) {
		wc, err := client.Write(ctx)
		innerGm.Expect(err).NotTo(gomega.HaveOccurred())
		for i, el := range rows {
			req := &streamv1.WriteRequest{
				MessageId: uint64(i + 1),
				Element: &streamv1.ElementValue{
					ElementId: el.GetElementId(),
					Timestamp: el.GetTimestamp(),
					TagFamilies: []*modelv1.TagFamilyForWrite{{
						Tags: []*modelv1.TagValue{
							el.GetTagFamilies()[0].GetTags()[0].GetValue(),
							el.GetTagFamilies()[0].GetTags()[1].GetValue(),
							el.GetTagFamilies()[0].GetTags()[2].GetValue(),
						},
					}},
				},
			}
			if i == 0 {
				req.Metadata = &commonv1.Metadata{Group: compareStreamGroup, Name: compareStreamName}
				req.TagFamilySpec = spec
			}
			innerGm.Expect(wc.Send(req)).To(gomega.Succeed())
		}
		innerGm.Expect(wc.CloseSend()).To(gomega.Succeed())
		for {
			ack, recvErr := wc.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}
			innerGm.Expect(recvErr).NotTo(gomega.HaveOccurred())
			innerGm.Expect(ack.GetStatus()).To(gomega.Equal(modelv1.Status_STATUS_SUCCEED.String()))
		}
	}, time.Minute, 200*time.Millisecond).Should(gomega.Succeed())
}
