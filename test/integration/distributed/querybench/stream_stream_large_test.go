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
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	test_stream "github.com/apache/skywalking-banyandb/pkg/test/stream"
)

const (
	streamLargeDedupWindow = 20 * time.Millisecond
	streamLargeSeedSlice   = 100_000
	// Acknowledgements follow the server's 200 ms batch seal; leave room for a
	// useful ingestion batch while bounding requests outstanding during backpressure.
	streamLargeWriteInFlight = 4096
)

// TestStreamStreamLarge measures the first timestamp-ordered scan with fixed-window
// deduplication. Query-wide exact deduplication deliberately has no constant-memory gate.
func TestStreamStreamLarge(t *testing.T) {
	runStreamLargeReport(t, engineStream, runStreamModelLarge)
}

func streamLargeCase(base time.Time, count int) streamModelCompareCase {
	return streamModelCompareCase{
		name: "full_window_memory", wantCount: count, ordered: true,
		want: streamCompareExpected(base, count),
		query: &streamv1.QueryRequest{
			Groups: []string{compareStreamGroup}, Name: compareStreamName, Limit: math.MaxInt32,
			TimeRange: &modelv1.TimeRange{
				Begin: timestamppb.New(base.Add(-time.Minute)),
				End:   timestamppb.New(base.Add(time.Duration(count)*time.Millisecond + time.Minute)),
			},
			OrderBy: &modelv1.QueryOrder{Sort: modelv1.Sort_SORT_ASC},
			Projection: &modelv1.TagProjection{TagFamilies: []*modelv1.TagProjection_TagFamily{
				{Name: "searchable", Tags: []string{"trace_id", "service_id", "duration"}},
			}},
		},
		options: &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{
			MaxTimestampDistanceNs: uint64(streamLargeDedupWindow.Nanoseconds()),
		}},
	}
}

func runStreamModelLarge(t *testing.T, dir, api string, repeat int, report *streamLargeReport) streamLargeSample {
	t.Helper()
	require.Positive(t, report.Spans)
	logDir := filepath.Join(dir, "logs", fmt.Sprintf("large-stream-%s-%d", api, repeat))
	require.NoError(t, os.MkdirAll(logDir, 0o755))
	cluster := startStreamCompareCluster(t, logDir, compareModel{
		preload: test_stream.PreloadSchema, kind: schema.KindStream, scan: "streamQueryProcessor).Rev",
	})
	defer cluster.stop()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Hour)
	defer cancel()
	base := time.Unix(0, report.BaseNanos)
	client := streamv1.NewStreamServiceClient(cluster.conn)
	registry := databasev1.NewStreamRegistryServiceClient(cluster.conn)
	// A metadata lookup is not a data query: the first scan must remain cold.
	gomega.Eventually(func() error {
		_, err := registry.Get(ctx, &databasev1.StreamRegistryServiceGetRequest{
			Metadata: &commonv1.Metadata{Group: compareStreamGroup, Name: compareStreamName},
		})
		return err
	}, time.Minute, time.Second).Should(gomega.Succeed())
	// Schema visibility does not imply that liaison discovery has made both data
	// nodes writable. Wait on data and liaison routes without warming a data query.
	routes := databasev1.NewClusterStateServiceClient(cluster.conn)
	gomega.Eventually(func() error {
		state, routeErr := routes.GetClusterState(ctx, &databasev1.GetClusterStateRequest{})
		if routeErr != nil {
			return routeErr
		}
		if active := len(state.GetRouteTables()["tire2"].GetActive()); active != streamCompareNodes {
			return fmt.Errorf("%d of %d data nodes are active", active, streamCompareNodes)
		}
		if len(state.GetRouteTables()["tire1"].GetActive()) == 0 {
			return errors.New("liaison write route is not active")
		}
		return nil
	}, time.Minute, time.Second).Should(gomega.Succeed())
	written := time.Now()
	for start := 0; start < report.Spans; start += streamLargeSeedSlice {
		end := min(start+streamLargeSeedSlice, report.Spans)
		step := (end - start + defaultWriters - 1) / defaultWriters
		group, groupCtx := errgroup.WithContext(ctx)
		for first := start; first < end; first += step {
			group.Go(func() error { return writeStreamLargeRange(groupCtx, client, base, first, min(first+step, end)) })
		}
		// Never retry a partially accepted write: that would change the unique fixture.
		require.NoError(t, group.Wait())
		// Exceed the five-second flush interval before admitting the next burst.
		require.NoError(t, cluster.waitQuiet(10))
		t.Logf("%s/%d: seeded %d/%d elements", api, repeat, end, report.Spans)
	}
	t.Logf("%s/%d: wrote %d elements in %s", api, repeat, report.Spans, time.Since(written).Round(time.Second))
	full := streamLargeCase(base, report.Spans)
	var queryClient streamv1.StreamServiceClient = client
	if api == apiBydbQL {
		queryClient = bydbqlStreamClient{client: bydbqlv1.NewBydbQLServiceClient(cluster.conn)}
	}
	sample := cluster.largeSample(ctx, t, api, repeat,
		func() (streamCompareCall, error) { return callStreamModel(ctx, queryClient, &full, modeStreaming) },
		func() (streamCompareCall, error) { return callStreamModel(ctx, queryClient, &full, modeUnary) })
	sample.Elements = sample.Spans
	return sample
}

// writeStreamLargeRange generates one request at a time while concurrently draining
// acknowledgements. Bounded in-flight requests and server retry hints prevent the
// fixture writer from outrunning ingestion; no full-fixture slice exists.
func writeStreamLargeRange(ctx context.Context, client streamv1.StreamServiceClient, base time.Time, first, end int) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	wire, err := client.Write(ctx)
	if err != nil {
		return err
	}
	group, groupCtx := errgroup.WithContext(ctx)
	var pauseUntil atomic.Int64
	inFlight := make(chan struct{}, streamLargeWriteInFlight)
	group.Go(func() error {
		defer cancel()
		acknowledged := 0
		for {
			ack, recvErr := wire.Recv()
			if errors.Is(recvErr, io.EOF) {
				if acknowledged != end-first {
					return fmt.Errorf("acknowledged %d of %d stream elements", acknowledged, end-first)
				}
				return nil
			}
			if recvErr != nil {
				return recvErr
			}
			if ack.GetStatus() != modelv1.Status_STATUS_SUCCEED.String() {
				return fmt.Errorf("write message %d: %s", ack.GetMessageId(), ack.GetStatus())
			}
			if delay := ack.GetRetryAfterMs(); delay > 0 {
				deadline := time.Now().Add(time.Duration(delay) * time.Millisecond).UnixNano()
				for previous := pauseUntil.Load(); previous < deadline; previous = pauseUntil.Load() {
					if pauseUntil.CompareAndSwap(previous, deadline) {
						break
					}
				}
			}
			select {
			case <-inFlight:
			default:
				return errors.New("unexpected stream write acknowledgement")
			}
			acknowledged++
		}
	})
	group.Go(func() error {
		for i := first; i < end; i++ {
			select {
			case inFlight <- struct{}{}:
			case <-groupCtx.Done():
				return groupCtx.Err()
			}
			if waitErr := waitStreamLargeWrite(groupCtx, &pauseUntil); waitErr != nil {
				return waitErr
			}
			row := streamCompareElement(base, i)
			tags := row.GetTagFamilies()[0].GetTags()
			values := make([]*modelv1.TagValue, len(tags))
			for j, tag := range tags {
				values[j] = tag.GetValue()
			}
			req := &streamv1.WriteRequest{MessageId: uint64(i + 1), Element: &streamv1.ElementValue{
				ElementId: row.GetElementId(), Timestamp: row.GetTimestamp(),
				TagFamilies: []*modelv1.TagFamilyForWrite{{Tags: values}},
			}}
			if i == first {
				req.Metadata = &commonv1.Metadata{Group: compareStreamGroup, Name: compareStreamName}
				req.TagFamilySpec = []*streamv1.TagFamilySpec{{
					Name:     "searchable",
					TagNames: []string{"trace_id", "service_id", "duration", "service_instance_id", "state"},
				}}
			}
			if sendErr := wire.Send(req); sendErr != nil {
				cancel()
				return sendErr
			}
		}
		if closeErr := wire.CloseSend(); closeErr != nil {
			cancel()
			return closeErr
		}
		return nil
	})
	return group.Wait()
}

// waitStreamLargeWrite rechecks the deadline because later acknowledgements may extend it.
func waitStreamLargeWrite(ctx context.Context, pauseUntil *atomic.Int64) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		delay := time.Until(time.Unix(0, pauseUntil.Load()))
		if delay <= 0 {
			return nil
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func TestStreamLargeWriterPauseCancellation(t *testing.T) {
	var pauseUntil atomic.Int64
	pauseUntil.Store(time.Now().Add(time.Hour).UnixNano())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- waitStreamLargeWrite(ctx, &pauseUntil) }()
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("writer did not cancel its server-requested pause")
	}
}

func TestStreamLargeModelHelpers(t *testing.T) {
	base := time.Unix(1_700_000_000, 0).UTC()
	full := streamLargeCase(base, 41)
	require.Equal(t, uint32(math.MaxInt32), full.query.GetLimit())
	require.Equal(t, 41, full.want.elements)
	require.Equal(t, streamCompareExpected(base, 41), full.want)
	require.Equal(t, uint64(20_000_000), full.options.GetStreamDeduplicationWindow().GetMaxTimestampDistanceNs())
	require.Equal(t, base.Add(41*time.Millisecond+time.Minute), full.query.GetTimeRange().GetEnd().AsTime())
	for i := range 41 {
		row := streamCompareElement(base, i)
		require.Equal(t, base.Add(time.Duration(i)*time.Millisecond), row.GetTimestamp().AsTime())
		require.Len(t, row.GetTagFamilies()[0].GetTags(), 5, "include mandatory entity tags even though only three tags are projected")
	}
	report := &streamLargeReport{Engine: engineStream, Spans: streamLargeSpans, NodeBytes: streamCompareNodeBytes}
	require.Equal(t, []string{apiNative, apiBydbQL}, report.apis())
	require.Equal(t, "elements", report.unit())
	require.Contains(t, report.markdown(), "20 ms")
	for _, outcome := range []string{"refused: per-query memory limit", "refused: gRPC message limit", "failed: timeout", "server exited: liaison"} {
		report.Samples = nil
		for repeat := range streamLargeRepeats {
			report.Samples = append(report.Samples, streamLargeSample{API: apiNative, Repeat: repeat, UnaryOutcome: outcome})
		}
		if strings.HasPrefix(outcome, "refused:") {
			require.Equal(t, "pass", report.gates()[0].verdict)
		} else {
			require.Contains(t, report.gates()[0].verdict, "FAIL", "a broken unary query is not evidence of a capacity advantage")
		}
	}
}

type streamLargeWriterTestServer struct {
	streamv1.UnimplementedStreamServiceServer
	mode string
}

func (s *streamLargeWriterTestServer) Write(wire grpc.BidiStreamingServer[streamv1.WriteRequest, streamv1.WriteResponse]) error {
	var hintAt time.Time
	for count := 0; ; count++ {
		req, err := wire.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if req.GetMessageId() != uint64(count+11) || len(req.GetElement().GetTagFamilies()[0].GetTags()) != 5 {
			return errors.New("unexpected message identity or missing entity tags")
		}
		if count == 0 && (req.GetMetadata().GetName() != compareStreamName || len(req.GetTagFamilySpec()[0].GetTagNames()) != 5) {
			return errors.New("missing first-request metadata")
		}
		if s.mode == "missing-ack" && count == streamLargeWriteInFlight*2-1 {
			continue
		}
		if s.mode == "backpressure" && count == streamLargeWriteInFlight && time.Since(hintAt) < 100*time.Millisecond {
			return errors.New("writer ignored server retry delay")
		}
		outcome := modelv1.Status_STATUS_SUCCEED.String()
		if s.mode == "rejected" {
			outcome = "rejected"
		}
		response := &streamv1.WriteResponse{MessageId: req.GetMessageId(), Status: outcome}
		if s.mode == "backpressure" && count == 0 {
			hintAt = time.Now()
			response.RetryAfterMs = 100
		}
		if err = wire.Send(response); err != nil {
			return err
		}
	}
}

func TestStreamLargeWriter(t *testing.T) {
	for _, mode := range []string{"success", "backpressure", "rejected", "missing-ack"} {
		t.Run(mode, func(t *testing.T) {
			listener := bufconn.Listen(64 << 10)
			server := grpc.NewServer()
			streamv1.RegisterStreamServiceServer(server, &streamLargeWriterTestServer{mode: mode})
			defer server.Stop()
			go func() { _ = server.Serve(listener) }()
			conn, err := grpc.NewClient("passthrough:///large-writer", grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
			require.NoError(t, err)
			defer conn.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err = writeStreamLargeRange(ctx, streamv1.NewStreamServiceClient(conn), time.Unix(1_700_000_000, 0), 10, 10+streamLargeWriteInFlight*2)
			if mode == "success" || mode == "backpressure" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			require.NoError(t, ctx.Err(), "writer errors must cancel both directions without waiting for the outer timeout")
		})
	}
}
