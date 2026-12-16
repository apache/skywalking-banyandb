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

package tracestream_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
	test_trace "github.com/apache/skywalking-banyandb/pkg/test/trace"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
	trace_test_data "github.com/apache/skywalking-banyandb/test/cases/trace/data"
)

const (
	streamGroup     = "test-trace-group"
	streamTrace     = "sw"
	largeTraces     = 3000
	largeSpanBytes  = 8 << 10
	largeChunkRows  = 4
	streamQueryPath = "/api/v1/trace/data/stream"
)

type streamSpan struct {
	at       time.Time
	traceID  string
	spanID   string
	duration int64
	size     int
}

func streamStr(v string) *modelv1.TagValue {
	return &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: v}}}
}

func streamInt(v int64) *modelv1.TagValue {
	return &modelv1.TagValue{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: v}}}
}

func writeStreamSpans(conn *grpc.ClientConn, spans []streamSpan) {
	gomega.Eventually(func(innerGm gomega.Gomega) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		client, err := tracev1.NewTraceServiceClient(conn).Write(ctx)
		innerGm.Expect(err).NotTo(gomega.HaveOccurred())
		sendErr := make(chan error, 1)
		go func() {
			for i, span := range spans {
				payload := append([]byte("span-"+span.spanID), make([]byte, span.size)...)
				if err := client.Send(&tracev1.WriteRequest{
					Metadata: &commonv1.Metadata{Group: streamGroup, Name: streamTrace},
					Tags: []*modelv1.TagValue{
						streamStr(span.traceID), streamInt(1), streamStr("svc"), streamStr("inst"), streamStr("/endpoint"),
						streamInt(span.duration), streamStr(span.spanID),
						{Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(span.at)}},
					},
					Span:    payload,
					Version: uint64(i + 1),
				}); err != nil {
					sendErr <- err
					return
				}
			}
			sendErr <- client.CloseSend()
		}()
		for {
			ack, recvErr := client.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}
			innerGm.Expect(recvErr).NotTo(gomega.HaveOccurred())
			innerGm.Expect(ack.GetStatus()).To(gomega.Equal(modelv1.Status_STATUS_SUCCEED.String()))
		}
		innerGm.Expect(<-sendErr).NotTo(gomega.HaveOccurred())
	}, time.Minute).Should(gomega.Succeed())
}

func streamTraceQuery(base time.Time, indexRule string, limit uint32) *tracev1.QueryRequest {
	return &tracev1.QueryRequest{
		Groups: []string{streamGroup}, Name: streamTrace, Limit: limit,
		TimeRange:     &modelv1.TimeRange{Begin: timestamppb.New(base.Add(-time.Hour)), End: timestamppb.New(base.Add(time.Hour))},
		TagProjection: []string{"trace_id", "duration"},
		OrderBy:       &modelv1.QueryOrder{IndexRuleName: indexRule, Sort: modelv1.Sort_SORT_ASC},
	}
}

func connectTo(addr string) *grpc.ClientConn {
	conn, err := grpchelper.Conn(addr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20)))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	return conn
}

func startStreamCluster(config *setup.ClusterConfig, load func(context.Context, schema.Registry) error, nodeFlags ...[]string) []func() {
	closers := make([]func(), 0, len(nodeFlags))
	for _, f := range nodeFlags {
		closers = append(closers, setup.DataNode(config, f...))
	}
	setup.PreloadSchemaViaProperty(config, load)
	config.AddLoadedKinds(schema.KindTrace)
	return closers
}

// The result is far larger than everything the transport buffers, so a client that stops reading leaves the scans open.
var _ = ginkgo.Describe("Streamed trace query of a large result", ginkgo.Ordered, func() {
	var (
		conn         *grpc.ClientConn
		base         time.Time
		httpAddr     string
		closeNodes   []func()
		closeLiaison func()
		cleanup      func()
	)

	largeQuery := func() *tracev1.StreamQueryRequest {
		return &tracev1.StreamQueryRequest{
			Query: streamTraceQuery(base, "duration", largeTraces), Options: &modelv1.StreamOptions{MaxChunkRows: largeChunkRows},
		}
	}
	// openStream reads up to the first chunk of the large result.
	openStream := func(ctx context.Context) tracev1.TraceService_StreamQueryClient {
		stream, err := tracev1.NewTraceServiceClient(conn).StreamQuery(ctx, largeQuery())
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		event, err := stream.Recv()
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(event.GetHeader()).NotTo(gomega.BeNil())
		event, err = stream.Recv()
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(event.GetChunk().GetTraces()).NotTo(gomega.BeEmpty())
		return stream
	}
	// settledChunks waits until the data nodes stop sending and returns how many chunks they sent since start.
	settledChunks := func(start int64) int64 {
		last := int64(-1)
		gomega.Eventually(func() bool {
			current := data.ScanChunkCount()
			settled := current == last
			last = current
			return settled
		}, flags.EventuallyTimeout, time.Second).Should(gomega.BeTrue())
		return last - start
	}
	// drain reads to the end and returns the status error and whether there was a trailer.
	drain := func(stream tracev1.TraceService_StreamQueryClient) (error, bool) {
		trailer := false
		for {
			event, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return nil, trailer
			}
			if err != nil {
				return err, trailer
			}
			trailer = trailer || event.GetTrailer() != nil
		}
	}

	ginkgo.BeforeAll(func() {
		tmpDir, tmpDirCleanup, err := test.NewSpace()
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		cleanup = tmpDirCleanup
		config := setup.PropertyClusterConfig(setup.NewDiscoveryFileWriter(tmpDir))
		closeNodes = startStreamCluster(config, test_trace.PreloadSchema, nil, nil)
		var addr string
		addr, httpAddr, closeLiaison = setup.LiaisonNodeWithHTTP(config)
		conn = connectTo(addr)
		base = timestamp.NowMilli().Truncate(time.Minute)
		spans := make([]streamSpan, 0, largeTraces)
		for i := range largeTraces {
			id := fmt.Sprintf("large-%05d", i)
			spans = append(spans, streamSpan{traceID: id, spanID: id, duration: int64(i), size: largeSpanBytes, at: base.Add(time.Duration(i) * time.Millisecond)})
		}
		writeStreamSpans(conn, spans)
		gomega.Eventually(func(innerGm gomega.Gomega) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			query := streamTraceQuery(base, "duration", largeTraces)
			query.ExcludeSpan = true
			resp, queryErr := tracev1.NewTraceServiceClient(conn).Query(ctx, query)
			innerGm.Expect(queryErr).NotTo(gomega.HaveOccurred())
			innerGm.Expect(resp.GetTraces()).To(gomega.HaveLen(largeTraces))
		}, time.Minute, time.Second).Should(gomega.Succeed())
	})

	ginkgo.AfterAll(func() {
		if conn != nil {
			gomega.Expect(conn.Close()).To(gomega.Succeed())
		}
		for _, closeFn := range append([]func(){closeLiaison}, closeNodes...) {
			if closeFn != nil {
				closeFn()
			}
		}
		if cleanup != nil {
			cleanup()
		}
	})

	ginkgo.It("delivers every trace in order", func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		result, err := trace_test_data.CollectStream(ctx, gomega.Default, conn, largeQuery())
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(result.Traces).To(gomega.HaveLen(largeTraces))
		for i, trace := range result.Traces {
			gomega.Expect(trace.GetTraceId()).To(gomega.Equal(fmt.Sprintf("large-%05d", i)))
		}
		gomega.Expect(result.Trailer.GetStats().GetNodesQueried()).To(gomega.Equal(uint32(2)))
	})

	ginkgo.It("delivers the first traces while the data nodes wait for a client that stopped reading", func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		start := data.ScanChunkCount()
		stream := openStream(ctx)
		gomega.Expect(settledChunks(start)).To(gomega.BeNumerically("<", largeTraces/largeChunkRows/2), "the scans must wait for the client")
		err, trailer := drain(stream)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(trailer).To(gomega.BeTrue())
	})

	ginkgo.It("stops the scans when the client cancels after the first chunk", func() {
		ctx, cancel := context.WithCancel(context.Background())
		start := data.ScanChunkCount()
		stream := openStream(ctx)
		cancel()
		err, trailer := drain(stream)
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.Canceled))
		gomega.Expect(trailer).To(gomega.BeFalse())
		gomega.Expect(settledChunks(start)).To(gomega.BeNumerically("<", largeTraces/largeChunkRows/2))
	})

	ginkgo.It("rejects a window over the admission limit before the header", func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		result, err := trace_test_data.CollectStream(ctx, gomega.Default, conn,
			&tracev1.StreamQueryRequest{Query: streamTraceQuery(base, "duration", 1_000_000)})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.InvalidArgument))
		gomega.Expect(result.Header).To(gomega.BeNil())
	})

	ginkgo.It("serves the same events through the gateway and stops when its client leaves", func() {
		openGateway := func(ctx context.Context) (*http.Response, *bufio.Reader) {
			body, err := protojson.Marshal(largeQuery())
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+httpAddr+streamQueryPath, bytes.NewReader(body))
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			response, err := http.DefaultClient.Do(request)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(response.StatusCode).To(gomega.Equal(http.StatusOK))
			return response, bufio.NewReader(response.Body)
		}
		readEvent := func(reader *bufio.Reader) (*tracev1.StreamQueryResponse, error) {
			line, err := reader.ReadBytes('\n')
			if err != nil {
				return nil, err
			}
			var envelope struct {
				Result json.RawMessage `json:"result"`
				Error  json.RawMessage `json:"error"`
			}
			gomega.Expect(json.Unmarshal(line, &envelope)).To(gomega.Succeed())
			gomega.Expect(envelope.Error).To(gomega.BeEmpty())
			event := &tracev1.StreamQueryResponse{}
			gomega.Expect(protojson.Unmarshal(envelope.Result, event)).To(gomega.Succeed())
			return event, nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		response, reader := openGateway(ctx)
		defer response.Body.Close()
		next := 0
		var trailer *modelv1.StreamTrailer
		for {
			event, err := readEvent(reader)
			if errors.Is(err, io.EOF) {
				break
			}
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			for _, trace := range event.GetChunk().GetTraces() {
				gomega.Expect(trace.GetTraceId()).To(gomega.Equal(fmt.Sprintf("large-%05d", next)))
				next++
			}
			trailer = event.GetTrailer()
		}
		gomega.Expect(next).To(gomega.Equal(largeTraces))
		gomega.Expect(trailer.GetStats().GetRows()).To(gomega.Equal(uint64(largeTraces)))

		start := data.ScanChunkCount()
		leaving, leave := context.WithCancel(ctx)
		defer leave()
		abandoned, abandonedReader := openGateway(leaving)
		defer abandoned.Body.Close()
		for range 2 {
			_, err := readEvent(abandonedReader)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
		}
		leave()
		gomega.Expect(settledChunks(start)).To(gomega.BeNumerically("<", largeTraces/largeChunkRows/2))
	})

	ginkgo.It("fails without a trailer when a data node leaves after the first chunk", func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		stream := openStream(ctx)
		closeNode := closeNodes[1]
		closeNodes[1] = nil
		closeNode()
		err, trailer := drain(stream)
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.Unavailable), "%v", err)
		gomega.Expect(trailer).To(gomega.BeFalse())
	})

	ginkgo.It("ends an open stream when the liaison stops", func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		var stream tracev1.TraceService_StreamQueryClient
		gomega.Eventually(func() error {
			// The liaison needs a moment to notice that the other data node left.
			probe, err := tracev1.NewTraceServiceClient(conn).StreamQuery(ctx, largeQuery())
			if err != nil {
				return err
			}
			for range 2 {
				if _, err = probe.Recv(); err != nil {
					return err
				}
			}
			stream = probe
			return nil
		}, flags.EventuallyTimeout, time.Second).Should(gomega.Succeed())
		stopLiaison := closeLiaison
		closeLiaison = nil
		start := time.Now()
		stopLiaison()
		gomega.Expect(time.Since(start)).To(gomega.BeNumerically("<", 30*time.Second))
		err, trailer := drain(stream)
		gomega.Expect(err).To(gomega.HaveOccurred())
		gomega.Expect(trailer).To(gomega.BeFalse())
	})
})
