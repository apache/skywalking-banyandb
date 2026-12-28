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

package streamstream_test

import (
	"bufio"
	"bytes"
	"cmp"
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
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/partition"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
	test_stream "github.com/apache/skywalking-banyandb/pkg/test/stream"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
	stream_test_data "github.com/apache/skywalking-banyandb/test/cases/stream/data"
)

const (
	streamGroupName = "default"
	streamModelName = "sw"
	largeElements   = 3000
	largeBodyBytes  = 8 << 10
	largeChunkRows  = 4
	// The "default" stream group in pkg/test/stream has replicas=1, so both data nodes
	// store every row and a full scan produces largeScanCopies*(largeElements/largeChunkRows) chunks.
	largeScanCopies = 2
	streamHTTPPath  = "/api/v1/stream/data/stream"
)

type streamTestRow struct {
	at         time.Time
	elemID     string
	traceID    string
	serviceID  string
	instanceID string
	duration   int64
	size       int
}

func findTwoShardServices() (string, string) {
	var s0, s1 string
	for i := 0; i < 100 && (s0 == "" || s1 == ""); i++ {
		cand := fmt.Sprintf("shard-svc-%d", i)
		ev := pbv1.EntityValues{
			pbv1.EntityStrValue(streamModelName),
			pbv1.EntityStrValue(cand),
			pbv1.EntityStrValue("inst-1"),
			{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: 1}}},
		}
		entity, err := ev.ToEntity()
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		shard, err := partition.ShardID(entity.Marshal(), 2)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		if shard == 0 && s0 == "" {
			s0 = cand
		} else if shard == 1 && s1 == "" {
			s1 = cand
		}
	}
	gomega.Expect(s0).NotTo(gomega.BeEmpty())
	gomega.Expect(s1).NotTo(gomega.BeEmpty())
	return s0, s1
}

func writeClusterStreamRows(conn *grpc.ClientConn, rows []streamTestRow) {
	gomega.Eventually(func(innerGm gomega.Gomega) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		client, err := streamv1.NewStreamServiceClient(conn).Write(ctx)
		innerGm.Expect(err).NotTo(gomega.HaveOccurred())
		spec := []*streamv1.TagFamilySpec{
			{Name: "data", TagNames: []string{"data_binary"}},
			{Name: "searchable", TagNames: []string{"trace_id", "state", "service_id", "service_instance_id", "duration"}},
		}
		sendErr := make(chan error, 1)
		go func() {
			for i, r := range rows {
				payload := append([]byte("el-"+r.elemID), make([]byte, r.size)...)
				svc := r.serviceID
				if svc == "" {
					svc = "svc-default"
				}
				traceID := r.traceID
				if traceID == "" {
					traceID = r.elemID
				}
				req := &streamv1.WriteRequest{
					MessageId: uint64(i + 1),
					Element: &streamv1.ElementValue{
						ElementId: r.elemID,
						Timestamp: timestamppb.New(r.at),
						TagFamilies: []*modelv1.TagFamilyForWrite{
							{Tags: []*modelv1.TagValue{{Value: &modelv1.TagValue_BinaryData{BinaryData: payload}}}},
							{Tags: []*modelv1.TagValue{
								{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: traceID}}},
								{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: 1}}},
								{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: svc}}},
								{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: cmp.Or(r.instanceID, "inst-1")}}},
								{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: r.duration}}},
							}},
						},
					},
				}
				if i == 0 {
					req.Metadata = &commonv1.Metadata{Group: streamGroupName, Name: streamModelName}
					req.TagFamilySpec = spec
				}
				if sendErrInner := client.Send(req); sendErrInner != nil {
					sendErr <- sendErrInner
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

func clusterStreamQuery(base time.Time, limit uint32) *streamv1.QueryRequest {
	return &streamv1.QueryRequest{
		Groups: []string{streamGroupName},
		Name:   streamModelName,
		Limit:  limit,
		TimeRange: &modelv1.TimeRange{
			Begin: timestamppb.New(base.Add(-time.Hour)),
			End:   timestamppb.New(base.Add(time.Hour)),
		},
		Projection: &modelv1.TagProjection{
			TagFamilies: []*modelv1.TagProjection_TagFamily{
				{Name: "searchable", Tags: []string{"trace_id", "duration"}},
				{Name: "data", Tags: []string{"data_binary"}},
			},
		},
		OrderBy: &modelv1.QueryOrder{IndexRuleName: "duration", Sort: modelv1.Sort_SORT_ASC},
	}
}

func connectStreamConn(addr string) *grpc.ClientConn {
	conn, err := grpchelper.Conn(addr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20)))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	return conn
}

func startDedicatedStreamCluster(config *setup.ClusterConfig, load func(context.Context, schema.Registry) error) []func() {
	closers := []func(){setup.DataNode(config), setup.DataNode(config)}
	setup.PreloadSchemaViaProperty(config, load)
	config.AddLoadedKinds(schema.KindStream)
	return closers
}

var _ = ginkgo.Describe("Streamed stream query of a large result", ginkgo.Ordered, func() {
	var (
		conn         *grpc.ClientConn
		base         time.Time
		httpAddr     string
		closeNodes   []func()
		closeLiaison func()
		cleanup      func()
	)

	largeQuery := func() *streamv1.StreamQueryRequest {
		return &streamv1.StreamQueryRequest{
			Query:   clusterStreamQuery(base, largeElements),
			Options: &modelv1.StreamOptions{MaxChunkRows: largeChunkRows},
		}
	}
	openStream := func(ctx context.Context) streamv1.StreamService_StreamQueryClient {
		stream, err := streamv1.NewStreamServiceClient(conn).StreamQuery(ctx, largeQuery())
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		event, err := stream.Recv()
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(event.GetHeader()).NotTo(gomega.BeNil())
		event, err = stream.Recv()
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(event.GetChunk().GetElements()).NotTo(gomega.BeEmpty())
		return stream
	}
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
	drain := func(stream streamv1.StreamService_StreamQueryClient) (error, bool) {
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
		closeNodes = startDedicatedStreamCluster(config, test_stream.PreloadSchema)
		var addr string
		addr, httpAddr, closeLiaison = setup.LiaisonNodeWithHTTP(config)
		conn = connectStreamConn(addr)
		base = timestamp.NowMilli().Truncate(time.Minute)
		svc0, svc1 := findTwoShardServices()
		rows := make([]streamTestRow, 0, largeElements)
		for i := range largeElements {
			svc := svc0
			if i%2 == 1 {
				svc = svc1
			}
			id := fmt.Sprintf("large-%05d", i)
			rows = append(rows, streamTestRow{
				elemID: id, traceID: id, serviceID: svc, duration: int64(i), size: largeBodyBytes, at: base.Add(time.Duration(i) * time.Millisecond),
			})
		}
		writeClusterStreamRows(conn, rows)
		gomega.Eventually(func(innerGm gomega.Gomega) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			// Only check row presence here; omitting data_binary avoids warming the gRPC
			// connection's BDP flow-control window with a 24 MiB unary response before streaming.
			query := clusterStreamQuery(base, largeElements)
			query.Projection = &modelv1.TagProjection{
				TagFamilies: []*modelv1.TagProjection_TagFamily{
					{Name: "searchable", Tags: []string{"trace_id", "duration"}},
				},
			}
			resp, queryErr := streamv1.NewStreamServiceClient(conn).Query(ctx, query)
			innerGm.Expect(queryErr).NotTo(gomega.HaveOccurred())
			innerGm.Expect(resp.GetElements()).To(gomega.HaveLen(largeElements))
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

	ginkgo.It("delivers every element in order with NodesQueried == 2", func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		result, err := stream_test_data.CollectStream(ctx, gomega.Default, conn, largeQuery())
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(result.Rows).To(gomega.HaveLen(largeElements))
		for i, el := range result.Rows {
			gomega.Expect(el.GetTagFamilies()[0].GetTags()[0].GetValue().GetStr().GetValue()).To(gomega.Equal(fmt.Sprintf("large-%05d", i)))
		}
		gomega.Expect(result.Trailer.GetStats().GetNodesQueried()).To(gomega.Equal(uint32(2)))
	})

	ginkgo.It("delivers the first elements while the data nodes wait for a client that stopped reading", func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		start := data.ScanChunkCount()
		stream := openStream(ctx)
		gomega.Expect(settledChunks(start)).To(gomega.BeNumerically("<", largeScanCopies*largeElements/largeChunkRows/2), "the scans must wait for the client")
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
		gomega.Expect(settledChunks(start)).To(gomega.BeNumerically("<", largeScanCopies*largeElements/largeChunkRows/2))
	})

	ginkgo.It("negotiates progress_interval_ms and accepts progress events", func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		req := largeQuery()
		req.Options = &modelv1.StreamOptions{MaxChunkRows: largeChunkRows, ProgressIntervalMs: 1}
		stream, err := streamv1.NewStreamServiceClient(conn).StreamQuery(ctx, req)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		headerEvent, err := stream.Recv()
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(headerEvent.GetHeader().GetEffectiveOptions().GetProgressIntervalMs()).To(gomega.Equal(uint32(1000)))
		rows := 0
		var trailer *modelv1.StreamTrailer
		for {
			ev, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}
			gomega.Expect(recvErr).NotTo(gomega.HaveOccurred())
			if p := ev.GetProgress(); p != nil {
				gomega.Expect(p.GetNodesTotal()).To(gomega.Equal(uint32(2)))
			}
			rows += len(ev.GetChunk().GetElements())
			if t := ev.GetTrailer(); t != nil {
				trailer = t
			}
		}
		gomega.Expect(rows).To(gomega.Equal(largeElements))
		gomega.Expect(trailer).NotTo(gomega.BeNil())
	})

	ginkgo.It("serves the same events through the gateway and stops when its client leaves", func() {
		openGateway := func(ctx context.Context) (*http.Response, *bufio.Reader) {
			body, err := protojson.Marshal(largeQuery())
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+httpAddr+streamHTTPPath, bytes.NewReader(body))
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			response, err := http.DefaultClient.Do(request)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(response.StatusCode).To(gomega.Equal(http.StatusOK))
			return response, bufio.NewReader(response.Body)
		}
		readEvent := func(reader *bufio.Reader) (*streamv1.StreamQueryResponse, error) {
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
			event := &streamv1.StreamQueryResponse{}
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
			for _, el := range event.GetChunk().GetElements() {
				gomega.Expect(el.GetTagFamilies()[0].GetTags()[0].GetValue().GetStr().GetValue()).To(gomega.Equal(fmt.Sprintf("large-%05d", next)))
				next++
			}
			if t := event.GetTrailer(); t != nil {
				trailer = t
			}
		}
		gomega.Expect(next).To(gomega.Equal(largeElements))
		gomega.Expect(trailer.GetStats().GetRows()).To(gomega.Equal(uint64(largeElements)))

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
		gomega.Expect(settledChunks(start)).To(gomega.BeNumerically("<", largeScanCopies*largeElements/largeChunkRows/2))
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
})
