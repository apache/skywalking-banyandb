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
	"context"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
	test_stream "github.com/apache/skywalking-banyandb/pkg/test/stream"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
	stream_test_data "github.com/apache/skywalking-banyandb/test/cases/stream/data"
)

var _ = ginkgo.Describe("Distributed stream_deduplication_window", ginkgo.Ordered, func() {
	var (
		conn         *grpc.ClientConn
		base         time.Time
		closeNodes   []func()
		closeLiaison func()
		cleanup      func()
	)

	buildQuery := func(traceID string, sort modelv1.Sort, offset, limit uint32) *streamv1.QueryRequest {
		return &streamv1.QueryRequest{
			Groups: []string{streamGroupName},
			Name:   streamModelName,
			TimeRange: &modelv1.TimeRange{
				Begin: timestamppb.New(base.Add(-time.Minute)),
				End:   timestamppb.New(base.Add(time.Minute)),
			},
			OrderBy: &modelv1.QueryOrder{Sort: sort},
			Criteria: &modelv1.Criteria{
				Exp: &modelv1.Criteria_Condition{
					Condition: &modelv1.Condition{
						Name:  "trace_id",
						Op:    modelv1.Condition_BINARY_OP_EQ,
						Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: traceID}}},
					},
				},
			},
			Projection: &modelv1.TagProjection{
				TagFamilies: []*modelv1.TagProjection_TagFamily{
					{Name: "searchable", Tags: []string{"trace_id"}},
				},
			},
			Offset: offset,
			Limit:  limit,
		}
	}

	offsetsOf := func(rows []*streamv1.Element) []int64 {
		out := make([]int64, len(rows))
		for i, r := range rows {
			out[i] = r.GetTimestamp().AsTime().Sub(base).Milliseconds()
		}
		return out
	}

	ginkgo.BeforeAll(func() {
		tmpDir, tmpDirCleanup, err := test.NewSpace()
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		cleanup = tmpDirCleanup
		config := setup.PropertyClusterConfig(setup.NewDiscoveryFileWriter(tmpDir))
		closeNodes = startDedicatedStreamCluster(config, test_stream.PreloadSchema)
		var addr string
		addr, closeLiaison = setup.LiaisonNode(config)
		conn = connectStreamConn(addr)
		base = timestamp.NowMilli().Truncate(time.Minute)
		svc0, svc1 := findTwoShardServices()

		// Cross-node proof: svc0 (node 0) holds e-cross at 10ms & 55ms (distance 45ms == W);
		// svc1 (node 1) holds e-cross at 8ms. Global merge anchors at 8ms, so 55ms (55-8=47>45)
		// MUST survive — which would be lost if node 0 ran window dedup locally!
		writeClusterStreamRows(conn, []streamTestRow{
			{elemID: "e-cross", traceID: "cross", serviceID: svc1, duration: 1, size: 8, at: base.Add(8 * time.Millisecond)},
			{elemID: "e-cross", traceID: "cross", serviceID: svc0, duration: 2, size: 8, at: base.Add(10 * time.Millisecond)},
			{elemID: "e-cross", traceID: "cross", serviceID: svc0, duration: 3, size: 8, at: base.Add(55 * time.Millisecond)},
			// Same-ts across nodes + boundary + non-refreshing anchor for W=45ms:
			{elemID: "e-exp", traceID: "exp", serviceID: svc0, duration: 1, size: 8, at: base.Add(0)},
			{elemID: "e-exp", traceID: "exp", serviceID: svc1, duration: 2, size: 8, at: base.Add(20 * time.Millisecond)},
			{elemID: "e-exp", traceID: "exp", serviceID: svc0, duration: 3, size: 8, at: base.Add(45 * time.Millisecond)},
			{elemID: "e-exp", traceID: "exp", serviceID: svc1, duration: 4, size: 8, at: base.Add(46 * time.Millisecond)},
			// Same-timestamp cross-node duplicates for W=0:
			{elemID: "e-zero", traceID: "zero", serviceID: svc0, duration: 1, size: 8, at: base.Add(20 * time.Millisecond)},
			{elemID: "e-zero", traceID: "zero", serviceID: svc1, duration: 2, size: 8, at: base.Add(20 * time.Millisecond)},
			{elemID: "e-zero", traceID: "zero", serviceID: svc0, duration: 3, size: 8, at: base.Add(21 * time.Millisecond)},
		})
		// The rows reach each data node through its own part sync, so wait until every distinct
		// timestamp is visible. A zero window keeps them all, while the default exact dedup returns
		// one row per element as soon as any of its rows arrives.
		gomega.Eventually(func(innerGm gomega.Gomega) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			for traceID, offsets := range map[string][]int64{"cross": {8, 10, 55}, "exp": {0, 20, 45, 46}, "zero": {20, 21}} {
				res, qErr := stream_test_data.CollectStream(ctx, innerGm, conn, &streamv1.StreamQueryRequest{
					Query:   buildQuery(traceID, modelv1.Sort_SORT_ASC, 0, 10),
					Options: &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{}},
				})
				innerGm.Expect(qErr).NotTo(gomega.HaveOccurred())
				innerGm.Expect(offsetsOf(res.Rows)).To(gomega.Equal(offsets), traceID)
				innerGm.Expect(res.Trailer.GetStats().GetNodesQueried()).To(gomega.Equal(uint32(2)))
			}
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

	ginkgo.It("bypasses data-node dedup so global cross-node window dedup is exact in ASC and DESC", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		w45 := uint64((45 * time.Millisecond).Nanoseconds())

		// Default (nil window) uses QUERY_EQUIVALENT exact dedup.
		exact, err := stream_test_data.CollectStream(ctx, gomega.Default, conn, &streamv1.StreamQueryRequest{
			Query: buildQuery("cross", modelv1.Sort_SORT_ASC, 0, 10),
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(exact.Header.GetResultSemantics()).To(gomega.Equal(modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT))
		gomega.Expect(offsetsOf(exact.Rows)).To(gomega.Equal([]int64{8}))

		// W=45ms ASC keeps 8ms and 55ms (proving node 0 bypassed local dedup).
		asc, err := stream_test_data.CollectStream(ctx, gomega.Default, conn, &streamv1.StreamQueryRequest{
			Query:   buildQuery("cross", modelv1.Sort_SORT_ASC, 0, 10),
			Options: &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: w45}},
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(asc.Header.GetResultSemantics()).To(gomega.Equal(modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_STREAM_TIMESTAMP_WINDOW))
		gomega.Expect(asc.Header.GetEffectiveOptions().GetStreamDeduplicationWindow().GetMaxTimestampDistanceNs()).To(gomega.Equal(w45))
		gomega.Expect(offsetsOf(asc.Rows)).To(gomega.Equal([]int64{8, 55}))

		// W=45ms DESC anchors at 55ms, expires at 8ms (55-8=47>45).
		desc, err := stream_test_data.CollectStream(ctx, gomega.Default, conn, &streamv1.StreamQueryRequest{
			Query:   buildQuery("cross", modelv1.Sort_SORT_DESC, 0, 10),
			Options: &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: w45}},
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(offsetsOf(desc.Rows)).To(gomega.Equal([]int64{55, 8}))

		// Boundary & non-refreshing anchor + post-dedup offset/limit.
		expAll, err := stream_test_data.CollectStream(ctx, gomega.Default, conn, &streamv1.StreamQueryRequest{
			Query:   buildQuery("exp", modelv1.Sort_SORT_ASC, 0, 10),
			Options: &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: w45}},
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(offsetsOf(expAll.Rows)).To(gomega.Equal([]int64{0, 46}))

		expPage, err := stream_test_data.CollectStream(ctx, gomega.Default, conn, &streamv1.StreamQueryRequest{
			Query:   buildQuery("exp", modelv1.Sort_SORT_ASC, 1, 1),
			Options: &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: w45}},
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(offsetsOf(expPage.Rows)).To(gomega.Equal([]int64{46}))
	})

	ginkgo.It("supports W=0, tracing, and rejects index-order window queries", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		w0, err := stream_test_data.CollectStream(ctx, gomega.Default, conn, &streamv1.StreamQueryRequest{
			Query:   buildQuery("zero", modelv1.Sort_SORT_ASC, 0, 10),
			Options: &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: 0}},
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(offsetsOf(w0.Rows)).To(gomega.Equal([]int64{20, 21}))

		tracedReq := buildQuery("cross", modelv1.Sort_SORT_ASC, 0, 10)
		tracedReq.Trace = true
		w45 := uint64((45 * time.Millisecond).Nanoseconds())
		traced, err := stream_test_data.CollectStream(ctx, gomega.Default, conn, &streamv1.StreamQueryRequest{
			Query:   tracedReq,
			Options: &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: w45}},
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(traced.Trailer.GetTraceQueryResult().GetSpans()).NotTo(gomega.BeEmpty())
		gomega.Expect(offsetsOf(traced.Rows)).To(gomega.Equal([]int64{8, 55}))

		idxReq := buildQuery("cross", modelv1.Sort_SORT_ASC, 0, 10)
		idxReq.OrderBy = &modelv1.QueryOrder{IndexRuleName: "duration", Sort: modelv1.Sort_SORT_ASC}
		_, err = stream_test_data.CollectStream(ctx, gomega.Default, conn, &streamv1.StreamQueryRequest{
			Query:   idxReq,
			Options: &modelv1.StreamOptions{StreamDeduplicationWindow: &modelv1.StreamDeduplicationWindow{MaxTimestampDistanceNs: w45}},
		})
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.InvalidArgument))
	})
})
