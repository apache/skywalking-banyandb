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
	"fmt"
	"sync"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
	test_stream "github.com/apache/skywalking-banyandb/pkg/test/stream"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
	stream_test_data "github.com/apache/skywalking-banyandb/test/cases/stream/data"
)

var _ = ginkgo.Describe("Streamed stream query with little memory", ginkgo.Ordered, func() {
	const (
		elements               = 4000
		bodyBytes              = 8 << 10
		dataPool               = 24 << 20
		liaisonPool            = 16 << 20
		clients                = 12
		dataOtherProtectors    = 1
		liaisonOtherProtectors = 2
	)
	var (
		conn    *grpc.ClientConn
		base    time.Time
		closers []func()
	)
	scan := func(ctx context.Context) error {
		query := clusterStreamQuery(base, elements)
		query.TimeRange.End = timestamppb.New(base.Add(elements * time.Millisecond))
		result, err := stream_test_data.CollectStream(ctx, gomega.Default, conn, &streamv1.StreamQueryRequest{Query: query})
		if err != nil {
			return err
		}
		if len(result.Rows) != elements || result.Trailer == nil {
			return fmt.Errorf("a successful stream has %d of %d elements", len(result.Rows), elements)
		}
		for i, el := range result.Rows {
			traceID := el.GetTagFamilies()[0].GetTags()[0].GetValue().GetStr().GetValue()
			binLen := len(el.GetTagFamilies()[1].GetTags()[0].GetValue().GetBinaryData())
			if want := fmt.Sprintf("small-%05d", i); traceID != want || binLen < bodyBytes {
				return fmt.Errorf("element %d is %s with %d bytes, want %s", i, traceID, binLen, want)
			}
		}
		return nil
	}

	ginkgo.BeforeAll(func() {
		tmpDir, tmpDirCleanup, err := test.NewSpace()
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		closers = append(closers, tmpDirCleanup)
		config := setup.PropertyClusterConfig(setup.NewDiscoveryFileWriter(tmpDir))
		for range 2 {
			protector.SetQueryPoolAfter(dataOtherProtectors, dataPool)
			closers = append(closers, setup.DataNode(config))
		}
		setup.PreloadSchemaViaProperty(config, test_stream.PreloadSchema)
		config.AddLoadedKinds(schema.KindStream)
		protector.SetQueryPoolAfter(liaisonOtherProtectors, liaisonPool)
		addr, closeLiaison := setup.LiaisonNode(config)
		closers = append(closers, closeLiaison)
		conn = connectStreamConn(addr)
		base = timestamp.NowMilli().Truncate(time.Minute)
		svc0, svc1 := findTwoShardServices()
		rows := make([]streamTestRow, 0, elements)
		for i := range elements {
			svc := svc0
			if i%2 == 1 {
				svc = svc1
			}
			id := fmt.Sprintf("small-%05d", i)
			rows = append(rows, streamTestRow{
				// Bucket into 16 contiguous instance series (~1 MiB per series block on each shard) so every block fits
				// below the 3 MiB per-query cap without forcing every sub-window to re-decode all series across the scan.
				elemID: id, traceID: id, serviceID: svc, instanceID: fmt.Sprintf("inst-%d", i/250),
				duration: int64(i), size: bodyBytes, at: base.Add(time.Duration(i) * time.Millisecond),
			})
		}
		writeClusterStreamRows(conn, rows)
		gomega.Eventually(func() error {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			return scan(ctx)
		}, time.Minute, time.Second).Should(gomega.Succeed())
	})

	ginkgo.AfterAll(func() {
		if conn != nil {
			gomega.Expect(conn.Close()).To(gomega.Succeed())
		}
		for i := len(closers) - 1; i >= 0; i-- {
			closers[i]()
		}
	})

	ginkgo.It("gives each of many clients the whole result or a clear refusal", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		errs := make([]error, clients)
		start := make(chan struct{})
		var group sync.WaitGroup
		for i := range clients {
			group.Go(func() {
				defer ginkgo.GinkgoRecover()
				<-start
				errs[i] = scan(ctx)
			})
		}
		close(start)
		group.Wait()
		refused := 0
		for _, err := range errs {
			if err != nil {
				gomega.Expect(status.Code(err)).To(gomega.Equal(codes.ResourceExhausted), "unexpected query failure: %v", err)
				refused++
			}
		}
		ginkgo.GinkgoWriter.Printf("concurrent queries: %d complete, %d capacity refusals\n", clients-refused, refused)

		// Retrying every refused client together sustains overload. Verify recovery
		// separately so leaked query reservations cannot hide behind valid refusals.
		gomega.Eventually(func() error {
			recoveryCtx, cancelRecovery := context.WithTimeout(context.Background(), time.Minute)
			defer cancelRecovery()
			return scan(recoveryCtx)
		}, time.Minute, time.Second).Should(gomega.Succeed(), "full scans must recover after the concurrent clients leave")
	})

	ginkgo.It("refuses an element that does not fit, and nothing else", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		svc0, _ := findTwoShardServices()
		writeClusterStreamRows(conn, []streamTestRow{{
			elemID: "oversized", traceID: "oversized", serviceID: svc0, duration: elements, size: 3 << 20, at: base.Add(time.Minute),
		}})
		gomega.Eventually(func() codes.Code {
			_, err := stream_test_data.CollectStream(ctx, gomega.Default, conn, &streamv1.StreamQueryRequest{Query: clusterStreamQuery(base, elements+1)})
			return status.Code(err)
		}, time.Minute, time.Second).Should(gomega.Equal(codes.ResourceExhausted))
		gomega.Expect(scan(ctx)).To(gomega.Succeed(), "a query without it still has room")
	})
})
