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

	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
	test_trace "github.com/apache/skywalking-banyandb/pkg/test/trace"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
	trace_test_data "github.com/apache/skywalking-banyandb/test/cases/trace/data"
)

// The result is several times the query pool of every node, so a scan completes only when its batches follow what is left.
var _ = ginkgo.Describe("Streamed trace query with little memory", ginkgo.Ordered, func() {
	const (
		traces    = 4000
		spanBytes = 8 << 10
		// A query may hold an eighth of the pool of its node: 3 MiB on a data node and 2 MiB on the liaison.
		dataPool    = 24 << 20
		liaisonPool = 16 << 20
		clients     = 12
		oversized   = "oversized"
		// The first protectors of a node belong to other services.
		dataOtherProtectors    = 1
		liaisonOtherProtectors = 2
	)
	var (
		conn    *grpc.ClientConn
		base    time.Time
		closers []func()
	)
	scan := func(ctx context.Context) error {
		query := streamTraceQuery(base, traces)
		query.TimeRange.End = timestamppb.New(base.Add(traces * time.Millisecond))
		result, err := trace_test_data.CollectStream(ctx, gomega.Default, conn, &tracev1.StreamQueryRequest{Query: query})
		if err != nil {
			return err
		}
		if len(result.Traces) != traces || result.Trailer == nil {
			return fmt.Errorf("a successful stream has %d of %d traces", len(result.Traces), traces)
		}
		for i, trace := range result.Traces {
			if want := fmt.Sprintf("small-%05d", i); trace.GetTraceId() != want || len(trace.GetSpans()) != 1 || len(trace.GetSpans()[0].GetSpan()) < spanBytes {
				return fmt.Errorf("trace %d is %s with %d spans, want %s", i, trace.GetTraceId(), len(trace.GetSpans()), want)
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
		setup.PreloadSchemaViaProperty(config, test_trace.PreloadSchema)
		config.AddLoadedKinds(schema.KindTrace)
		protector.SetQueryPoolAfter(liaisonOtherProtectors, liaisonPool)
		addr, closeLiaison := setup.LiaisonNode(config)
		closers = append(closers, closeLiaison)
		conn = connectTo(addr)
		base = timestamp.NowMilli().Truncate(time.Minute)
		spans := make([]streamSpan, 0, traces)
		for i := range traces {
			id := fmt.Sprintf("small-%05d", i)
			spans = append(spans, streamSpan{traceID: id, spanID: id, duration: int64(i), size: spanBytes, at: base.Add(time.Duration(i) * time.Millisecond)})
		}
		writeStreamSpans(conn, spans)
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
		var group sync.WaitGroup
		for i := range clients {
			group.Go(func() {
				defer ginkgo.GinkgoRecover()
				for {
					errs[i] = scan(ctx)
					if status.Code(errs[i]) != codes.ResourceExhausted {
						return
					}
					// The other clients have the memory. This one tries again, as the status asks for.
					time.Sleep(100 * time.Millisecond)
				}
			})
		}
		group.Wait()
		for _, err := range errs {
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
		}
	})

	ginkgo.It("refuses a trace that does not fit, and nothing else", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		writeStreamSpans(conn, []streamSpan{{traceID: oversized, spanID: oversized, duration: traces, size: 3 << 20, at: base.Add(time.Minute)}})
		gomega.Eventually(func() codes.Code {
			_, err := trace_test_data.CollectStream(ctx, gomega.Default, conn, &tracev1.StreamQueryRequest{Query: streamTraceQuery(base, traces+1)})
			return status.Code(err)
		}, time.Minute, time.Second).Should(gomega.Equal(codes.ResourceExhausted))
		gomega.Expect(scan(ctx)).To(gomega.Succeed(), "a query without it still has room")
	})
})
