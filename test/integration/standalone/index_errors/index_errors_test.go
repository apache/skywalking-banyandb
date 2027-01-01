// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package index_errors_test verifies that a standalone node exports the failures of its inverted index.
package index_errors_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	g "github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
	integration_standalone "github.com/apache/skywalking-banyandb/test/integration/standalone"
)

const (
	errorsMetric = "banyandb_stream_storage_inverted_index_total_errors"
	// These are exported by the native index at 0 as soon as it opens.
	mergeFailedMetric = "banyandb_stream_storage_native_merge_failed_total"
	pendingMetric     = "banyandb_stream_storage_native_persist_pending_generations"
)

func TestStandaloneIndexErrors(t *testing.T) {
	gomega.RegisterFailHandler(g.Fail)
	g.RunSpecs(t, "Standalone Index Errors Suite", g.Label(integration_standalone.Labels...))
}

// indexErrors sums the metric over the segments of group and reports whether it is exported.
func indexErrors(url, group string) (total float64, exported bool) {
	return metricTotal(url, errorsMetric, group)
}

// metricTotal sums the named metric over the segments of group.
func metricTotal(url, name, group string) (total float64, exported bool) {
	resp, err := http.Get(url) //nolint:gosec,noctx // a local test endpoint
	if err != nil {
		return 0, false
	}
	defer resp.Body.Close()
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(resp.Body)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	for _, metric := range families[name].GetMetric() {
		for _, label := range metric.GetLabel() {
			if label.GetName() == "group" && label.GetValue() == group {
				if metric.GetGauge() != nil {
					total, exported = total+metric.GetGauge().GetValue(), true
				} else {
					total, exported = total+metric.GetCounter().GetValue(), true
				}
			}
		}
	}
	return total, exported
}

func str(v string) *modelv1.TagValue {
	return &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: v}}}
}

func integer(v int64) *modelv1.TagValue {
	return &modelv1.TagValue{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: v}}}
}

// write stores one element of a new series and returns the status the client gets.
func write(conn *grpc.ClientConn, svc string, ts time.Time) string {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := streamv1.NewStreamServiceClient(conn).Write(ctx)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(stream.Send(&streamv1.WriteRequest{
		MessageId: uint64(ts.UnixNano()),
		Metadata:  &commonv1.Metadata{Group: "default", Name: "sw"},
		Element: &streamv1.ElementValue{
			ElementId: svc, Timestamp: timestamppb.New(ts),
			TagFamilies: []*modelv1.TagFamilyForWrite{
				{Tags: []*modelv1.TagValue{{Value: &modelv1.TagValue_BinaryData{BinaryData: []byte(svc)}}}},
				{Tags: []*modelv1.TagValue{str(svc), integer(0), str(svc), str("instance"), str("/endpoint"), integer(10), integer(1)}},
			},
		},
	})).To(gomega.Succeed())
	gomega.Expect(stream.CloseSend()).To(gomega.Succeed())
	status := ""
	for {
		resp, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			return status
		}
		gomega.Expect(recvErr).NotTo(gomega.HaveOccurred())
		status = resp.GetStatus()
	}
}

func hits(conn *grpc.ClientConn, svc string) int {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	now := time.Now().Truncate(time.Millisecond)
	resp, err := streamv1.NewStreamServiceClient(conn).Query(ctx, &streamv1.QueryRequest{
		Groups: []string{"default"}, Name: "sw", Limit: 10,
		TimeRange: &modelv1.TimeRange{Begin: timestamppb.New(now.Add(-time.Hour)), End: timestamppb.New(now.Add(time.Minute))},
		Criteria: &modelv1.Criteria{Exp: &modelv1.Criteria_Condition{Condition: &modelv1.Condition{
			Name: "service_id", Op: modelv1.Condition_BINARY_OP_EQ, Value: str(svc),
		}}},
		Projection: &modelv1.TagProjection{TagFamilies: []*modelv1.TagProjection_TagFamily{{Name: "searchable", Tags: []string{"service_id"}}}},
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	return len(resp.GetElements())
}

var _ = g.Describe("Inverted index errors of a standalone node", func() {
	g.It("counts a failed persist and the writes refused after it, while the writes are still acknowledged", func() {
		gomega.Expect(logger.Init(logger.Logging{Env: "dev", Level: flags.LogLevel})).To(gomega.Succeed())
		dataDir, release, err := test.NewSpace()
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		g.DeferCleanup(release)
		ports, err := test.AllocateFreePorts(6)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		addr, _, closeFn := setup.ClosableStandalone(nil, dataDir, ports[:5], "--stream-flush-timeout=1s",
			fmt.Sprintf("--observability-listener-addr=127.0.0.1:%d", ports[5]), "--observability-metrics-interval=1s")
		g.DeferCleanup(closeFn)
		conn, err := grpchelper.Conn(addr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		g.DeferCleanup(conn.Close)
		url := fmt.Sprintf("http://127.0.0.1:%d/metrics", ports[5])
		ts := time.Now().Add(-time.Minute).Truncate(time.Millisecond)

		gomega.Expect(write(conn, "healthy", ts)).To(gomega.Equal(modelv1.Status_STATUS_SUCCEED.String()))
		gomega.Eventually(func() int { return hits(conn, "healthy") }, flags.EventuallyTimeout, 200*time.Millisecond).Should(gomega.Equal(1))
		gomega.Eventually(func(gm gomega.Gomega) {
			total, exported := indexErrors(url, "default")
			gm.Expect(exported).To(gomega.BeTrue(), "a healthy index exports the series at 0")
			gm.Expect(total).To(gomega.BeZero())
			for _, name := range []string{mergeFailedMetric, pendingMetric, "banyandb_stream_tst_inverted_index_total_errors", "banyandb_stream_tst_native_merge_failed_total"} {
				_, ok := metricTotal(url, name, "default")
				gm.Expect(ok).To(gomega.BeTrue(), "%s is exported at 0 by a healthy index", name)
			}
			// The fault below must hit the next write, so this one has to be on disk first.
			pending, _ := metricTotal(url, pendingMetric, "default")
			gm.Expect(pending).To(gomega.BeZero(), "the healthy write is durable")
		}, flags.EventuallyTimeout, 200*time.Millisecond).Should(gomega.Succeed())

		// A plain file in place of the series index directory makes the next persist fail, as a disk fault would.
		dirs, err := filepath.Glob(filepath.Join(dataDir, "stream", "data", "default", "seg-*", "sidx"))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(dirs).NotTo(gomega.BeEmpty())
		for _, dir := range dirs {
			gomega.Expect(os.RemoveAll(dir)).To(gomega.Succeed())
			gomega.Expect(os.WriteFile(dir, nil, 0o600)).To(gomega.Succeed())
		}
		gomega.Expect(write(conn, "admitted-not-durable", ts)).To(gomega.Equal(modelv1.Status_STATUS_SUCCEED.String()))
		gomega.Eventually(func() float64 { total, _ := indexErrors(url, "default"); return total },
			flags.EventuallyTimeout, 200*time.Millisecond).Should(gomega.Equal(1.0))

		gomega.Expect(write(conn, "refused", ts)).To(gomega.Equal(modelv1.Status_STATUS_SUCCEED.String()), "the acknowledgement does not change")
		gomega.Eventually(func() float64 { total, _ := indexErrors(url, "default"); return total },
			flags.EventuallyTimeout, 200*time.Millisecond).Should(gomega.BeNumerically(">", 1), "every refused attempt counts")
		gomega.Consistently(func() int { return hits(conn, "refused") }, 3*time.Second, 500*time.Millisecond).Should(gomega.BeZero(),
			"the row was acknowledged but no query finds it: this is the loss the metric reports")
	})
})
