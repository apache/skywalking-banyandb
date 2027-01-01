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

// Package trace_sidx_metrics checks, against a running standalone node, that the trace secondary
// index exports its metrics.
package trace_sidx_metrics_test

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	g "github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
	casestracedata "github.com/apache/skywalking-banyandb/test/cases/trace/data"
	integration_standalone "github.com/apache/skywalking-banyandb/test/integration/standalone"
)

const group = "test-trace-group"

func TestStandaloneTraceSidxMetrics(t *testing.T) {
	gomega.RegisterFailHandler(g.Fail)
	g.RunSpecs(t, "Standalone Trace Sidx Metrics Suite", g.Label(integration_standalone.Labels...))
}

// sidxTotal sums the named trace sidx metric over every series of the written group and reports whether one is exported.
func sidxTotal(url, name string) (total float64, exported bool) {
	resp, err := http.Get(url) //nolint:gosec,noctx // a local test endpoint
	if err != nil {
		return 0, false
	}
	defer resp.Body.Close()
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(resp.Body)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	for _, metric := range families["banyandb_trace_sidx_"+name].GetMetric() {
		labels := map[string]string{}
		for _, label := range metric.GetLabel() {
			labels[label.GetName()] = label.GetValue()
		}
		if labels["group"] != group {
			continue
		}
		gomega.Expect(labels).To(gomega.HaveKey("seg"))
		gomega.Expect(labels).To(gomega.HaveKey("shard"))
		gomega.Expect(labels).To(gomega.HaveKey("index"))
		if metric.GetGauge() != nil {
			total, exported = total+metric.GetGauge().GetValue(), true
		} else {
			total, exported = total+metric.GetCounter().GetValue(), true
		}
	}
	return total, exported
}

var _ = g.Describe("Trace secondary index metrics of a standalone node", func() {
	g.It("exports writes and flushed parts, and keeps the series at zero where nothing happened", func() {
		gomega.Expect(logger.Init(logger.Logging{Env: "dev", Level: flags.LogLevel})).To(gomega.Succeed())
		dataDir, release, err := test.NewSpace()
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		g.DeferCleanup(release)
		ports, err := test.AllocateFreePorts(6)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		addr, _, closeFn := setup.ClosableStandalone(nil, dataDir, ports[:5], "--trace-flush-timeout=1s",
			fmt.Sprintf("--observability-listener-addr=127.0.0.1:%d", ports[5]), "--observability-metrics-interval=1s")
		g.DeferCleanup(closeFn)
		conn, err := grpchelper.Conn(addr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		g.DeferCleanup(conn.Close)
		url := fmt.Sprintf("http://127.0.0.1:%d/metrics", ports[5])

		casestracedata.WriteToGroup(conn, "sw", group, "sw", time.Now().Add(-time.Minute).Truncate(time.Millisecond), time.Second)

		gomega.Eventually(func(gm gomega.Gomega) {
			written, exported := sidxTotal(url, "elements_written_total")
			gm.Expect(exported).To(gomega.BeTrue(), "the sidx of a written trace group exports its series")
			gm.Expect(written).To(gomega.BeNumerically(">", 0))
			failed, exported := sidxTotal(url, "write_failed_total")
			gm.Expect(exported).To(gomega.BeTrue(), "an index with no failures exports the failure counter at 0")
			gm.Expect(failed).To(gomega.BeZero())
			for _, name := range []string{"merge_failed_total", "merge_running", "active_queries", "queries_failed_total"} {
				value, ok := sidxTotal(url, name)
				gm.Expect(ok).To(gomega.BeTrue(), "%s is exported", name)
				gm.Expect(value).To(gomega.BeZero(), name)
			}
		}, flags.EventuallyTimeout, 200*time.Millisecond).Should(gomega.Succeed())

		gomega.Eventually(func(gm gomega.Gomega) {
			flushed, _ := sidxTotal(url, "flushed_parts_total")
			gm.Expect(flushed).To(gomega.BeNumerically(">", 0))
			files, _ := sidxTotal(url, "file_parts")
			gm.Expect(files).To(gomega.BeNumerically(">", 0), "a flushed sidx part is a file part")
		}, flags.EventuallyTimeout, 200*time.Millisecond).Should(gomega.Succeed())

		// A query ordered by an index rule reads the sidx of that rule.
		now := time.Now().Truncate(time.Millisecond)
		client := tracev1.NewTraceServiceClient(conn)
		gomega.Eventually(func(gm gomega.Gomega) {
			resp, queryErr := client.Query(context.Background(), &tracev1.QueryRequest{
				Groups:        []string{group},
				Name:          "sw",
				TimeRange:     &modelv1.TimeRange{Begin: timestamppb.New(now.Add(-time.Hour)), End: timestamppb.New(now.Add(time.Hour))},
				OrderBy:       &modelv1.QueryOrder{IndexRuleName: "duration", Sort: modelv1.Sort_SORT_DESC},
				TagProjection: []string{"trace_id"},
				Criteria: &modelv1.Criteria{Exp: &modelv1.Criteria_Condition{Condition: &modelv1.Condition{
					Name: "service_id", Op: modelv1.Condition_BINARY_OP_EQ,
					Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "webapp_service"}}},
				}}},
			})
			gm.Expect(queryErr).NotTo(gomega.HaveOccurred())
			gm.Expect(resp.GetTraces()).NotTo(gomega.BeEmpty())
			started, _ := sidxTotal(url, "queries_started_total")
			gm.Expect(started).To(gomega.BeNumerically(">", 0), "an ordered trace query is counted on the sidx it reads")
			finished, _ := sidxTotal(url, "queries_finished_total")
			gm.Expect(finished).To(gomega.Equal(started))
			seconds, _ := sidxTotal(url, "query_duration_seconds_total")
			gm.Expect(seconds).To(gomega.BeNumerically(">", 0))
			active, _ := sidxTotal(url, "active_queries")
			gm.Expect(active).To(gomega.BeZero())
		}, flags.EventuallyTimeout, 200*time.Millisecond).Should(gomega.Succeed())
	})
})
