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

// Package measurestream_test verifies the streamed measure query on a cluster.
package measurestream_test

import (
	"context"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/onsi/gomega/gleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/data"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/dquery"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/pool"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/gmatcher"
	"github.com/apache/skywalking-banyandb/pkg/test/helpers"
	test_measure "github.com/apache/skywalking-banyandb/pkg/test/measure"
	test_property "github.com/apache/skywalking-banyandb/pkg/test/property"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
	test_stream "github.com/apache/skywalking-banyandb/pkg/test/stream"
	test_trace "github.com/apache/skywalking-banyandb/pkg/test/trace"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
	test_cases "github.com/apache/skywalking-banyandb/test/cases"
	casesmeasure "github.com/apache/skywalking-banyandb/test/cases/measure"
	measuredata "github.com/apache/skywalking-banyandb/test/cases/measure/data"
	integration_distributed "github.com/apache/skywalking-banyandb/test/integration/distributed"
)

func TestMeasureStream(t *testing.T) {
	gomega.RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "Distributed Measure Stream Suite", ginkgo.Label(integration_distributed.Labels...))
}

var goods []gleak.Goroutine

var _ = ginkgo.BeforeSuite(func() {
	gomega.Expect(logger.Init(logger.Logging{Env: "dev", Level: flags.LogLevel})).To(gomega.Succeed())
	pool.EnableStackTracking(true)
	goods = gleak.Goroutines()
	shared, closeCluster := startFixtureCluster(false)
	ginkgo.DeferCleanup(func() {
		closeCluster()
		gomega.Eventually(gleak.Goroutines, flags.EventuallyTimeout).ShouldNot(gleak.HaveLeaked(goods))
		gomega.Eventually(pool.AllRefsCount, flags.EventuallyTimeout).Should(gmatcher.HaveZeroRef())
	})
	// The measure cases register their unary table themselves, so it runs on this cluster as well.
	casesmeasure.SharedContext = shared
})

// startFixtureCluster starts two data nodes and a liaison and writes the fixtures. With tinyChunks, the liaison asks the
// data nodes for chunks of one row or about 1 KiB, so every fixture takes many chunks per node.
func startFixtureCluster(tinyChunks bool) (helpers.SharedContext, func()) {
	tmpDir, tmpDirCleanup, err := test.NewSpace()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	config := setup.PropertyClusterConfig(setup.NewDiscoveryFileWriter(tmpDir))
	closeDataNode0 := setup.DataNode(config)
	closeDataNode1 := setup.DataNode(config)
	setup.PreloadSchemaViaProperty(config, test_stream.PreloadSchema, test_measure.PreloadSchema, test_trace.PreloadSchema, test_property.PreloadSchema)
	config.AddLoadedKinds(schema.KindStream, schema.KindMeasure, schema.KindTrace)
	if tinyChunks {
		dquery.SetNextChunkLimits(1, 1, 1, 1<<10)
	}
	liaisonAddr, closeLiaison := setup.LiaisonNode(config)
	conn, err := grpchelper.Conn(liaisonAddr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	now := timestamp.NowMilli().Truncate(time.Minute)
	test_cases.Initialize(liaisonAddr, now)
	return helpers.SharedContext{Connection: conn, BaseTime: now}, func() {
		gomega.Expect(conn.Close()).To(gomega.Succeed())
		closeLiaison()
		closeDataNode0()
		closeDataNode1()
		tmpDirCleanup()
	}
}

var _ = casesmeasure.RegisterStreamTable("Streaming Measures (distributed)")

var _ = ginkgo.Describe("Streamed measure query nodes", func() {
	ginkgo.It("reports the data nodes it read from", func() {
		begin := casesmeasure.SharedContext.BaseTime.Add(-20 * time.Minute)
		streamed, err := measuredata.CollectStream(context.Background(), gomega.Default, casesmeasure.SharedContext.Connection,
			&measurev1.StreamQueryRequest{Query: &measurev1.QueryRequest{
				Name: "service_cpm_minute", Groups: []string{"sw_metric"},
				TagProjection:   &modelv1.TagProjection{TagFamilies: []*modelv1.TagProjection_TagFamily{{Name: "default", Tags: []string{"id"}}}},
				FieldProjection: &measurev1.QueryRequest_FieldProjection{Names: []string{"total"}},
				TimeRange:       &modelv1.TimeRange{Begin: timestamppb.New(begin), End: timestamppb.New(begin.Add(25 * time.Minute))},
			}})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(streamed.DataPoints).NotTo(gomega.BeEmpty())
		gomega.Expect(streamed.Trailer.GetStats().GetNodesQueried()).To(gomega.BeNumerically("==", 2))
	})
})

var _ = ginkgo.Describe("Streamed measure query over tiny scan chunks", ginkgo.Ordered, func() {
	var (
		saved        helpers.SharedContext
		closeCluster func()
		startScans   int64
		startChunks  int64
	)
	ginkgo.BeforeAll(func() {
		saved = casesmeasure.SharedContext
		startScans, startChunks = data.ScanStartedCount(), data.ScanChunkCount()
		casesmeasure.SharedContext, closeCluster = startFixtureCluster(true)
	})
	ginkgo.AfterAll(func() {
		casesmeasure.SharedContext = saved
		if closeCluster != nil {
			closeCluster()
		}
		gomega.Expect(data.ScanChunkCount()-startChunks).To(gomega.BeNumerically(">", data.ScanStartedCount()-startScans),
			"tiny chunk caps did not split any node result into several chunks")
	})

	casesmeasure.RegisterStreamTable("Streaming Measures (distributed, tiny chunks)")
})
