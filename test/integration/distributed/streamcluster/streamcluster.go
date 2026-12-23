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

// Package streamcluster starts the cluster the distributed streamed query suites run their cases on.
package streamcluster

import (
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/onsi/gomega/gleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/apache/skywalking-banyandb/api/data"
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
)

// StartSuite starts the cluster of a suite. When the suite ends, it stops the cluster and checks for leaks.
func StartSuite() helpers.SharedContext {
	gomega.Expect(logger.Init(logger.Logging{Env: "dev", Level: flags.LogLevel})).To(gomega.Succeed())
	pool.EnableStackTracking(true)
	goods := gleak.Goroutines()
	ginkgo.DeferCleanup(func() {
		gomega.Eventually(gleak.Goroutines, flags.EventuallyTimeout).ShouldNot(gleak.HaveLeaked(goods))
		gomega.Eventually(pool.AllRefsCount, flags.EventuallyTimeout).Should(gmatcher.HaveZeroRef())
	})
	return start(false)
}

// start starts two data nodes and a liaison and writes the fixtures. With tinyChunks, the liaison asks the data nodes
// for chunks of one row or about 1 KiB, so every fixture takes many chunks per node.
func start(tinyChunks bool) helpers.SharedContext {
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
	// Registered before the fixtures, so a failed write still stops the cluster.
	ginkgo.DeferCleanup(func() {
		gomega.Expect(conn.Close()).To(gomega.Succeed())
		closeLiaison()
		closeDataNode0()
		closeDataNode1()
		tmpDirCleanup()
	})
	now := timestamp.NowMilli().Truncate(time.Minute)
	test_cases.Initialize(liaisonAddr, now)
	return helpers.SharedContext{Connection: conn, BaseTime: now}
}

// DescribeTinyChunks runs the cases register adds on a cluster of tiny chunks. shared is the context the cases read; it
// points at that cluster while they run.
func DescribeTinyChunks(text string, shared *helpers.SharedContext, register func()) bool {
	return ginkgo.Describe(text, ginkgo.Ordered, func() {
		var (
			saved       helpers.SharedContext
			startScans  int64
			startChunks int64
		)
		ginkgo.BeforeAll(func() {
			saved = *shared
			startScans, startChunks = data.ScanStartedCount(), data.ScanChunkCount()
			*shared = start(true)
		})
		ginkgo.AfterAll(func() {
			*shared = saved
			gomega.Expect(data.ScanChunkCount()-startChunks).To(gomega.BeNumerically(">", data.ScanStartedCount()-startScans),
				"tiny chunk caps did not split any node result into several chunks")
		})
		register()
	})
}
