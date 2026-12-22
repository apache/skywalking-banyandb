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

// Package tracestream_test verifies the streamed trace query on a cluster.
package tracestream_test

import (
	"testing"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/onsi/gomega/gleak"

	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/pool"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/gmatcher"
	casestrace "github.com/apache/skywalking-banyandb/test/cases/trace"
	integration_distributed "github.com/apache/skywalking-banyandb/test/integration/distributed"
	"github.com/apache/skywalking-banyandb/test/integration/distributed/streamcluster"
)

func TestTraceStream(t *testing.T) {
	gomega.RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "Distributed Trace Stream Suite", ginkgo.Label(integration_distributed.Labels...))
}

var goods []gleak.Goroutine

var _ = ginkgo.BeforeSuite(func() {
	gomega.Expect(logger.Init(logger.Logging{Env: "dev", Level: flags.LogLevel})).To(gomega.Succeed())
	pool.EnableStackTracking(true)
	goods = gleak.Goroutines()
	shared, closeCluster := streamcluster.Start(false)
	ginkgo.DeferCleanup(func() {
		closeCluster()
		gomega.Eventually(gleak.Goroutines, flags.EventuallyTimeout).ShouldNot(gleak.HaveLeaked(goods))
		gomega.Eventually(pool.AllRefsCount, flags.EventuallyTimeout).Should(gmatcher.HaveZeroRef())
	})
	// The trace cases register their unary table themselves, so it runs on this cluster as well.
	casestrace.SharedContext = shared
})

var _ = casestrace.RegisterStreamTable("Streaming Traces (distributed)")

var _ = streamcluster.DescribeTinyChunks("Streamed trace query over tiny scan chunks", &casestrace.SharedContext, func() {
	casestrace.RegisterStreamTable("Streaming Traces (distributed, tiny chunks)")
})
