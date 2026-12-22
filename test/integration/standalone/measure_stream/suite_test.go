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

// Package measurestream_test verifies the streamed measure query on a standalone server.
package measurestream_test

import (
	"testing"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	casesmeasure "github.com/apache/skywalking-banyandb/test/cases/measure"
	integration_standalone "github.com/apache/skywalking-banyandb/test/integration/standalone"
	"github.com/apache/skywalking-banyandb/test/integration/standalone/streamserver"
)

func TestMeasureStream(t *testing.T) {
	gomega.RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "Standalone Measure Stream Suite", ginkgo.Label(integration_standalone.Labels...))
}

var _ = ginkgo.BeforeSuite(func() {
	var cleanup func()
	// The measure cases register their unary table themselves, so it runs on this server as well.
	casesmeasure.SharedContext, _, cleanup = streamserver.Start()
	ginkgo.DeferCleanup(cleanup)
})

var _ = casesmeasure.RegisterStreamTable("Streaming Measures (standalone)")
