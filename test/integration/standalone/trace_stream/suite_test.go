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

// Package tracestream_test verifies the streamed trace query on a standalone server.
package tracestream_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/onsi/gomega/gleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/pool"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/gmatcher"
	"github.com/apache/skywalking-banyandb/pkg/test/helpers"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
	test_cases "github.com/apache/skywalking-banyandb/test/cases"
	casestrace "github.com/apache/skywalking-banyandb/test/cases/trace"
	integration_standalone "github.com/apache/skywalking-banyandb/test/integration/standalone"
)

func TestTraceStream(t *testing.T) {
	gomega.RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "Standalone Trace Stream Suite", ginkgo.Label(integration_standalone.Labels...))
}

var gatewayAddr string

var _ = ginkgo.BeforeSuite(func() {
	gomega.Expect(logger.Init(logger.Logging{Env: "dev", Level: flags.LogLevel})).To(gomega.Succeed())
	pool.EnableStackTracking(true)
	goods := gleak.Goroutines()
	path, pathCleanup, err := test.NewSpace()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	tmpDir, tmpDirCleanup, err := test.NewSpace()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ports, err := test.AllocateFreePorts(5)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	addr, httpAddr, closeServer := setup.ClosableStandalone(setup.PropertyClusterConfig(setup.NewDiscoveryFileWriter(tmpDir)), path, ports)
	conn, err := grpchelper.Conn(addr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	ginkgo.DeferCleanup(func() {
		gomega.Expect(conn.Close()).To(gomega.Succeed())
		closeServer()
		pathCleanup()
		tmpDirCleanup()
		gomega.Eventually(gleak.Goroutines, flags.EventuallyTimeout).ShouldNot(gleak.HaveLeaked(goods))
		gomega.Eventually(pool.AllRefsCount, flags.EventuallyTimeout).Should(gmatcher.HaveZeroRef())
	})
	gatewayAddr = httpAddr
	now := timestamp.NowMilli().Truncate(time.Minute)
	test_cases.Initialize(addr, now)
	// The trace cases register their unary table themselves, so it runs on this server as well.
	casestrace.SharedContext = helpers.SharedContext{Connection: conn, BaseTime: now}
})

var _ = casestrace.RegisterStreamTable("Streaming Traces (standalone)")

// gatewayEvent is one line of a streamed BydbQL response.
type gatewayEvent struct {
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
	Result struct {
		Header *struct {
			ResultType string `json:"resultType"`
			Header     struct {
				ShortCircuit bool `json:"shortCircuit"`
			} `json:"header"`
		} `json:"header"`
		TraceChunk *struct {
			Traces []struct {
				TraceID string `json:"traceId"`
			} `json:"traces"`
		} `json:"traceChunk"`
		Trailer *struct {
			Completion string `json:"completion"`
		} `json:"trailer"`
	} `json:"result"`
}

func postBydbQLStream(statement string, options map[string]any) (int, []gatewayEvent) {
	begin := casestrace.SharedContext.BaseTime
	body, err := json.Marshal(map[string]any{
		"query": map[string]any{"query": statement, "params": []any{
			map[string]any{"timestamp": begin.Format(time.RFC3339Nano)}, map[string]any{"timestamp": begin.Add(time.Hour).Format(time.RFC3339Nano)},
		}},
		"options": options,
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	target := url.URL{Scheme: "http", Host: gatewayAddr, Path: "/api/v1/bydbql/query/stream"}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(body))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	response, err := client.Do(request)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	defer response.Body.Close()
	var events []gatewayEvent
	for lines := json.NewDecoder(response.Body); ; {
		var event gatewayEvent
		err = lines.Decode(&event)
		if errors.Is(err, io.EOF) {
			return response.StatusCode, events
		}
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		events = append(events, event)
	}
}

var _ = ginkgo.Describe("Streamed BydbQL over the gateway", func() {
	const (
		statement = "SELECT () FROM TRACE sw IN test-trace-group TIME BETWEEN ? AND ? ORDER BY timestamp DESC"
		traceType = "STREAM_QUERY_RESULT_TYPE_TRACE"
	)
	ginkgo.It("returns a header, the traces and a trailer", func() {
		gomega.Eventually(func(innerGm gomega.Gomega) {
			code, events := postBydbQLStream(statement+" LIMIT 3", map[string]any{"maxChunkRows": 1})
			innerGm.Expect(code).To(gomega.Equal(http.StatusOK))
			innerGm.Expect(events).To(gomega.HaveLen(5), "a header, three chunks of one trace and a trailer")
			innerGm.Expect(events[0].Result.Header.ResultType).To(gomega.Equal(traceType))
			ids := map[string]struct{}{}
			for _, event := range events[1:4] {
				innerGm.Expect(event.Result.TraceChunk.Traces).To(gomega.HaveLen(1))
				ids[event.Result.TraceChunk.Traces[0].TraceID] = struct{}{}
			}
			innerGm.Expect(ids).To(gomega.HaveLen(3))
			innerGm.Expect(events[4].Result.Trailer.Completion).To(gomega.Equal("STREAM_COMPLETION_LIMIT_REACHED"))
		}, flags.EventuallyTimeout).Should(gomega.Succeed())
	})
	ginkgo.It("answers LIMIT 0 without a scan", func() {
		code, events := postBydbQLStream(statement+" LIMIT 0", nil)
		gomega.Expect(code).To(gomega.Equal(http.StatusOK))
		gomega.Expect(events).To(gomega.HaveLen(2))
		gomega.Expect(events[0].Result.Header.ResultType).To(gomega.Equal(traceType))
		gomega.Expect(events[0].Result.Header.Header.ShortCircuit).To(gomega.BeTrue())
		gomega.Expect(events[1].Result.Trailer.Completion).To(gomega.Equal("STREAM_COMPLETION_SHORT_CIRCUITED"))
	})
	ginkgo.It("refuses a type that cannot be streamed", func() {
		code, events := postBydbQLStream("SELECT * FROM MEASURE service_cpm_minute IN sw_metric TIME BETWEEN ? AND ?", nil)
		gomega.Expect(code).To(gomega.Equal(http.StatusNotImplemented))
		gomega.Expect(events).To(gomega.HaveLen(1))
		gomega.Expect(events[0].Error.Message).To(gomega.ContainSubstring("BydbQLService.Query"))
	})
})
