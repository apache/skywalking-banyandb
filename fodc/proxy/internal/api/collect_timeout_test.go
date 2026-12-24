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

package api

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	fodcv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/fodc/v1"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/metrics"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/registry"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

// podSender answers for each pod after its delay; a pod without a delay never answers.
type podSender struct {
	aggregator *metrics.Aggregator
	registry   *registry.AgentRegistry
	delays     map[string]time.Duration
}

func (s *podSender) RequestMetrics(agentID string, _, _ *time.Time) error {
	info, err := s.registry.GetAgentByID(agentID)
	if err != nil {
		return err
	}
	pod := info.AgentIdentity.PodName
	if delay, ok := s.delays[pod]; ok {
		time.AfterFunc(delay, func() {
			_ = s.aggregator.ProcessMetricsFromAgent(context.Background(), agentID, info, &fodcv1.StreamMetricsRequest{
				Metrics: []*fodcv1.Metric{{Name: "up", Value: 1, Labels: map[string]string{"pod_name": pod}}},
			})
		})
	}
	return nil
}

func newPodServer(t *testing.T, delays map[string]time.Duration, pods ...string) (*Server, *registry.AgentRegistry) {
	t.Helper()
	initTestLogger(t)
	log := logger.GetLogger("test", "api")
	reg := registry.NewAgentRegistry(log, time.Hour, 2*time.Hour, 10)
	registerDataPods(t, reg, pods...)
	sender := &podSender{registry: reg, delays: delays}
	sender.aggregator = metrics.NewAggregator(reg, sender, log)
	return NewServer(sender.aggregator, nil, nil, reg, nil, nil, nil, log), reg
}

// Scrapes that arrive together share a round, and each gets its result within the write timeout given to Start.
func TestScrapesTogetherGetWhatAnsweredInTime(t *testing.T) {
	server, reg := newPodServer(t, map[string]time.Duration{"fast": 0}, "fast", "silent")
	defer reg.Stop()
	free, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := free.Addr().String()
	require.NoError(t, free.Close())
	require.NoError(t, server.Start(addr, time.Second, time.Second))
	defer func() { require.NoError(t, server.Stop()) }()
	require.Eventually(t, func() bool {
		conn, dialErr := net.Dial("tcp", addr)
		return dialErr == nil && conn.Close() == nil
	}, 5*time.Second, 10*time.Millisecond)

	const scrapes = 8
	got := make(chan string, scrapes)
	for range scrapes {
		//panicdiag:allow-rawgo test-only request driver; a panic here must fail the test loudly rather than be recovered and hidden
		go func() {
			resp, getErr := http.Get("http://" + addr + "/metrics")
			if getErr != nil {
				got <- getErr.Error()
				return
			}
			defer resp.Body.Close()
			body, readErr := io.ReadAll(resp.Body)
			got <- fmt.Sprint(resp.StatusCode, readErr, string(body))
		}()
	}
	for range scrapes {
		reply := <-got
		require.True(t, strings.HasPrefix(reply, "200 <nil>"), reply)
		require.Contains(t, reply, `pod_name="fast"`)
	}
}

func TestMetricsCollectionLeavesTimeToReply(t *testing.T) {
	const window = "/metrics-windows?start_time=2026-01-01T00:00:00Z&end_time=2026-01-01T01:00:00Z"
	for _, writeTimeout := range []time.Duration{0, 2 * time.Second, 10 * time.Second, time.Minute} {
		t.Run(writeTimeout.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				limit := writeTimeout
				if limit == 0 {
					limit = 10 * time.Second // no write timeout: collections take as long as with the default one
				}
				// The slow pod answers just before the collection ends.
				delays := map[string]time.Duration{"slow": limit * 3 / 4, "fast": limit / 20}
				server, reg := newPodServer(t, delays, "slow", "fast", "silent")
				defer reg.Stop()
				server.writeTimeout = writeTimeout
				ask := func(handler http.HandlerFunc, url string) *httptest.ResponseRecorder {
					w := httptest.NewRecorder()
					handler(w, httptest.NewRequest(http.MethodGet, url, nil))
					return w
				}
				get := func(handler http.HandlerFunc, url string) string {
					asked := time.Now()
					w := ask(handler, url)
					require.Equal(t, http.StatusOK, w.Code)
					require.LessOrEqual(t, time.Since(asked), limit*4/5)
					return w.Body.String()
				}

				body := get(server.handleMetricsWindows, window)
				require.Contains(t, body, "slow")
				require.Contains(t, body, "fast")

				// A request with another filter waits for the running round, and that wait counts too.
				getBehindSilent := func(after time.Duration) string {
					done := make(chan struct{})
					//panicdiag:allow-rawgo test-only request driver; a panic here must fail the test loudly rather than be recovered and hidden
					go func() {
						defer close(done)
						ask(server.handleMetricsWindows, window+"&pod_name=silent")
					}()
					time.Sleep(after)
					defer func() { <-done }()
					return get(server.handleMetrics, "/metrics?pod_name=fast")
				}
				require.Contains(t, getBehindSilent(limit/10), "fast")
				// With too little time left after the wait, the answer comes in time but without the pod.
				require.NotContains(t, getBehindSilent(limit/100), "fast")
			})
		})
	}
}
