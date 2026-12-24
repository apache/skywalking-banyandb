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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fodcv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/fodc/v1"
	nativelog "github.com/apache/skywalking-banyandb/banyand/observability/logging"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/cluster"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/metrics"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/registry"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/meter"
	"github.com/apache/skywalking-banyandb/pkg/meter/prom"
)

var nativeLogMetricNames = []string{
	"banyandb_logging_native_log_written_total",
	"banyandb_logging_native_log_dropped_total",
	"banyandb_logging_native_log_buffer_bytes",
}

// selfMetricsServer is a test server whose own registry holds native log gauges
// constructed through Scope.ConstLabels and prom.NewProvider.
func selfMetricsServer(t *testing.T) *Server {
	t.Helper()
	server := newTestServerOnly(t)
	server.SetSelfMetrics(newNativeLogSelfRegistry(t))
	return server
}

func newNativeLogSelfRegistry(t *testing.T) *prometheus.Registry {
	t.Helper()
	reg := prometheus.NewRegistry()
	selfScope := nativelog.Scope.ConstLabels(meter.LabelPairs{
		"node_role": "fodc-proxy",
		"pod_name":  "proxy-0",
	})
	provider := prom.NewProvider(selfScope, reg)

	written := provider.Gauge("native_log_written_total")
	written.Set(7)

	dropped := provider.Gauge("native_log_dropped_total", "reason")
	dropped.Set(2, "queue_full")
	dropped.Set(1, "publish_failed")

	bufferBytes := provider.Gauge("native_log_buffer_bytes", "state")
	bufferBytes.Set(256, "queued")
	bufferBytes.Set(64, "in_flight")

	return reg
}

type nativeLogAgentRequestSender struct {
	aggregator *metrics.Aggregator
	agentReg   *registry.AgentRegistry
}

func (s *nativeLogAgentRequestSender) RequestMetrics(agentID string, _, _ *time.Time) error {
	agentInfo, err := s.agentReg.GetAgentByID(agentID)
	if err != nil {
		return err
	}
	podName := agentInfo.AgentIdentity.PodName
	var writtenVal, droppedQueueFull, droppedPublishFailed, queuedBytes, inFlightBytes float64
	switch podName {
	case "data-0":
		writtenVal = 42
		droppedQueueFull = 1
		droppedPublishFailed = 3
		queuedBytes = 1024
		inFlightBytes = 128
	case "data-1":
		writtenVal = 84
		droppedQueueFull = 5
		droppedPublishFailed = 0
		queuedBytes = 2048
		inFlightBytes = 512
	default:
		return nil
	}

	labels := func(extra ...string) map[string]string {
		m := map[string]string{
			"node_role": "ROLE_DATA",
			"pod_name":  podName,
		}
		for i := 0; i+1 < len(extra); i += 2 {
			m[extra[i]] = extra[i+1]
		}
		return m
	}

	request := &fodcv1.StreamMetricsRequest{
		Metrics: []*fodcv1.Metric{
			{Name: "banyandb_stream_tst_total_written", Type: fodcv1.MetricType_METRIC_TYPE_COUNTER, Description: "total written", Labels: labels(), Value: 100},
			{Name: nativeLogMetricNames[0], Type: fodcv1.MetricType_METRIC_TYPE_GAUGE, Description: "written", Labels: labels(), Value: writtenVal},
			{Name: nativeLogMetricNames[1], Type: fodcv1.MetricType_METRIC_TYPE_GAUGE, Description: "dropped", Labels: labels("reason", "queue_full"), Value: droppedQueueFull},
			{
				Name:        nativeLogMetricNames[1],
				Type:        fodcv1.MetricType_METRIC_TYPE_GAUGE,
				Description: "dropped",
				Labels:      labels("reason", "publish_failed"),
				Value:       droppedPublishFailed,
			},
			{Name: nativeLogMetricNames[2], Type: fodcv1.MetricType_METRIC_TYPE_GAUGE, Description: "buffer bytes", Labels: labels("state", "queued"), Value: queuedBytes},
			{Name: nativeLogMetricNames[2], Type: fodcv1.MetricType_METRIC_TYPE_GAUGE, Description: "buffer bytes", Labels: labels("state", "in_flight"), Value: inFlightBytes},
		},
	}
	return s.aggregator.ProcessMetricsFromAgent(context.Background(), agentID, agentInfo, request)
}

func registerDataPods(t *testing.T, reg *registry.AgentRegistry, pods ...string) {
	t.Helper()
	for _, pod := range pods {
		_, err := reg.RegisterAgent(context.Background(), registry.AgentIdentity{
			Role:           "ROLE_DATA",
			PodName:        pod,
			ContainerNames: []string{"banyandb"},
		})
		require.NoError(t, err)
	}
}

func newCollidingSelfAndAgentServer(t *testing.T) *Server {
	t.Helper()
	initTestLogger(t)
	testLogger := logger.GetLogger("test", "api")
	testRegistry := registry.NewAgentRegistry(testLogger, 5*time.Second, 10*time.Second, 100)
	t.Cleanup(testRegistry.Stop)

	registerDataPods(t, testRegistry, "data-0", "data-1")

	sender := &nativeLogAgentRequestSender{agentReg: testRegistry}
	aggregator := metrics.NewAggregator(testRegistry, sender, testLogger)
	sender.aggregator = aggregator
	clusterMgr := cluster.NewManager(testRegistry, &mockClusterDataRequester{}, testLogger)

	server := NewServer(aggregator, clusterMgr, nil, testRegistry, nil, nil, nil, testLogger)
	server.SetSelfMetrics(newNativeLogSelfRegistry(t))
	return server
}

func findMetricByLabels(family *dto.MetricFamily, want map[string]string) *dto.Metric {
	for _, m := range family.GetMetric() {
		got := make(map[string]string, len(m.GetLabel()))
		for _, lp := range m.GetLabel() {
			got[lp.GetName()] = lp.GetValue()
		}
		if len(got) != len(want) {
			continue
		}
		match := true
		for k, v := range want {
			if got[k] != v {
				match = false
				break
			}
		}
		if match {
			return m
		}
	}
	return nil
}

// TestHandleMetricsServesTheProxysOwnMetrics covers SetSelfMetrics: the
// proxy's own metrics, such as its native log counters, are served on the
// unfiltered scrape with proxy identity labels and intrinsic dimensions.
func TestHandleMetricsServesTheProxysOwnMetrics(t *testing.T) {
	server := selfMetricsServer(t)
	w := httptest.NewRecorder()
	server.handleMetrics(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	require.Equal(t, http.StatusOK, w.Code)
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, parseErr := parser.TextToMetricFamilies(strings.NewReader(w.Body.String()))
	require.NoError(t, parseErr)

	writtenFam := families[nativeLogMetricNames[0]]
	require.NotNil(t, writtenFam)
	require.Len(t, writtenFam.GetMetric(), 1)
	writtenSample := findMetricByLabels(writtenFam, map[string]string{
		"node_role": "fodc-proxy",
		"pod_name":  "proxy-0",
	})
	require.NotNil(t, writtenSample)
	assert.Equal(t, 7.0, writtenSample.GetGauge().GetValue())

	bufferFam := families[nativeLogMetricNames[2]]
	require.NotNil(t, bufferFam)
	require.Len(t, bufferFam.GetMetric(), 2)
	queuedSample := findMetricByLabels(bufferFam, map[string]string{
		"node_role": "fodc-proxy",
		"pod_name":  "proxy-0",
		"state":     "queued",
	})
	require.NotNil(t, queuedSample)
	assert.Equal(t, 256.0, queuedSample.GetGauge().GetValue())
}

// TestHandleMetricsLeavesOwnMetricsOutOfAFilteredScrape covers a scrape
// filtered by role or pod: the proxy's own metrics belong to neither, so they
// are not in it.
func TestHandleMetricsLeavesOwnMetricsOutOfAFilteredScrape(t *testing.T) {
	server := selfMetricsServer(t)
	for _, query := range []string{"?role=ROLE_DATA", "?pod_name=data-0"} {
		w := httptest.NewRecorder()
		server.handleMetrics(w, httptest.NewRequest(http.MethodGet, "/metrics"+query, nil))
		require.Equal(t, http.StatusOK, w.Code)
		assert.NotContains(t, w.Body.String(), nativeLogMetricNames[0], "a scrape filtered by %s", query)
	}
}

// TestHandleMetricsMergesCollidingAgentAndSelfMetrics verifies that when both
// multiple agents and the proxy emit the same native-log metric names, /metrics
// emits a single # HELP / # TYPE block per family and preserves every series,
// identity label, intrinsic label, and value.
func TestHandleMetricsMergesCollidingAgentAndSelfMetrics(t *testing.T) {
	server := newCollidingSelfAndAgentServer(t)

	w := httptest.NewRecorder()
	server.handleMetrics(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	require.Equal(t, http.StatusOK, w.Code)

	body := w.Body.String()
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, parseErr := parser.TextToMetricFamilies(strings.NewReader(body))
	require.NoError(t, parseErr)

	for _, name := range nativeLogMetricNames {
		assert.Equal(t, 1, strings.Count(body, "# TYPE "+name+" "), "expected single # TYPE line for %s", name)
		assert.Equal(t, 1, strings.Count(body, "# HELP "+name+" "), "expected single # HELP line for %s", name)
		require.NotNil(t, families[name], "missing family %s", name)
	}

	// written_total: 2 data nodes + 1 proxy = 3 samples.
	writtenExpectations := []struct {
		labels map[string]string
		val    float64
	}{
		{map[string]string{"node_role": "ROLE_DATA", "pod_name": "data-0"}, 42},
		{map[string]string{"node_role": "ROLE_DATA", "pod_name": "data-1"}, 84},
		{map[string]string{"node_role": "fodc-proxy", "pod_name": "proxy-0"}, 7},
	}
	writtenFam := families[nativeLogMetricNames[0]]
	require.Len(t, writtenFam.GetMetric(), len(writtenExpectations))
	for _, exp := range writtenExpectations {
		m := findMetricByLabels(writtenFam, exp.labels)
		require.NotNil(t, m, "missing written_total sample for %v", exp.labels)
		assert.Equal(t, exp.val, m.GetGauge().GetValue())
	}

	// dropped_total: 3 nodes x 2 reasons = 6 samples.
	droppedExpectations := []struct {
		labels map[string]string
		val    float64
	}{
		{map[string]string{"node_role": "ROLE_DATA", "pod_name": "data-0", "reason": "queue_full"}, 1},
		{map[string]string{"node_role": "ROLE_DATA", "pod_name": "data-0", "reason": "publish_failed"}, 3},
		{map[string]string{"node_role": "ROLE_DATA", "pod_name": "data-1", "reason": "queue_full"}, 5},
		{map[string]string{"node_role": "ROLE_DATA", "pod_name": "data-1", "reason": "publish_failed"}, 0},
		{map[string]string{"node_role": "fodc-proxy", "pod_name": "proxy-0", "reason": "queue_full"}, 2},
		{map[string]string{"node_role": "fodc-proxy", "pod_name": "proxy-0", "reason": "publish_failed"}, 1},
	}
	droppedFam := families[nativeLogMetricNames[1]]
	require.Len(t, droppedFam.GetMetric(), len(droppedExpectations))
	for _, exp := range droppedExpectations {
		m := findMetricByLabels(droppedFam, exp.labels)
		require.NotNil(t, m, "missing dropped_total sample for %v", exp.labels)
		assert.Equal(t, exp.val, m.GetGauge().GetValue())
	}

	// buffer_bytes: 3 nodes x 2 states = 6 samples.
	bufferExpectations := []struct {
		labels map[string]string
		val    float64
	}{
		{map[string]string{"node_role": "ROLE_DATA", "pod_name": "data-0", "state": "queued"}, 1024},
		{map[string]string{"node_role": "ROLE_DATA", "pod_name": "data-0", "state": "in_flight"}, 128},
		{map[string]string{"node_role": "ROLE_DATA", "pod_name": "data-1", "state": "queued"}, 2048},
		{map[string]string{"node_role": "ROLE_DATA", "pod_name": "data-1", "state": "in_flight"}, 512},
		{map[string]string{"node_role": "fodc-proxy", "pod_name": "proxy-0", "state": "queued"}, 256},
		{map[string]string{"node_role": "fodc-proxy", "pod_name": "proxy-0", "state": "in_flight"}, 64},
	}
	bufferFam := families[nativeLogMetricNames[2]]
	require.Len(t, bufferFam.GetMetric(), len(bufferExpectations))
	for _, exp := range bufferExpectations {
		m := findMetricByLabels(bufferFam, exp.labels)
		require.NotNil(t, m, "missing buffer_bytes sample for %v", exp.labels)
		assert.Equal(t, exp.val, m.GetGauge().GetValue())
	}

	for _, query := range []string{"?role=ROLE_DATA", "?pod_name=data-0", "?pod_name=data-1"} {
		fw := httptest.NewRecorder()
		server.handleMetrics(fw, httptest.NewRequest(http.MethodGet, "/metrics"+query, nil))
		require.Equal(t, http.StatusOK, fw.Code)
		filteredBody := fw.Body.String()
		assert.Contains(t, filteredBody, `node_role="ROLE_DATA"`, "agent metrics should remain for %s", query)
		assert.NotContains(t, filteredBody, `node_role="fodc-proxy"`, "proxy self-metrics must not appear for %s", query)
	}
}
