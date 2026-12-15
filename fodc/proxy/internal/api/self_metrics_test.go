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
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/cluster"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/metrics"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/registry"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

var nativeLogMetricNames = []string{
	"banyandb_logging_native_log_written_total",
	"banyandb_logging_native_log_dropped_total",
	"banyandb_logging_native_log_buffer_bytes",
}

// selfMetricsServer is a test server whose own registry holds native log gauges.
func selfMetricsServer(t *testing.T) *Server {
	t.Helper()
	server := newTestServerOnly(t)
	server.SetSelfMetrics(newNativeLogSelfRegistry(t, 7, 0, 256))
	return server
}

func newNativeLogSelfRegistry(t *testing.T, writtenVal, droppedVal, bufferBytesVal float64) *prometheus.Registry {
	t.Helper()
	reg := prometheus.NewRegistry()
	specs := []struct {
		name string
		help string
		val  float64
	}{
		{name: nativeLogMetricNames[0], help: "written", val: writtenVal},
		{name: nativeLogMetricNames[1], help: "dropped", val: droppedVal},
		{name: nativeLogMetricNames[2], help: "buffer bytes", val: bufferBytesVal},
	}
	for _, spec := range specs {
		g := prometheus.NewGauge(prometheus.GaugeOpts{Name: spec.name, Help: spec.help})
		g.Set(spec.val)
		require.NoError(t, reg.Register(g))
	}
	return reg
}

type nativeLogAgentRequestSender struct {
	aggregator *metrics.Aggregator
	agentInfo  *registry.AgentInfo
}

func (s *nativeLogAgentRequestSender) RequestMetrics(agentID string, _, _ *time.Time) error {
	agentLabels := func() map[string]string {
		return map[string]string{
			"node_role": "ROLE_DATA",
			"pod_name":  "data-0",
		}
	}
	return s.aggregator.ProcessMetricsFromAgent(context.Background(), agentID, s.agentInfo, &fodcv1.StreamMetricsRequest{
		Metrics: []*fodcv1.Metric{
			{Name: "banyandb_stream_tst_total_written", Type: fodcv1.MetricType_METRIC_TYPE_COUNTER, Description: "total written", Labels: agentLabels(), Value: 100},
			{Name: nativeLogMetricNames[0], Type: fodcv1.MetricType_METRIC_TYPE_GAUGE, Description: "written", Labels: agentLabels(), Value: 42},
			{Name: nativeLogMetricNames[1], Type: fodcv1.MetricType_METRIC_TYPE_GAUGE, Description: "dropped", Labels: agentLabels(), Value: 1},
			{Name: nativeLogMetricNames[2], Type: fodcv1.MetricType_METRIC_TYPE_GAUGE, Description: "buffer bytes", Labels: agentLabels(), Value: 1024},
		},
	})
}

func newCollidingSelfAndAgentServer(t *testing.T) *Server {
	t.Helper()
	initTestLogger(t)
	testLogger := logger.GetLogger("test", "api")
	testRegistry := registry.NewAgentRegistry(testLogger, 5*time.Second, 10*time.Second, 100)
	t.Cleanup(testRegistry.Stop)

	agentID, err := testRegistry.RegisterAgent(context.Background(), registry.AgentIdentity{
		Role:           "ROLE_DATA",
		PodName:        "data-0",
		ContainerNames: []string{"banyandb"},
	})
	require.NoError(t, err)
	agentInfo, err := testRegistry.GetAgentByID(agentID)
	require.NoError(t, err)

	sender := &nativeLogAgentRequestSender{agentInfo: agentInfo}
	aggregator := metrics.NewAggregator(testRegistry, sender, testLogger)
	sender.aggregator = aggregator
	clusterMgr := cluster.NewManager(testRegistry, &mockClusterDataRequester{}, testLogger)

	server := NewServer(aggregator, clusterMgr, nil, testRegistry, nil, nil, nil, testLogger)
	server.SetSelfMetrics(newNativeLogSelfRegistry(t, 7, 0, 256))
	return server
}

func findMetricByLabel(family *dto.MetricFamily, labelName, labelVal string) *dto.Metric {
	for _, m := range family.GetMetric() {
		for _, lp := range m.GetLabel() {
			if lp.GetName() == labelName && lp.GetValue() == labelVal {
				return m
			}
		}
	}
	return nil
}

// TestHandleMetricsServesTheProxysOwnMetrics covers SetSelfMetrics: the
// proxy's own metrics, such as its native log counters, are served on the
// unfiltered scrape with proxy identity labels.
func TestHandleMetricsServesTheProxysOwnMetrics(t *testing.T) {
	server := selfMetricsServer(t)
	w := httptest.NewRecorder()
	server.handleMetrics(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	require.Equal(t, http.StatusOK, w.Code)
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, parseErr := parser.TextToMetricFamilies(strings.NewReader(w.Body.String()))
	require.NoError(t, parseErr)
	fam := families[nativeLogMetricNames[0]]
	require.NotNil(t, fam)
	proxySample := findMetricByLabel(fam, "node_role", "fodc-proxy")
	require.NotNil(t, proxySample)
	assert.Equal(t, 7.0, proxySample.GetGauge().GetValue())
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
// an agent and the proxy emit the same native-log metric names, /metrics emits
// a single # HELP / # TYPE block per family and keeps both series distinct.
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
		fam := families[name]
		require.NotNil(t, fam, "missing family %s", name)
		assert.NotNil(t, findMetricByLabel(fam, "node_role", "ROLE_DATA"), "missing agent sample for %s", name)
		assert.NotNil(t, findMetricByLabel(fam, "node_role", "fodc-proxy"), "missing proxy sample for %s", name)
	}

	for _, query := range []string{"?role=ROLE_DATA", "?pod_name=data-0"} {
		fw := httptest.NewRecorder()
		server.handleMetrics(fw, httptest.NewRequest(http.MethodGet, "/metrics"+query, nil))
		require.Equal(t, http.StatusOK, fw.Code)
		filteredBody := fw.Body.String()
		assert.Contains(t, filteredBody, `node_role="ROLE_DATA"`, "agent metrics should remain for %s", query)
		assert.NotContains(t, filteredBody, `node_role="fodc-proxy"`, "proxy self-metrics must not appear for %s", query)
	}
}
