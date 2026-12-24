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

// Package api provides functionality for the API server.
package api

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/encoding/protojson"

	fodcv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/fodc/v1"
	"github.com/apache/skywalking-banyandb/fodc/internal/pprofcapture"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/cluster"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/diagnostics"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/lifecycle"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/metrics"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/pressure"
	"github.com/apache/skywalking-banyandb/fodc/proxy/internal/registry"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

// lifecycleGroupMarshaler emits zero-value protobuf fields (replicas=0, close=false, empty
// stages, etc.) as explicit JSON keys instead of dropping them. The default encoding/json +
// protoc-gen-go combination would silence those fields via `omitempty`, leaving downstream
// consumers (SRE agent) unable to tell "field absent" from "value is zero".
var lifecycleGroupMarshaler = protojson.MarshalOptions{
	UseProtoNames:   true,
	EmitUnpopulated: true,
}

// ProfileFetcher streams one pressure profile's bytes from an agent, invoking onChunk per slice.
type ProfileFetcher interface {
	FetchPressureProfile(ctx context.Context, agentID string, fetch *fodcv1.FetchPressureProfile, onChunk func([]byte) error) error
}

// Server exposes REST and Prometheus-style endpoints for external consumption.
type Server struct {
	metricsAggregator          *metrics.Aggregator
	clusterStateCollector      *cluster.Manager
	lifecycleManager           *lifecycle.Manager
	crashDiagnosticsAggregator *diagnostics.Aggregator
	pressureAggregator         *pressure.Aggregator
	profileFetcher             ProfileFetcher
	registry                   *registry.AgentRegistry
	server                     *http.Server
	logger                     *logger.Logger
	// selfMetrics are the proxy's own instruments, such as its native log
	// counters, served after the metrics collected from the agents.
	selfMetrics prometheus.Gatherer
	startTime   time.Time
	// writeTimeout is the HTTP server's WriteTimeout; zero or less means none.
	writeTimeout time.Duration
}

// SetSelfMetrics serves the metrics g gathers on /metrics, after the metrics
// collected from the agents. Call it before Start.
func (s *Server) SetSelfMetrics(g prometheus.Gatherer) {
	s.selfMetrics = g
}

// NewServer creates a new Server instance.
func NewServer(
	metricsAggregator *metrics.Aggregator,
	clusterStateCollector *cluster.Manager,
	lifecycleManager *lifecycle.Manager,
	registry *registry.AgentRegistry,
	crashDiagnosticsAggregator *diagnostics.Aggregator,
	pressureAggregator *pressure.Aggregator,
	profileFetcher ProfileFetcher,
	logger *logger.Logger,
) *Server {
	return &Server{
		metricsAggregator:          metricsAggregator,
		clusterStateCollector:      clusterStateCollector,
		lifecycleManager:           lifecycleManager,
		crashDiagnosticsAggregator: crashDiagnosticsAggregator,
		pressureAggregator:         pressureAggregator,
		profileFetcher:             profileFetcher,
		registry:                   registry,
		logger:                     logger,
		startTime:                  time.Now(),
	}
}

// Start starts the HTTP server.
func (s *Server) Start(listenAddr string, readTimeout, writeTimeout time.Duration) error {
	s.writeTimeout = writeTimeout
	mux := http.NewServeMux()

	mux.HandleFunc("/metrics", s.handleMetrics)
	mux.HandleFunc("/metrics-windows", s.handleMetricsWindows)
	mux.HandleFunc("/health", s.handleHealth)
	mux.HandleFunc("/cluster/topology", s.handleClusterTopology)
	mux.HandleFunc("/cluster/lifecycle", s.handleClusterLifecycle)
	mux.HandleFunc("/diagnostics", s.handleDiagnostics)
	mux.HandleFunc("/pressure-profiles", s.handlePressureProfiles)
	mux.HandleFunc("/pressure-profiles/{pod_name}/{profile_id}/{type}", s.handlePressureProfileDownload)

	s.server = &http.Server{
		Addr:         listenAddr,
		Handler:      mux,
		ReadTimeout:  readTimeout,
		WriteTimeout: writeTimeout,
	}

	s.logger.Info().Str("addr", listenAddr).Msg("Starting HTTP API server")

	go func() {
		if serveErr := s.server.ListenAndServe(); serveErr != nil && serveErr != http.ErrServerClosed {
			s.logger.Error().Err(serveErr).Msg("HTTP server error")
		}
	}()

	return nil
}

// Stop gracefully stops the HTTP server.
func (s *Server) Stop() error {
	if s.server == nil {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	return s.server.Shutdown(ctx)
}

// collectTimeout bounds a metrics collection, queueing included, and keeps a fifth of the write timeout for the reply.
func (s *Server) collectTimeout() time.Duration {
	if s.writeTimeout <= 0 {
		return metrics.DefaultCollectionTimeout
	}
	return s.writeTimeout - s.writeTimeout/5
}

// handleMetrics handles GET /metrics endpoint.
func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	filter := &metrics.Filter{
		Role:    r.URL.Query().Get("role"),
		PodName: r.URL.Query().Get("pod_name"),
	}

	ctx, cancel := context.WithTimeout(r.Context(), s.collectTimeout())
	defer cancel()
	aggregatedMetrics, collectErr := s.metricsAggregator.GetLatestMetrics(ctx, filter)
	if collectErr != nil {
		s.logger.Error().Err(collectErr).Msg("Failed to collect metrics")
		http.Error(w, "Failed to collect metrics", http.StatusInternalServerError)
		return
	}

	if filter.Role != "" || filter.PodName != "" {
		filteredMetrics := make([]*metrics.AggregatedMetric, 0)
		for _, metric := range aggregatedMetrics {
			if filter.Role != "" && metric.Labels["node_role"] != filter.Role {
				continue
			}
			if filter.PodName != "" {
				addressMatch := metric.Labels["pod_name"] == filter.PodName
				if !addressMatch {
					continue
				}
			}
			filteredMetrics = append(filteredMetrics, metric)
		}
		aggregatedMetrics = filteredMetrics
	} else {
		// Schema consistency is a cluster-wide, per-group verdict, not a node-scoped
		// metric, so it only rides on the unfiltered scrape Grafana uses.
		// aggregatedMetrics may be shared with a concurrent scrape; it comes back with
		// cap == len so this append always reallocates instead of writing into it.
		aggregatedMetrics = append(aggregatedMetrics, s.schemaConsistencyMetrics()...)
		aggregatedMetrics = append(aggregatedMetrics, s.selfAggregatedMetrics()...)
	}

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	bw := bufio.NewWriterSize(w, prometheusWriteBufferSize)
	if writeErr := s.writePrometheusText(bw, aggregatedMetrics); writeErr != nil {
		// The status line is already out; a mid-body failure means the scraper went
		// away, which it observes as a truncated response.
		s.logger.Debug().Err(writeErr).Msg("Failed to stream metrics response")
	}
}

// selfAggregatedMetrics gathers the proxy's own Prometheus metrics and converts them
// into AggregatedMetric entries preserving their gathered labels so writePrometheusText
// can merge them with agent metrics under a single family header.
func (s *Server) selfAggregatedMetrics() []*metrics.AggregatedMetric {
	if s.selfMetrics == nil {
		return nil
	}
	families, gatherErr := s.selfMetrics.Gather()
	if gatherErr != nil {
		if s.logger != nil {
			s.logger.Warn().Err(gatherErr).Msg("Failed to gather proxy self metrics")
		}
		return nil
	}
	now := time.Now()
	out := make([]*metrics.AggregatedMetric, 0, len(families))
	for _, family := range families {
		out = append(out, familyToAggregatedMetrics(family, now)...)
	}
	return out
}

func familyToAggregatedMetrics(family *dto.MetricFamily, now time.Time) []*metrics.AggregatedMetric {
	if family == nil {
		return nil
	}
	name := family.GetName()
	help := family.GetHelp()
	metricType := dtoMetricTypeToString(family.GetType())
	var out []*metrics.AggregatedMetric

	for _, metric := range family.GetMetric() {
		baseLabels := gatheredMetricLabels(metric.GetLabel())
		switch family.GetType() {
		case dto.MetricType_COUNTER:
			out = append(out, &metrics.AggregatedMetric{
				Name:        name,
				Type:        metricType,
				Description: help,
				Labels:      baseLabels,
				Value:       metric.GetCounter().GetValue(),
				Timestamp:   now,
			})
		case dto.MetricType_GAUGE:
			out = append(out, &metrics.AggregatedMetric{
				Name:        name,
				Type:        metricType,
				Description: help,
				Labels:      baseLabels,
				Value:       metric.GetGauge().GetValue(),
				Timestamp:   now,
			})
		case dto.MetricType_UNTYPED:
			out = append(out, &metrics.AggregatedMetric{
				Name:        name,
				Type:        metricType,
				Description: help,
				Labels:      baseLabels,
				Value:       metric.GetUntyped().GetValue(),
				Timestamp:   now,
			})
		case dto.MetricType_HISTOGRAM, dto.MetricType_GAUGE_HISTOGRAM:
			hist := metric.GetHistogram()
			hasInf := false
			for _, bucket := range hist.GetBucket() {
				if math.IsInf(bucket.GetUpperBound(), 1) {
					hasInf = true
				}
				bucketLabels := maps.Clone(baseLabels)
				bucketLabels["le"] = strconv.FormatFloat(bucket.GetUpperBound(), 'g', -1, 64)
				out = append(out, &metrics.AggregatedMetric{
					Name:        name + "_bucket",
					Type:        metricType,
					Description: help,
					Labels:      bucketLabels,
					Value:       float64(bucket.GetCumulativeCount()),
					Timestamp:   now,
				})
			}
			if !hasInf {
				infLabels := maps.Clone(baseLabels)
				infLabels["le"] = "+Inf"
				out = append(out, &metrics.AggregatedMetric{
					Name:        name + "_bucket",
					Type:        metricType,
					Description: help,
					Labels:      infLabels,
					Value:       float64(hist.GetSampleCount()),
					Timestamp:   now,
				})
			}
			out = append(out,
				&metrics.AggregatedMetric{
					Name:        name + "_sum",
					Type:        metricType,
					Description: help,
					Labels:      maps.Clone(baseLabels),
					Value:       hist.GetSampleSum(),
					Timestamp:   now,
				},
				&metrics.AggregatedMetric{
					Name:        name + "_count",
					Type:        metricType,
					Description: help,
					Labels:      baseLabels,
					Value:       float64(hist.GetSampleCount()),
					Timestamp:   now,
				},
			)
		case dto.MetricType_SUMMARY:
			summary := metric.GetSummary()
			for _, quantile := range summary.GetQuantile() {
				qLabels := maps.Clone(baseLabels)
				qLabels["quantile"] = strconv.FormatFloat(quantile.GetQuantile(), 'g', -1, 64)
				out = append(out, &metrics.AggregatedMetric{
					Name:        name,
					Type:        metricType,
					Description: help,
					Labels:      qLabels,
					Value:       quantile.GetValue(),
					Timestamp:   now,
				})
			}
			out = append(out,
				&metrics.AggregatedMetric{
					Name:        name + "_sum",
					Type:        metricType,
					Description: help,
					Labels:      maps.Clone(baseLabels),
					Value:       summary.GetSampleSum(),
					Timestamp:   now,
				},
				&metrics.AggregatedMetric{
					Name:        name + "_count",
					Type:        metricType,
					Description: help,
					Labels:      baseLabels,
					Value:       float64(summary.GetSampleCount()),
					Timestamp:   now,
				},
			)
		}
	}
	return out
}

func gatheredMetricLabels(pairs []*dto.LabelPair) map[string]string {
	labels := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		labels[pair.GetName()] = pair.GetValue()
	}
	return labels
}

func dtoMetricTypeToString(mt dto.MetricType) string {
	switch mt {
	case dto.MetricType_COUNTER:
		return "counter"
	case dto.MetricType_GAUGE:
		return "gauge"
	case dto.MetricType_SUMMARY:
		return "summary"
	case dto.MetricType_HISTOGRAM, dto.MetricType_GAUGE_HISTOGRAM:
		// The Prometheus text format renders gauge histograms as histograms.
		return "histogram"
	case dto.MetricType_UNTYPED:
		return "untyped"
	default:
		return ""
	}
}

// schemaConsistencyMetrics turns the cached per-group schema consistency verdict
// into gauge series for the /metrics scrape so Grafana can chart it. The value is
// the ConsistencyStatus enum: 1=CONSISTENT, 2=INCONSISTENT, 3=UNKNOWN. It is
// empty until a lifecycle collection has run.
func (s *Server) schemaConsistencyMetrics() []*metrics.AggregatedMetric {
	if s.lifecycleManager == nil {
		return nil
	}
	snapshot := s.lifecycleManager.SchemaConsistencySnapshot()
	if len(snapshot) == 0 {
		return nil
	}
	now := time.Now()
	out := make([]*metrics.AggregatedMetric, 0, len(snapshot))
	for group, status := range snapshot {
		out = append(out, &metrics.AggregatedMetric{
			Name:        "banyandb_fodc_schema_consistency_status",
			Type:        "gauge",
			Description: "Schema consistency verdict per group (1=CONSISTENT, 2=INCONSISTENT, 3=UNKNOWN).",
			Labels:      map[string]string{"group": group},
			Value:       float64(status),
			Timestamp:   now,
		})
	}
	return out
}

// handleMetricsWindows handles GET /metrics-windows endpoint.
func (s *Server) handleMetricsWindows(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var startTime, endTime time.Time
	var parseErr error

	startTimeStr := r.URL.Query().Get("start_time")
	if startTimeStr != "" {
		startTime, parseErr = time.Parse(time.RFC3339, startTimeStr)
		if parseErr != nil {
			http.Error(w, fmt.Sprintf("Invalid start_time format: %v", parseErr), http.StatusBadRequest)
			return
		}
	}

	endTimeStr := r.URL.Query().Get("end_time")
	if endTimeStr != "" {
		endTime, parseErr = time.Parse(time.RFC3339, endTimeStr)
		if parseErr != nil {
			http.Error(w, fmt.Sprintf("Invalid end_time format: %v", parseErr), http.StatusBadRequest)
			return
		}
	}

	filter := &metrics.Filter{
		Role:    r.URL.Query().Get("role"),
		PodName: r.URL.Query().Get("pod_name"),
	}

	ctx, cancel := context.WithTimeout(r.Context(), s.collectTimeout())
	defer cancel()
	var aggregatedMetrics []*metrics.AggregatedMetric
	var collectErr error

	if startTimeStr != "" && endTimeStr != "" {
		aggregatedMetrics, collectErr = s.metricsAggregator.GetMetricsWindow(ctx, startTime, endTime, filter)
	} else {
		aggregatedMetrics, collectErr = s.metricsAggregator.GetLatestMetrics(ctx, filter)
	}

	if collectErr != nil {
		s.logger.Error().Err(collectErr).Msg("Failed to collect metrics")
		http.Error(w, "Failed to collect metrics", http.StatusInternalServerError)
		return
	}

	if filter.Role != "" || filter.PodName != "" {
		filteredMetrics := make([]*metrics.AggregatedMetric, 0)
		for _, metric := range aggregatedMetrics {
			if filter.Role != "" && metric.Labels["node_role"] != filter.Role {
				continue
			}
			if filter.PodName != "" {
				addressMatch := metric.Labels["pod_name"] == filter.PodName
				if !addressMatch {
					continue
				}
			}
			filteredMetrics = append(filteredMetrics, metric)
		}
		aggregatedMetrics = filteredMetrics
	}

	response := s.formatMetricsWindowJSON(aggregatedMetrics)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if encodeErr := json.NewEncoder(w).Encode(response); encodeErr != nil {
		s.logger.Error().Err(encodeErr).Msg("Failed to encode JSON response")
	}
}

// handleHealth handles GET /health endpoint.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	agents := s.registry.ListAgents()
	agentsOnline := 0
	for _, agentInfo := range agents {
		if agentInfo.Status == registry.AgentStatusOnline {
			agentsOnline++
		}
	}

	response := map[string]interface{}{
		"status":         "healthy",
		"agents_online":  agentsOnline,
		"agents_total":   len(agents),
		"uptime_seconds": int(time.Since(s.startTime).Seconds()),
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if encodeErr := json.NewEncoder(w).Encode(response); encodeErr != nil {
		s.logger.Error().Err(encodeErr).Msg("Failed to encode JSON response")
	}
}

// formatPrometheusText formats aggregated metrics as Prometheus text format.
//
// Metrics with a known Type (non-empty) are emitted using the real type. Metrics with
// Type=="" (pre-upgrade agents) fall back to the legacy suffix-heuristic path so behavior
// is unchanged for those metrics.
//
// The text is streamed to w and never materialized as a whole: grouping works on
// pointer slices and every line is rendered into one reusable buffer, so a scrape
// costs a few MB of allocation instead of ~12x its output size.
func (s *Server) writePrometheusText(w io.Writer, aggregatedMetrics []*metrics.AggregatedMetric) error {
	if len(aggregatedMetrics) == 0 {
		return nil
	}
	bw, ok := w.(*bufio.Writer)
	if !ok {
		bw = bufio.NewWriterSize(w, prometheusWriteBufferSize)
	}

	// Partition into typed (type known from agent) and untyped (legacy/unknown).
	var typed []*metrics.AggregatedMetric
	var untyped []*metrics.AggregatedMetric
	for _, m := range aggregatedMetrics {
		if m.Type != "" {
			typed = append(typed, m)
		} else {
			untyped = append(untyped, m)
		}
	}

	var lw metricLineWriter
	remainingUntyped := writeTypedFamilies(bw, &lw, typed, untyped)
	writeUntypedFamilies(bw, &lw, remainingUntyped)
	return bw.Flush()
}

// prometheusWriteBufferSize is the response buffer for /metrics; 64KB keeps syscalls
// per 9MB scrape in the low hundreds without pinning a large buffer per request.
const prometheusWriteBufferSize = 64 << 10

// writeFamilyHeader emits the "# HELP" (when a description exists) and "# TYPE" lines
// that open one metric family.
func writeFamilyHeader(w *bufio.Writer, name, description, metricType string) {
	if description != "" {
		_, _ = w.WriteString("# HELP ")
		_, _ = w.WriteString(name)
		_ = w.WriteByte(' ')
		_, _ = w.WriteString(description)
		_ = w.WriteByte('\n')
	}
	_, _ = w.WriteString("# TYPE ")
	_, _ = w.WriteString(name)
	_ = w.WriteByte(' ')
	_, _ = w.WriteString(metricType)
	_ = w.WriteByte('\n')
}

// writeTypedFamilies groups typed metrics by family base and emits one "# TYPE" line per
// family using the real type. The family base for histogram/summary component series
// (_bucket/_sum/_count) is the name with the suffix stripped; bare summary quantile series
// and all counter/gauge/untyped series use the name as-is. Untyped metrics whose base
// collides with a typed family are absorbed under the authoritative typed line — this
// prevents a mixed-version rollout from emitting two conflicting "# TYPE" lines for one
// name. The untyped metrics with no typed-family collision are returned for the legacy path.
func writeTypedFamilies(w *bufio.Writer, lw *metricLineWriter, typed, untyped []*metrics.AggregatedMetric) []*metrics.AggregatedMetric {
	typedFamilyOrder := make([]string, 0, 256)
	typedFamilies := make(map[string]*metricGroup, 256) // base → group
	for _, m := range typed {
		base := typedFamilyBase(m.Name, m.Type)
		grp, exists := typedFamilies[base]
		if !exists {
			grp = &metricGroup{
				name:        base,
				description: m.Description,
				metricType:  m.Type,
				metrics:     make([]*metrics.AggregatedMetric, 0),
			}
			typedFamilies[base] = grp
			typedFamilyOrder = append(typedFamilyOrder, base)
		}
		grp.metrics = append(grp.metrics, m)
	}

	remainingUntyped := make([]*metrics.AggregatedMetric, 0, len(untyped))
	for _, m := range untyped {
		grp := matchTypedFamily(typedFamilies, m.Name)
		if grp == nil {
			remainingUntyped = append(remainingUntyped, m)
			continue
		}
		if grp.description == "" && m.Description != "" {
			grp.description = m.Description
		}
		grp.metrics = append(grp.metrics, m)
	}

	sort.Strings(typedFamilyOrder)
	for _, base := range typedFamilyOrder {
		grp := typedFamilies[base]
		writeFamilyHeader(w, base, grp.description, grp.metricType)
		for _, m := range grp.metrics {
			lw.write(w, m)
		}
	}
	return remainingUntyped
}

// writeUntypedFamilies emits metrics with no known type using the legacy suffix heuristic:
// a base name with a _bucket/_sum/_count sibling is treated as a histogram, everything else
// as a gauge. This preserves pre-typed behavior for pre-upgrade agents.
func writeUntypedFamilies(w *bufio.Writer, lw *metricLineWriter, untyped []*metrics.AggregatedMetric) {
	if len(untyped) == 0 {
		return
	}
	metricMap := make(map[string]*metricGroup)
	histogramBases := make(map[string]bool)
	for _, m := range untyped {
		grp, exists := metricMap[m.Name]
		if !exists {
			grp = &metricGroup{
				name:        m.Name,
				description: m.Description,
				metrics:     make([]*metrics.AggregatedMetric, 0),
			}
			metricMap[m.Name] = grp
		}
		grp.metrics = append(grp.metrics, m)
		if baseName := getHistogramBaseName(m.Name); baseName != "" {
			histogramBases[baseName] = true
		}
	}

	histogramMetricsMap := make(map[string][]*metrics.AggregatedMetric)
	regularMetrics := make(map[string]*metricGroup)
	for name, grp := range metricMap {
		baseName := getHistogramBaseName(name)
		if baseName != "" && histogramBases[baseName] {
			histogramMetricsMap[baseName] = append(histogramMetricsMap[baseName], grp.metrics...)
		} else {
			regularMetrics[name] = grp
		}
	}

	histogramNames := make([]string, 0, len(histogramBases))
	for baseName := range histogramBases {
		histogramNames = append(histogramNames, baseName)
	}
	sort.Strings(histogramNames)
	for _, baseName := range histogramNames {
		allM := histogramMetricsMap[baseName]
		if len(allM) == 0 {
			continue
		}
		writeFamilyHeader(w, baseName, allM[0].Description, "histogram")
		for _, m := range allM {
			lw.write(w, m)
		}
	}

	regularNames := make([]string, 0, len(regularMetrics))
	for name := range regularMetrics {
		regularNames = append(regularNames, name)
	}
	sort.Strings(regularNames)
	for _, name := range regularNames {
		grp := regularMetrics[name]
		writeFamilyHeader(w, grp.name, grp.description, "gauge")
		for _, m := range grp.metrics {
			lw.write(w, m)
		}
	}
}

// matchTypedFamily returns the typed family an untyped series belongs to, or nil if none.
// It checks the exact name first (counter/gauge/untyped series and bare summary quantile
// series), then the histogram/summary component base after trimming a trailing
// _bucket/_sum/_count suffix. Used to fold pre-upgrade (untyped) samples into the
// authoritative typed family so the proxy never emits two TYPE lines for one name.
func matchTypedFamily(typedFamilies map[string]*metricGroup, name string) *metricGroup {
	if grp, ok := typedFamilies[name]; ok {
		return grp
	}
	for _, suffix := range []string{"_bucket", "_sum", "_count"} {
		if strings.HasSuffix(name, suffix) {
			base := strings.TrimSuffix(name, suffix)
			if base != "" {
				if grp, ok := typedFamilies[base]; ok {
					return grp
				}
			}
			break
		}
	}
	return nil
}

// typedFamilyBase returns the Prometheus family base name for a typed series.
// For histogram/summary component series the trailing _bucket/_sum/_count is stripped.
// For all other types (counter, gauge, untyped) the name is used as-is.
func typedFamilyBase(name, metricType string) string {
	switch metricType {
	case "histogram", "summary":
		for _, suffix := range []string{"_bucket", "_sum", "_count"} {
			if strings.HasSuffix(name, suffix) {
				base := strings.TrimSuffix(name, suffix)
				if base != "" {
					return base
				}
			}
		}
	}
	return name
}

// labelValueEscaper escapes the three characters that are special inside a Prometheus
// text-exposition label value: backslash, double-quote, and line feed. The replacements are
// applied in a single left-to-right pass, so an escaped backslash is not re-escaped.
var labelValueEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

// metricLineWriter renders one Prometheus sample line per call, reusing its scratch
// buffers so a 40k-series scrape does not allocate per line. It is not safe for
// concurrent use; each response owns one instance.
type metricLineWriter struct {
	buf  []byte
	keys []string
}

// write emits `name{k="v",...} value\n`. Labels keep the order the previous formatter
// produced by sorting the rendered `k="v"` pairs; see compareRenderedKeys.
func (lw *metricLineWriter) write(w *bufio.Writer, m *metrics.AggregatedMetric) {
	buf := lw.buf[:0]
	buf = append(buf, m.Name...)
	if len(m.Labels) > 0 {
		keys := lw.keys[:0]
		for k := range m.Labels {
			keys = append(keys, k)
		}
		slices.SortFunc(keys, compareRenderedKeys)
		buf = append(buf, '{')
		for i, k := range keys {
			if i > 0 {
				buf = append(buf, ',')
			}
			buf = append(buf, k...)
			buf = append(buf, '=', '"')
			buf = appendEscapedLabelValue(buf, m.Labels[k])
			buf = append(buf, '"')
		}
		buf = append(buf, '}')
		lw.keys = keys
	}
	buf = append(buf, ' ')
	buf = strconv.AppendFloat(buf, m.Value, 'f', -1, 64)
	buf = append(buf, '\n')
	lw.buf = buf
	_, _ = w.Write(buf)
}

// compareRenderedKeys orders two distinct label keys the way sorting their rendered
// `key="value"` pairs would: as if each key were followed by '='. Plain key order is not
// the same thing, because digits (0x30-0x39) sort before '=' (0x3D) while letters and '_'
// sort after it, so `a0` must precede `a` although "a" < "a0". Two different keys always
// differ before the value is reached, since '=' can never appear inside a key.
func compareRenderedKeys(a, b string) int {
	n := min(len(a), len(b))
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			return int(a[i]) - int(b[i])
		}
	}
	switch {
	case len(a) == len(b):
		return 0
	case len(a) < len(b):
		return int('=') - int(b[n])
	default:
		return int(a[n]) - int('=')
	}
}

// appendEscapedLabelValue applies the Prometheus text-format escapes for a label value
// (backslash, double quote, line feed) in one pass without allocating.
func appendEscapedLabelValue(buf []byte, v string) []byte {
	for i := 0; i < len(v); i++ {
		switch v[i] {
		case '\\':
			buf = append(buf, '\\', '\\')
		case '"':
			buf = append(buf, '\\', '"')
		case '\n':
			buf = append(buf, '\\', 'n')
		default:
			buf = append(buf, v[i])
		}
	}
	return buf
}

// formatMetricsWindowJSON formats aggregated metrics as JSON for metrics-windows endpoint.
func (s *Server) formatMetricsWindowJSON(aggregatedMetrics []*metrics.AggregatedMetric) []map[string]interface{} {
	metricMap := make(map[string]*timeSeriesMetric)

	for _, metric := range aggregatedMetrics {
		key := s.getMetricKey(metric)
		tsMetric, exists := metricMap[key]
		if !exists {
			tsMetric = &timeSeriesMetric{
				name:        metric.Name,
				description: metric.Description,
				labels:      make(map[string]string),
				agentID:     metric.AgentID,
				podName:     metric.Labels["pod_name"],
				data:        make([]map[string]interface{}, 0),
			}

			for key, value := range metric.Labels {
				tsMetric.labels[key] = value
			}

			metricMap[key] = tsMetric
		}

		dataPoint := map[string]interface{}{
			"timestamp": metric.Timestamp.Format(time.RFC3339),
			"value":     metric.Value,
		}
		tsMetric.data = append(tsMetric.data, dataPoint)
	}

	result := make([]map[string]interface{}, 0, len(metricMap))
	for _, tsMetric := range metricMap {
		sort.Slice(tsMetric.data, func(i, j int) bool {
			timeI, errI := time.Parse(time.RFC3339, tsMetric.data[i]["timestamp"].(string))
			timeJ, errJ := time.Parse(time.RFC3339, tsMetric.data[j]["timestamp"].(string))
			if errI != nil {
				s.logger.Warn().
					Err(errI).
					Str("timestamp", tsMetric.data[i]["timestamp"].(string)).
					Msg("Failed to parse timestamp for sorting")
			}
			if errJ != nil {
				s.logger.Warn().
					Err(errJ).
					Str("timestamp", tsMetric.data[j]["timestamp"].(string)).
					Msg("Failed to parse timestamp for sorting")
			}
			return timeI.Before(timeJ)
		})

		item := map[string]interface{}{
			"name":        tsMetric.name,
			"description": tsMetric.description,
			"labels":      tsMetric.labels,
			"agent_id":    tsMetric.agentID,
			"pod_name":    tsMetric.podName,
			"data":        tsMetric.data,
		}

		result = append(result, item)
	}

	return result
}

// getMetricKey generates a unique key for a metric based on name, labels, and agent ID.
func (s *Server) getMetricKey(metric *metrics.AggregatedMetric) string {
	labelParts := make([]string, 0, len(metric.Labels))
	for key, value := range metric.Labels {
		labelParts = append(labelParts, fmt.Sprintf("%s=%s", key, value))
	}
	sort.Strings(labelParts)
	return fmt.Sprintf("%s|%s|%s", metric.Name, metric.AgentID, strings.Join(labelParts, ","))
}

// formatFloat formats a float64 value as a string.
func formatFloat(value float64) string {
	return strconv.FormatFloat(value, 'f', -1, 64)
}

// getHistogramBaseName extracts the base name from histogram metric names.
// Returns empty string if the metric is not a histogram component.
func getHistogramBaseName(metricName string) string {
	if strings.HasSuffix(metricName, "_bucket") {
		return strings.TrimSuffix(metricName, "_bucket")
	}
	if strings.HasSuffix(metricName, "_sum") {
		return strings.TrimSuffix(metricName, "_sum")
	}
	if strings.HasSuffix(metricName, "_count") {
		return strings.TrimSuffix(metricName, "_count")
	}
	return ""
}

type metricGroup struct {
	name        string
	description string
	metricType  string
	metrics     []*metrics.AggregatedMetric
}

type timeSeriesMetric struct {
	name        string
	description string
	labels      map[string]string
	agentID     string
	podName     string
	data        []map[string]interface{}
}

// handleClusterLifecycle handles GET /cluster/lifecycle endpoint.
//
// The handler adds an "error" field to the response body whenever the proxy could not
// gather any lifecycle data — that is, when no agent was registered (Total == 0), no
// registered agent supported the lifecycle stream (Requested == 0), or none of the
// requested agents responded within the collection window (Responded == 0). The error
// message describes which of these three sub-cases occurred so callers can distinguish an
// infrastructure-layer outage (e.g. proxy pod restart with every agent failing to
// reconnect) from a cluster that genuinely has no groups. The HTTP status stays 200 in
// every case; the distinguishing signal is in the body, not in the status code.
func (s *Server) handleClusterLifecycle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if s.lifecycleManager == nil {
		http.Error(w, "Lifecycle manager not available", http.StatusServiceUnavailable)
		return
	}

	// CollectLifecycle blocks until the slowest agent answers or times out, which
	// is far longer than the server-wide WriteTimeout and, crucially, not bounded
	// by any fixed value we can predict here. If a fixed deadline is too small the
	// whole response is dropped with "i/o timeout" even though most agents replied.
	// Clear the write deadline entirely for this handler (the pressure-profile
	// download below does the same); other endpoints keep the server-wide timeout.
	controller := http.NewResponseController(w)
	if deadlineErr := controller.SetWriteDeadline(time.Time{}); deadlineErr != nil {
		s.logger.Warn().Err(deadlineErr).
			Msg("Failed to lift write deadline for lifecycle; a slow agent may truncate the response")
	}

	lifecycleData, agentSummary := s.lifecycleManager.CollectLifecycle(r.Context())

	groupsJSON, err := marshalLifecycleGroups(lifecycleData.Groups)
	if err != nil {
		s.logger.Error().Err(err).Msg("Failed to marshal lifecycle groups")
		http.Error(w, "Failed to serialize lifecycle groups", http.StatusInternalServerError)
		return
	}

	statusesJSON, err := marshalLifecycleStatuses(lifecycleData.LifecycleStatuses)
	if err != nil {
		s.logger.Error().Err(err).Msg("Failed to marshal lifecycle statuses")
		http.Error(w, "Failed to serialize lifecycle statuses", http.StatusInternalServerError)
		return
	}

	body := map[string]interface{}{
		"groups":             groupsJSON,
		"lifecycle_statuses": statusesJSON,
		"agent_summary":      agentSummary,
	}
	switch {
	case agentSummary.Total == 0:
		body["error"] = "FODC unavailable: no agents registered"
	case agentSummary.Requested == 0:
		body["error"] = fmt.Sprintf("FODC unavailable: 0/%d registered agents support the lifecycle stream",
			agentSummary.Total)
	case agentSummary.Responded == 0:
		body["error"] = fmt.Sprintf("FODC unavailable: 0/%d requested agents responded",
			agentSummary.Requested)
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if encodeErr := json.NewEncoder(w).Encode(body); encodeErr != nil {
		s.logger.Error().Err(encodeErr).Msg("Failed to encode lifecycle response")
	}
}

// handleDiagnostics handles GET /diagnostics endpoint.
func (s *Server) handleDiagnostics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if s.crashDiagnosticsAggregator == nil {
		http.Error(w, "Diagnostics aggregator not available", http.StatusServiceUnavailable)
		return
	}
	filter := &diagnostics.Filter{
		Role:    r.URL.Query().Get("role"),
		PodName: r.URL.Query().Get("pod_name"),
	}
	records, collectErr := s.crashDiagnosticsAggregator.CollectDiagnostics(r.Context(), filter)
	if collectErr != nil {
		s.logger.Error().Err(collectErr).Msg("Failed to collect diagnostics")
		http.Error(w, "Failed to collect diagnostics", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if encodeErr := json.NewEncoder(w).Encode(records); encodeErr != nil {
		s.logger.Error().Err(encodeErr).Msg("Failed to encode diagnostics response")
	}
}

// handlePressureProfiles handles GET /pressure-profiles, listing capture-event metadata.
func (s *Server) handlePressureProfiles(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if s.pressureAggregator == nil {
		http.Error(w, "Pressure aggregator not available", http.StatusServiceUnavailable)
		return
	}
	filter := &pressure.Filter{
		Role:    r.URL.Query().Get("role"),
		PodName: r.URL.Query().Get("pod_name"),
	}
	records, collectErr := s.pressureAggregator.CollectProfiles(r.Context(), filter)
	if collectErr != nil {
		s.logger.Error().Err(collectErr).Msg("Failed to collect pressure profiles")
		http.Error(w, "Failed to collect pressure profiles", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if encodeErr := json.NewEncoder(w).Encode(records); encodeErr != nil {
		s.logger.Error().Err(encodeErr).Msg("Failed to encode pressure profiles response")
	}
}

// handlePressureProfileDownload handles GET /pressure-profiles/{pod_name}/{profile_id}/{type},
// streaming one pprof binary straight from the agent to the client without buffering it in
// the proxy and without the server-wide write timeout cutting off a large download.
func (s *Server) handlePressureProfileDownload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if s.pressureAggregator == nil || s.profileFetcher == nil {
		http.Error(w, "Pressure profiles not available", http.StatusServiceUnavailable)
		return
	}
	podName := r.PathValue("pod_name")
	profileID := r.PathValue("profile_id")
	profType := r.PathValue("type")
	if !pprofcapture.IsValidType(profType) {
		http.Error(w, "Unknown profile type", http.StatusBadRequest)
		return
	}

	// Resolve from the cache first; only pay the refresh round-trip on a miss (the cache is
	// populated by a prior list, or becomes populated by this refresh). This avoids the
	// fixed ~2s CollectProfiles window on every download.
	agentID, filePath, role, ok := s.pressureAggregator.LookupForDownload(podName, profileID, profType)
	if !ok {
		if _, collectErr := s.pressureAggregator.CollectProfiles(r.Context(), &pressure.Filter{PodName: podName}); collectErr != nil {
			s.logger.Error().Err(collectErr).Str("pod_name", podName).Msg("Failed to refresh pressure profiles for download")
		}
		agentID, filePath, role, ok = s.pressureAggregator.LookupForDownload(podName, profileID, profType)
	}
	if !ok {
		http.Error(w, "Profile not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	// Sanitize + quote every interpolated value (pod/role/profileID come from the untrusted
	// request path) so they cannot inject Content-Disposition header syntax.
	filename := fmt.Sprintf("%s-%s-%s-%s.pprof", sanitizeFilenamePart(podName), sanitizeFilenamePart(role), sanitizeFilenamePart(profileID), profType)
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", filename))

	// Lift the server-wide WriteTimeout for this streaming handler only; other endpoints stay
	// protected. If it cannot be lifted, large transfers may be truncated at the timeout.
	controller := http.NewResponseController(w)
	if deadlineErr := controller.SetWriteDeadline(time.Time{}); deadlineErr != nil {
		s.logger.Warn().Err(deadlineErr).Msg("Failed to lift write deadline for pressure profile download; large transfers may truncate")
	}

	fetch := &fodcv1.FetchPressureProfile{
		RequestId: uuid.NewString(),
		ProfileId: profileID,
		Type:      profType,
		Filepath:  filePath,
	}
	written := false
	onChunk := func(data []byte) error {
		written = true
		if _, writeErr := w.Write(data); writeErr != nil {
			return writeErr
		}
		_ = controller.Flush()
		return nil
	}
	if fetchErr := s.profileFetcher.FetchPressureProfile(r.Context(), agentID, fetch, onChunk); fetchErr != nil {
		if !written {
			// Nothing has been written yet, so the status line is still open: the agent
			// could not serve the file (e.g. it was evicted between list and download).
			// Surface a real error instead of an empty 200.
			w.Header().Del("Content-Disposition")
			http.Error(w, fmt.Sprintf("Profile not available: %v", fetchErr), http.StatusNotFound)
			return
		}
		// Bytes are already on the wire, so the connection is simply truncated; the client
		// sees an incomplete download. Log for diagnosis.
		s.logger.Error().Err(fetchErr).Str("pod_name", podName).Str("profile_id", profileID).
			Str("type", profType).Msg("Failed to stream pressure profile")
	}
}

// sanitizeFilenamePart keeps only filename-safe characters so values interpolated into the
// Content-Disposition header (pod name, role, profile id taken from the request path) cannot
// inject header syntax or path separators.
func sanitizeFilenamePart(s string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '_', r == '-':
			return r
		default:
			return '_'
		}
	}, s)
}

func marshalLifecycleGroups(groups []*fodcv1.GroupLifecycleInfo) ([]json.RawMessage, error) {
	out := make([]json.RawMessage, 0, len(groups))
	for _, g := range groups {
		raw, err := lifecycleGroupMarshaler.Marshal(g)
		if err != nil {
			return nil, fmt.Errorf("marshal group %q: %w", g.GetName(), err)
		}
		out = append(out, raw)
	}
	return out, nil
}

// lifecycleStatusJSON mirrors lifecycle.PodLifecycleStatus but holds each report as a
// pre-marshaled protojson blob so the LifecycleReport's protobuf zero-value fields are
// emitted consistently with the groups payload.
type lifecycleStatusJSON struct {
	PodName string            `json:"pod_name"`
	Reports []json.RawMessage `json:"reports"`
}

func marshalLifecycleStatuses(statuses []*lifecycle.PodLifecycleStatus) ([]lifecycleStatusJSON, error) {
	out := make([]lifecycleStatusJSON, 0, len(statuses))
	for _, s := range statuses {
		reports := make([]json.RawMessage, 0, len(s.Reports))
		for _, r := range s.Reports {
			raw, err := lifecycleGroupMarshaler.Marshal(r)
			if err != nil {
				return nil, fmt.Errorf("marshal report %q: %w", r.GetFilename(), err)
			}
			reports = append(reports, raw)
		}
		out = append(out, lifecycleStatusJSON{PodName: s.PodName, Reports: reports})
	}
	return out, nil
}

// handleClusterTopology handles GET /cluster/topology endpoint.
func (s *Server) handleClusterTopology(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if s.clusterStateCollector == nil {
		http.Error(w, "Cluster topology collector not available", http.StatusServiceUnavailable)
		return
	}
	clusterTopology := s.clusterStateCollector.CollectClusterTopology(r.Context())
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if encodeErr := json.NewEncoder(w).Encode(clusterTopology); encodeErr != nil {
		s.logger.Error().Err(encodeErr).Msg("Failed to encode cluster topology response")
	}
}
