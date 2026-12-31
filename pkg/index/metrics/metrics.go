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

// Package metrics holds the index metrics shared by the native index owners.
//
// The native index replaced the legacy index writer, so only part of the
// legacy "inverted_index_*" surface has a native meaning. Each name is either
// updated by the native owner at the event or state transition it measures,
// replaced by a native_* name with its own definition, or retired (never
// registered). There is no collector: the owner calls the bound recorder from
// Metrics.Owner, like NativeTimeMetrics. docs/operation/observability/
// metrics.md carries the same contract for operators.
package metrics

import (
	"time"

	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/pkg/index/metrics/series"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	"github.com/apache/skywalking-banyandb/pkg/meter"
)

// RetiredMetrics lists the legacy metric names that are no longer registered
// because the engine concept they measured does not exist in the native index.
// They are absent, not zero: consumers must not read their absence as healthy.
var RetiredMetrics = map[string]string{
	"inverted_index_total_analysis_time":  "the native encoder has no separate analysis phase",
	"inverted_index_total_index_time":     "see native_persist_duration_seconds_total for durable flushes",
	"inverted_index_total_merge_started":  "replaced by native_merge_started_total; native has one merge kind, not mem/file",
	"inverted_index_total_merge_finished": "replaced by native_merge_finished_total",
	"inverted_index_total_merge_latency":  "replaced by native_merge_duration_seconds_total",
	"inverted_index_total_merge_errors":   "replaced by native_merge_failed_total",
	"inverted_index_cache_get_calls":      "replaced by native_presence_cache_{hits,misses}_total",
	"inverted_index_cache_set_calls":      "replaced by native_presence_cache_stores_total",
	"inverted_index_cache_misses":         "replaced by native_presence_cache_misses_total",
	"inverted_index_cache_entries_count":  "replaced by native_presence_cache_entries",
	"inverted_index_cache_bytes_size":     "replaced by native_presence_cache_bytes",
	"inverted_index_cache_max_bytes_size": "replaced by native_presence_cache_max_bytes",
}

// Metrics is the metrics surface a native.Owner-backed index (the series
// index, the Stream element index, and the Property store) reports through.
//
// Owners that share a label set (the shards of a segment) share its series:
// counters add up, and each owner adds and removes only its own share of a
// gauge. A series lives until DeleteAll of its labels or the process ends.
type Metrics struct {
	// life decides which recorders may still write and when the last owner of
	// a label set removes its series.
	life *series.Lifecycle

	// Legacy names with a native meaning. The "total" ones are cumulative.
	totalUpdates               meter.Gauge // documents admitted by Batch; admitted is not durable
	totalDeletes               meter.Gauge // explicit delete identifiers admitted
	totalBatches               meter.Gauge // Batch calls admitted
	totalErrors                meter.Gauge // refused writes and the persistence fault, attempts not rows
	totalTermSearchersStarted  meter.Gauge // read views acquired
	totalTermSearchersFinished meter.Gauge // read views released
	totalMemSegments           meter.Gauge // published segments served from an in-heap payload
	totalFileSegments          meter.Gauge // published segments served from a file
	curOnDiskBytes             meter.Gauge // owner directory bytes
	curOnDiskFiles             meter.Gauge // owner directory files
	nativeSnapshotBytes        meter.Gauge // payload bytes of the published segments
	totalDocCount              meter.Gauge // live documents

	openViews                 meter.Gauge
	mergeRunning              meter.Gauge
	persistPendingGenerations meter.Gauge
	presenceCacheEntries      meter.Gauge
	presenceCacheBytes        meter.Gauge
	presenceCacheMaxBytes     meter.Gauge

	mergeStarted           meter.Counter
	mergeFinished          meter.Counter
	mergeFailed            meter.Counter
	mergeAborted           meter.Counter
	mergeDurationSeconds   meter.Counter
	persistRuns            meter.Counter
	persistDurationSeconds meter.Counter
	presenceCacheHits      meter.Counter
	presenceCacheMisses    meter.Counter
	presenceCacheStores    meter.Counter
	presenceCacheEvictions meter.Counter

	// nativeTimeSegments and nativeTimeCandidatesPruned back NativeTimeMetrics,
	// the native time-range pruning observability surface (native-index-time-
	// pruning design, §6).
	nativeTimeSegments         meter.Counter
	nativeTimeCandidatesPruned meter.Counter
}

// NewMetrics creates a new Metrics for a native-owner-backed index.
func NewMetrics(factory observability.Factory, labelNames ...string) *Metrics {
	return &Metrics{
		life: series.NewLifecycle(),

		totalUpdates:               factory.NewGauge("inverted_index_total_updates", labelNames...),
		totalDeletes:               factory.NewGauge("inverted_index_total_deletes", labelNames...),
		totalBatches:               factory.NewGauge("inverted_index_total_batches", labelNames...),
		totalErrors:                factory.NewGauge("inverted_index_total_errors", labelNames...),
		totalTermSearchersStarted:  factory.NewGauge("inverted_index_total_term_searchers_started", labelNames...),
		totalTermSearchersFinished: factory.NewGauge("inverted_index_total_term_searchers_finished", labelNames...),
		totalMemSegments:           factory.NewGauge("inverted_index_total_mem_segments", labelNames...),
		totalFileSegments:          factory.NewGauge("inverted_index_total_file_segments", labelNames...),
		curOnDiskBytes:             factory.NewGauge("inverted_index_cur_on_disk_bytes", labelNames...),
		curOnDiskFiles:             factory.NewGauge("inverted_index_cur_on_disk_files", labelNames...),
		nativeSnapshotBytes:        factory.NewGauge("inverted_index_native_snapshot_bytes", labelNames...),
		totalDocCount:              factory.NewGauge("inverted_index_total_doc_count", labelNames...),

		openViews:                 factory.NewGauge("native_open_views", labelNames...),
		mergeRunning:              factory.NewGauge("native_merge_running", labelNames...),
		persistPendingGenerations: factory.NewGauge("native_persist_pending_generations", labelNames...),
		presenceCacheEntries:      factory.NewGauge("native_presence_cache_entries", labelNames...),
		presenceCacheBytes:        factory.NewGauge("native_presence_cache_bytes", labelNames...),
		presenceCacheMaxBytes:     factory.NewGauge("native_presence_cache_max_bytes", labelNames...),

		mergeStarted:           factory.NewCounter("native_merge_started_total", labelNames...),
		mergeFinished:          factory.NewCounter("native_merge_finished_total", labelNames...),
		mergeFailed:            factory.NewCounter("native_merge_failed_total", labelNames...),
		mergeAborted:           factory.NewCounter("native_merge_aborted_total", labelNames...),
		mergeDurationSeconds:   factory.NewCounter("native_merge_duration_seconds_total", labelNames...),
		persistRuns:            factory.NewCounter("native_persist_total", labelNames...),
		persistDurationSeconds: factory.NewCounter("native_persist_duration_seconds_total", labelNames...),
		presenceCacheHits:      factory.NewCounter("native_presence_cache_hits_total", labelNames...),
		presenceCacheMisses:    factory.NewCounter("native_presence_cache_misses_total", labelNames...),
		presenceCacheStores:    factory.NewCounter("native_presence_cache_stores_total", labelNames...),
		presenceCacheEvictions: factory.NewCounter("native_presence_cache_evictions_total", labelNames...),

		nativeTimeSegments:         factory.NewCounter("native_time_segments_total", append(labelNames, "class")...),
		nativeTimeCandidatesPruned: factory.NewCounter("native_time_candidates_pruned_total", labelNames...),
	}
}

// DeleteAll deletes all metrics with the given label values. Recorders bound to
// them before become inert, so an owner that closes afterwards cannot recreate
// a series or drive a gauge negative. Owners remove their own series when the
// last of them closes; DeleteAll is for a caller that removes a label set
// itself.
func (m *Metrics) DeleteAll(labelValues ...string) {
	if m == nil {
		return
	}
	m.life.Delete(labelValues, m.deleteSeries)
}

// ownerGauges and ownerCounters are every instrument an owner reports through.
// Owner exports them at zero and deleteSeries removes them, so an instrument
// added to NewMetrics belongs in one of the two.
func (m *Metrics) ownerGauges() []meter.Gauge {
	return []meter.Gauge{
		m.totalUpdates, m.totalDeletes, m.totalBatches, m.totalErrors,
		m.totalTermSearchersStarted, m.totalTermSearchersFinished,
		m.totalMemSegments, m.totalFileSegments, m.curOnDiskBytes, m.curOnDiskFiles,
		m.nativeSnapshotBytes, m.totalDocCount, m.openViews, m.mergeRunning, m.persistPendingGenerations,
		m.presenceCacheEntries, m.presenceCacheBytes, m.presenceCacheMaxBytes,
	}
}

func (m *Metrics) ownerCounters() []meter.Counter {
	return []meter.Counter{
		m.mergeStarted, m.mergeFinished, m.mergeFailed, m.mergeAborted, m.mergeDurationSeconds,
		m.persistRuns, m.persistDurationSeconds,
		m.presenceCacheHits, m.presenceCacheMisses, m.presenceCacheStores, m.presenceCacheEvictions,
	}
}

func (m *Metrics) deleteSeries(labelValues []string) {
	for _, gauge := range m.ownerGauges() {
		gauge.Delete(labelValues...)
	}
	for _, counter := range m.ownerCounters() {
		counter.Delete(labelValues...)
	}
	m.nativeTimeCandidatesPruned.Delete(labelValues...)
	for _, class := range nativeTimeClasses {
		m.nativeTimeSegments.Delete(append(append([]string{}, labelValues...), class)...)
	}
}

// nativeTimeClasses are every value the "class" label on
// native_time_segments_total takes, mirrored here so DeleteAll can clear each
// one. pkg/index/native classifies a segment into exactly one of these per
// query (native-index-time-pruning design, §4.2, §4.5).
var nativeTimeClasses = [...]string{"disjoint", "contained", "overlap_trie", "overlap_fallback"}

// NativeTimeMetrics returns a recorder bound to labelValues -- the same
// per-owner identity every other metric on m uses -- implementing the
// pkg/index/native.TimeMetrics capability. This package does not import
// native: the two methods below satisfy that interface structurally.
func (m *Metrics) NativeTimeMetrics(labelValues ...string) *NativeTimeMetrics {
	if m == nil {
		return nil
	}
	return &NativeTimeMetrics{metrics: m, binding: m.life.Observe(labelValues...)}
}

// NativeTimeMetrics records native time-range pruning counts for one bound
// label set. A nil *NativeTimeMetrics is valid everywhere its methods are
// called and drops every count, so native.OwnerOptions.TimeMetrics may be set
// unconditionally from NativeTimeMetrics's result even when the underlying
// *Metrics is nil.
type NativeTimeMetrics struct {
	metrics *Metrics
	binding *series.Binding
}

// apply runs update unless the labels were deleted since the recorder was bound,
// so a query that finishes after its index closed cannot recreate the series.
func (r *NativeTimeMetrics) apply(update func()) {
	r.binding.Apply(update)
}

// IncTimeSegments records one segment's time-range classification: one of
// nativeTimeClasses. It implements pkg/index/native.TimeMetrics.
func (r *NativeTimeMetrics) IncTimeSegments(class string) {
	if r == nil || r.metrics == nil {
		return
	}
	r.apply(func() {
		r.metrics.nativeTimeSegments.Inc(1, append(append([]string(nil), r.binding.Labels()...), class)...)
	})
}

// AddTimeCandidatesPruned adds delta candidates removed by intersecting a
// segment's candidates with the _timestamp trie's coverage. It implements
// pkg/index/native.TimeMetrics.
func (r *NativeTimeMetrics) AddTimeCandidatesPruned(delta uint64) {
	if r == nil || r.metrics == nil || delta == 0 {
		return
	}
	r.apply(func() { r.metrics.nativeTimeCandidatesPruned.Inc(float64(delta), r.binding.Labels()...) })
}

// Owner returns the recorder one native.Owner reports through, bound to
// labelValues and implementing native.OwnerMetrics. Binding exports every
// owner series at zero, so a healthy index is present and a missing series
// means the instrumentation is missing. A nil Metrics yields a nil recorder.
func (m *Metrics) Owner(labelValues ...string) native.OwnerMetrics {
	if m == nil {
		return nil
	}
	binding := m.life.Bind(labelValues...)
	recorder := &OwnerRecorder{metrics: m, binding: binding, labelValues: binding.Labels()}
	recorder.apply(func() {
		for _, gauge := range m.ownerGauges() {
			gauge.Add(0, recorder.labelValues...)
		}
		for _, counter := range m.ownerCounters() {
			counter.Inc(0, recorder.labelValues...)
		}
	})
	return recorder
}

// OwnerRecorder is the native.OwnerMetrics of one owner. Every method is a
// direct instrument update, valid until DeleteAll of its labels.
type OwnerRecorder struct {
	metrics     *Metrics
	binding     *series.Binding
	labelValues []string
}

// apply runs update unless the labels were deleted since the recorder was bound.
func (r *OwnerRecorder) apply(update func()) {
	r.binding.Apply(update)
}

// Admitted implements native.OwnerMetrics.
func (r *OwnerRecorder) Admitted(documents, deletes int) {
	r.apply(func() {
		r.metrics.totalUpdates.Add(float64(documents), r.labelValues...)
		r.metrics.totalDeletes.Add(float64(deletes), r.labelValues...)
		r.metrics.totalBatches.Add(1, r.labelValues...)
	})
}

// Refused implements native.OwnerMetrics.
func (r *OwnerRecorder) Refused() {
	r.apply(func() { r.metrics.totalErrors.Add(1, r.labelValues...) })
}

// ViewAcquired implements native.OwnerMetrics.
func (r *OwnerRecorder) ViewAcquired() {
	r.apply(func() {
		r.metrics.totalTermSearchersStarted.Add(1, r.labelValues...)
		r.metrics.openViews.Add(1, r.labelValues...)
	})
}

// ViewReleased implements native.OwnerMetrics.
func (r *OwnerRecorder) ViewReleased() {
	r.apply(func() {
		r.metrics.totalTermSearchersFinished.Add(1, r.labelValues...)
		r.metrics.openViews.Add(-1, r.labelValues...)
	})
}

// MergeStarted implements native.OwnerMetrics.
func (r *OwnerRecorder) MergeStarted() {
	r.apply(func() {
		r.metrics.mergeStarted.Inc(1, r.labelValues...)
		r.metrics.mergeRunning.Add(1, r.labelValues...)
	})
}

// MergeFinished implements native.OwnerMetrics.
func (r *OwnerRecorder) MergeFinished(elapsed time.Duration) {
	r.apply(func() {
		r.metrics.mergeFinished.Inc(1, r.labelValues...)
		r.metrics.mergeDurationSeconds.Inc(elapsed.Seconds(), r.labelValues...)
		r.metrics.mergeRunning.Add(-1, r.labelValues...)
	})
}

// MergeFailed implements native.OwnerMetrics.
func (r *OwnerRecorder) MergeFailed() {
	r.apply(func() {
		r.metrics.mergeFailed.Inc(1, r.labelValues...)
		r.metrics.mergeRunning.Add(-1, r.labelValues...)
	})
}

// MergeAborted implements native.OwnerMetrics.
func (r *OwnerRecorder) MergeAborted() {
	r.apply(func() {
		r.metrics.mergeAborted.Inc(1, r.labelValues...)
		r.metrics.mergeRunning.Add(-1, r.labelValues...)
	})
}

// Persisted implements native.OwnerMetrics.
func (r *OwnerRecorder) Persisted(elapsed time.Duration) {
	r.apply(func() {
		r.metrics.persistRuns.Inc(1, r.labelValues...)
		r.metrics.persistDurationSeconds.Inc(elapsed.Seconds(), r.labelValues...)
	})
}

// PresenceLookup implements native.OwnerMetrics.
func (r *OwnerRecorder) PresenceLookup(hit bool) {
	r.apply(func() {
		if hit {
			r.metrics.presenceCacheHits.Inc(1, r.labelValues...)
		} else {
			r.metrics.presenceCacheMisses.Inc(1, r.labelValues...)
		}
	})
}

// PresenceStored implements native.OwnerMetrics.
func (r *OwnerRecorder) PresenceStored() {
	r.apply(func() { r.metrics.presenceCacheStores.Inc(1, r.labelValues...) })
}

// PresenceEvicted implements native.OwnerMetrics.
func (r *OwnerRecorder) PresenceEvicted(entries int) {
	r.apply(func() { r.metrics.presenceCacheEvictions.Inc(float64(entries), r.labelValues...) })
}

// Closed implements native.OwnerMetrics. The last owner of a label set to
// close deletes its series, so a closed segment leaves nothing behind.
func (r *OwnerRecorder) Closed() {
	r.binding.Release(r.metrics.deleteSeries)
}

// StateChanged implements native.OwnerMetrics.
func (r *OwnerRecorder) StateChanged(delta native.OwnerState) {
	r.apply(func() {
		r.metrics.totalDocCount.Add(float64(delta.Documents), r.labelValues...)
		r.metrics.nativeSnapshotBytes.Add(float64(delta.SnapshotBytes), r.labelValues...)
		r.metrics.totalMemSegments.Add(float64(delta.HeapSegments), r.labelValues...)
		r.metrics.totalFileSegments.Add(float64(delta.FileSegments), r.labelValues...)
		r.metrics.persistPendingGenerations.Add(float64(delta.PendingGenerations), r.labelValues...)
		r.metrics.curOnDiskBytes.Add(float64(delta.DiskBytes), r.labelValues...)
		r.metrics.curOnDiskFiles.Add(float64(delta.DiskFiles), r.labelValues...)
		r.metrics.presenceCacheEntries.Add(float64(delta.PresenceEntries), r.labelValues...)
		r.metrics.presenceCacheBytes.Add(float64(delta.PresenceBytes), r.labelValues...)
		r.metrics.presenceCacheMaxBytes.Add(float64(delta.PresenceMaxBytes), r.labelValues...)
	})
}
