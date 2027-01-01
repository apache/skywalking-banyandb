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

package sidx

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/pkg/index/metrics/series"
	"github.com/apache/skywalking-banyandb/pkg/meter"
)

// Metrics holds the instruments every sidx instance of one factory reports
// through. It is not a collector: an instance calls its bound Recorder at the
// event or snapshot transition it measures, so nothing scans or polls.
//
// sidx is the trace secondary index engine. It is not a native.Owner and has no
// heap cache, so only the signals it really produces are exported: writes,
// flush, merge, queries and the published snapshot.
type Metrics struct {
	life *series.Lifecycle

	// State gauges, kept as the sum of every sidx instance sharing a label set.
	memParts      meter.Gauge
	fileParts     meter.Gauge
	memElements   meter.Gauge
	fileElements  meter.Gauge
	memPartBytes  meter.Gauge
	filePartBytes meter.Gauge
	mergeRunning  meter.Gauge
	activeQueries meter.Gauge

	elementsWritten   meter.Counter
	writesFailed      meter.Counter
	flushFinished     meter.Counter
	flushedParts      meter.Counter
	flushAborted      meter.Counter
	flushSeconds      meter.Counter
	mergeStarted      meter.Counter
	mergeFinished     meter.Counter
	mergeFailed       meter.Counter
	mergeAborted      meter.Counter
	mergeSeconds      meter.Counter
	mergePrunedRows   meter.Counter
	syncedParts       meter.Counter
	syncedElements    meter.Counter
	queriesStarted    meter.Counter
	queriesFinished   meter.Counter
	queriesFailed     meter.Counter
	queriesCanceled   meter.Counter
	querySecondsTotal meter.Counter
}

// NewMetrics registers the sidx instruments on factory. labelNames identify one
// instance and must match the label values passed to Bind.
func NewMetrics(factory observability.Factory, labelNames ...string) *Metrics {
	return &Metrics{
		life: series.NewLifecycle(),

		memParts:      factory.NewGauge("mem_parts", labelNames...),
		fileParts:     factory.NewGauge("file_parts", labelNames...),
		memElements:   factory.NewGauge("mem_elements", labelNames...),
		fileElements:  factory.NewGauge("file_elements", labelNames...),
		memPartBytes:  factory.NewGauge("mem_part_bytes", labelNames...),
		filePartBytes: factory.NewGauge("file_part_bytes", labelNames...),
		mergeRunning:  factory.NewGauge("merge_running", labelNames...),
		activeQueries: factory.NewGauge("active_queries", labelNames...),

		elementsWritten:   factory.NewCounter("elements_written_total", labelNames...),
		writesFailed:      factory.NewCounter("write_failed_total", labelNames...),
		flushFinished:     factory.NewCounter("flush_finished_total", labelNames...),
		flushedParts:      factory.NewCounter("flushed_parts_total", labelNames...),
		flushAborted:      factory.NewCounter("flush_aborted_total", labelNames...),
		flushSeconds:      factory.NewCounter("flush_duration_seconds_total", labelNames...),
		mergeStarted:      factory.NewCounter("merge_started_total", labelNames...),
		mergeFinished:     factory.NewCounter("merge_finished_total", labelNames...),
		mergeFailed:       factory.NewCounter("merge_failed_total", labelNames...),
		mergeAborted:      factory.NewCounter("merge_aborted_total", labelNames...),
		mergeSeconds:      factory.NewCounter("merge_duration_seconds_total", labelNames...),
		mergePrunedRows:   factory.NewCounter("merge_pruned_rows_total", labelNames...),
		syncedParts:       factory.NewCounter("synced_parts_total", labelNames...),
		syncedElements:    factory.NewCounter("synced_elements_total", labelNames...),
		queriesStarted:    factory.NewCounter("queries_started_total", labelNames...),
		queriesFinished:   factory.NewCounter("queries_finished_total", labelNames...),
		queriesFailed:     factory.NewCounter("queries_failed_total", labelNames...),
		queriesCanceled:   factory.NewCounter("queries_canceled_total", labelNames...),
		querySecondsTotal: factory.NewCounter("query_duration_seconds_total", labelNames...),
	}
}

func (m *Metrics) gauges() []meter.Gauge {
	return []meter.Gauge{
		m.memParts, m.fileParts, m.memElements, m.fileElements, m.memPartBytes, m.filePartBytes,
		m.mergeRunning, m.activeQueries,
	}
}

func (m *Metrics) counters() []meter.Counter {
	return []meter.Counter{
		m.elementsWritten, m.writesFailed, m.flushFinished, m.flushedParts, m.flushAborted, m.flushSeconds,
		m.mergeStarted, m.mergeFinished, m.mergeFailed, m.mergeAborted, m.mergeSeconds, m.mergePrunedRows,
		m.queriesStarted, m.queriesFinished, m.queriesFailed, m.queriesCanceled, m.querySecondsTotal,
		m.syncedParts, m.syncedElements,
	}
}

func (m *Metrics) deleteSeries(labelValues []string) {
	for _, gauge := range m.gauges() {
		gauge.Delete(labelValues...)
	}
	for _, counter := range m.counters() {
		counter.Delete(labelValues...)
	}
}

// DeleteAll removes the series of labelValues and silences the recorders bound
// to them. Instances remove their own series when the last of them closes, so
// this is only for a caller that removes a label set itself.
func (m *Metrics) DeleteAll(labelValues ...string) {
	if m == nil {
		return
	}
	m.life.Delete(labelValues, m.deleteSeries)
}

// Bind returns the recorder of one sidx instance. Binding exports every series
// at zero, so a healthy idle index is present and a missing series means the
// instrumentation is missing. A nil Metrics yields a nil Recorder, which is
// valid everywhere and drops every event.
func (m *Metrics) Bind(labelValues ...string) *Recorder {
	if m == nil {
		return nil
	}
	r := &Recorder{metrics: m, binding: m.life.Bind(labelValues...)}
	r.apply(func() {
		for _, gauge := range m.gauges() {
			gauge.Add(0, r.binding.Labels()...)
		}
		for _, counter := range m.counters() {
			counter.Inc(0, r.binding.Labels()...)
		}
	})
	return r
}

// Recorder reports one sidx instance. Its methods are direct instrument
// updates; after Close or DeleteAll they are no-ops.
type Recorder struct {
	metrics *Metrics
	binding *series.Binding
	closed  atomic.Bool
}

func (r *Recorder) apply(update func()) {
	if r.closed.Load() {
		return
	}
	r.binding.Apply(update)
}

// snapshotState is the part of a snapshot the state gauges describe.
type snapshotState struct {
	memParts, fileParts       int64
	memElements, fileElements int64
	memBytes, fileBytes       int64
}

func stateOf(snp *Snapshot) snapshotState {
	var st snapshotState
	if snp == nil {
		return st
	}
	for _, pw := range snp.parts {
		var elements, bytes int64
		if pw.p != nil && pw.p.partMetadata != nil {
			elements = int64(pw.p.partMetadata.TotalCount)
			bytes = int64(pw.p.partMetadata.CompressedSizeBytes)
		}
		if pw.isMemPart() {
			st.memParts++
			st.memElements += elements
			st.memBytes += bytes
			continue
		}
		st.fileParts++
		st.fileElements += elements
		st.fileBytes += bytes
	}
	return st
}

func (st snapshotState) minus(o snapshotState) snapshotState {
	return snapshotState{
		memParts: st.memParts - o.memParts, fileParts: st.fileParts - o.fileParts,
		memElements: st.memElements - o.memElements, fileElements: st.fileElements - o.fileElements,
		memBytes: st.memBytes - o.memBytes, fileBytes: st.fileBytes - o.fileBytes,
	}
}

// stateChanged adds delta to the state gauges. Instances sharing a label set
// each contribute only their own share.
func (r *Recorder) stateChanged(delta snapshotState) {
	if r == nil || delta == (snapshotState{}) {
		return
	}
	r.apply(func() {
		labels := r.binding.Labels()
		r.metrics.memParts.Add(float64(delta.memParts), labels...)
		r.metrics.fileParts.Add(float64(delta.fileParts), labels...)
		r.metrics.memElements.Add(float64(delta.memElements), labels...)
		r.metrics.fileElements.Add(float64(delta.fileElements), labels...)
		r.metrics.memPartBytes.Add(float64(delta.memBytes), labels...)
		r.metrics.filePartBytes.Add(float64(delta.fileBytes), labels...)
	})
}

func (r *Recorder) written(elements int) {
	if r == nil {
		return
	}
	r.apply(func() { r.metrics.elementsWritten.Inc(float64(elements), r.binding.Labels()...) })
}

func (r *Recorder) writeFailed() {
	if r == nil {
		return
	}
	r.apply(func() { r.metrics.writesFailed.Inc(1, r.binding.Labels()...) })
}

func (r *Recorder) flushed(parts int, elapsed time.Duration) {
	if r == nil {
		return
	}
	r.apply(func() {
		labels := r.binding.Labels()
		r.metrics.flushFinished.Inc(1, labels...)
		r.metrics.flushedParts.Inc(float64(parts), labels...)
		r.metrics.flushSeconds.Inc(elapsed.Seconds(), labels...)
	})
}

func (r *Recorder) flushAbandoned() {
	if r == nil {
		return
	}
	r.apply(func() { r.metrics.flushAborted.Inc(1, r.binding.Labels()...) })
}

// synced counts parts received from another node and the elements in them.
func (r *Recorder) synced(st snapshotState) {
	if r == nil || st.fileParts == 0 {
		return
	}
	r.apply(func() {
		labels := r.binding.Labels()
		r.metrics.syncedParts.Inc(float64(st.fileParts), labels...)
		r.metrics.syncedElements.Inc(float64(st.fileElements), labels...)
	})
}

func (r *Recorder) mergeBegan() {
	if r == nil {
		return
	}
	r.apply(func() {
		r.metrics.mergeStarted.Inc(1, r.binding.Labels()...)
		r.metrics.mergeRunning.Add(1, r.binding.Labels()...)
	})
}

// mergeEnded closes one merge begun by mergeBegan: err is nil for a completed
// merge, errClosed for one interrupted by shutdown, anything else a failure.
func (r *Recorder) mergeEnded(err error, prunedRows uint64, elapsed time.Duration) {
	if r == nil {
		return
	}
	// Settle through the binding, not apply: a merge or query still running when
	// the instance closes must return the gauge share it took, or a sibling that
	// shares the label set would keep it forever.
	r.binding.Apply(func() {
		labels := r.binding.Labels()
		r.metrics.mergeRunning.Add(-1, labels...)
		switch {
		case err == nil:
			r.metrics.mergeFinished.Inc(1, labels...)
			r.metrics.mergeSeconds.Inc(elapsed.Seconds(), labels...)
			r.metrics.mergePrunedRows.Inc(float64(prunedRows), labels...)
		case errors.Is(err, errClosed):
			r.metrics.mergeAborted.Inc(1, labels...)
		default:
			r.metrics.mergeFailed.Inc(1, labels...)
		}
	})
}

// beginQuery counts a started query and returns the function that ends it.
// A query ends exactly once: the caller's context being canceled or expiring is
// the caller's decision and is counted apart from failures.
func (r *Recorder) beginQuery() func(err error) {
	if r == nil {
		return func(error) {}
	}
	started := time.Now()
	r.apply(func() {
		r.metrics.queriesStarted.Inc(1, r.binding.Labels()...)
		r.metrics.activeQueries.Add(1, r.binding.Labels()...)
	})
	return func(err error) {
		r.binding.Apply(func() {
			labels := r.binding.Labels()
			r.metrics.activeQueries.Add(-1, labels...)
			switch {
			case err == nil:
				r.metrics.queriesFinished.Inc(1, labels...)
				r.metrics.querySecondsTotal.Inc(time.Since(started).Seconds(), labels...)
			case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
				r.metrics.queriesCanceled.Inc(1, labels...)
			default:
				r.metrics.queriesFailed.Inc(1, labels...)
			}
		})
	}
}

// close removes the instance's series share. The last instance of a label set
// to close deletes the series; later events from this instance are dropped.
func (r *Recorder) close() {
	if r == nil || !r.closed.CompareAndSwap(false, true) {
		return
	}
	r.binding.Release(r.metrics.deleteSeries)
}
