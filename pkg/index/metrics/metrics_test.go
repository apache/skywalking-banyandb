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

package metrics

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/banyand/observability/services"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	"github.com/apache/skywalking-banyandb/pkg/meter"
	"github.com/apache/skywalking-banyandb/pkg/meter/prom"
)

type testLease struct{}

func (testLease) Validate() error           { return nil }
func (testLease) ValidatePath(string) error { return nil }

const prefix = "banyandb_test_"

type harness struct {
	t       *testing.T
	reg     *prometheus.Registry
	metrics *Metrics
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	reg := prometheus.NewRegistry()
	scope := meter.NewHierarchicalScope("banyandb", "_").SubScope("test")
	factory := services.NewFactory(prom.NewProvider(scope, reg), nil, nil)
	return &harness{t: t, reg: reg, metrics: NewMetrics(factory, "seg")}
}

// value returns the sample of name for seg, and whether the series exists.
func (h *harness) value(name, seg string) (float64, bool) {
	h.t.Helper()
	families, err := h.reg.Gather()
	require.NoError(h.t, err)
	for _, family := range families {
		if family.GetName() != prefix+name {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "seg" && label.GetValue() == seg {
					if metric.GetGauge() != nil {
						return metric.GetGauge().GetValue(), true
					}
					return metric.GetCounter().GetValue(), true
				}
			}
		}
	}
	return 0, false
}

func (h *harness) must(name, seg string) float64 {
	h.t.Helper()
	got, ok := h.value(name, seg)
	require.True(h.t, ok, "series %s{seg=%s} must exist", name, seg)
	return got
}

func (h *harness) openOwner(seg string, options native.OwnerOptions) *native.Owner {
	h.t.Helper()
	options.Lease = testLease{}
	options.Metrics = h.metrics.Owner(seg)
	owner, err := native.NewOwner(options)
	require.NoError(h.t, err)
	h.t.Cleanup(func() { _ = owner.Close() })
	return owner
}

func doc(id string) native.Document {
	return native.Document{Identifier: []byte(id), Fields: []native.Field{{Name: "k", Value: []byte(id), Index: true, Store: true}}}
}

func persisted(t *testing.T, owner *native.Owner, id string) {
	t.Helper()
	done := make(chan error, 1)
	require.NoError(t, owner.Batch(context.Background(), native.Batch{Documents: []native.Document{doc(id)}, PersistentCallback: func(err error) { done <- err }}))
	require.NoError(t, <-done)
}

// every series an owner exports.
var ownerSeries = []string{
	"inverted_index_total_updates", "inverted_index_total_deletes", "inverted_index_total_batches", "inverted_index_total_errors",
	"inverted_index_total_term_searchers_started", "inverted_index_total_term_searchers_finished",
	"inverted_index_total_mem_segments", "inverted_index_total_file_segments",
	"inverted_index_cur_on_disk_bytes", "inverted_index_cur_on_disk_files",
	"inverted_index_native_snapshot_bytes", "inverted_index_total_doc_count",
	"native_open_views", "native_merge_running", "native_persist_pending_generations",
	"native_presence_cache_entries", "native_presence_cache_bytes", "native_presence_cache_max_bytes",
	"native_merge_started_total", "native_merge_finished_total", "native_merge_failed_total", "native_merge_aborted_total",
	"native_merge_duration_seconds_total", "native_persist_total", "native_persist_duration_seconds_total",
	"native_presence_cache_hits_total", "native_presence_cache_misses_total", "native_presence_cache_stores_total",
	"native_presence_cache_evictions_total",
}

func TestHealthyOwnerExportsEverySeriesAtZero(t *testing.T) {
	h := newHarness(t)
	h.openOwner("s1", native.OwnerOptions{Path: t.TempDir()})
	for _, name := range ownerSeries {
		require.Zero(t, h.must(name, "s1"), name)
	}
}

// namingFactory remembers the name of every instrument it creates.
type namingFactory struct {
	observability.Factory
	names []string
}

func (f *namingFactory) NewGauge(name string, labelNames ...string) meter.Gauge {
	f.names = append(f.names, name)
	return f.Factory.NewGauge(name, labelNames...)
}

func (f *namingFactory) NewCounter(name string, labelNames ...string) meter.Counter {
	f.names = append(f.names, name)
	return f.Factory.NewCounter(name, labelNames...)
}

func TestEveryInstrumentIsExportedOnOpenAndRemovedOnClose(t *testing.T) {
	reg := prometheus.NewRegistry()
	factory := &namingFactory{Factory: services.NewFactory(
		prom.NewProvider(meter.NewHierarchicalScope("banyandb", "_").SubScope("test"), reg), nil, nil)}
	h := &harness{t: t, reg: reg, metrics: NewMetrics(factory, "seg")}
	owner := h.openOwner("s1", native.OwnerOptions{Path: t.TempDir()})
	for _, name := range factory.names {
		// Queries report these two through NativeTimeMetrics, not the owner.
		if strings.HasPrefix(name, "native_time_") {
			continue
		}
		require.Zero(t, h.must(name, "s1"), name)
	}
	timeRecorder := h.metrics.NativeTimeMetrics("s1")
	timeRecorder.AddTimeCandidatesPruned(1)
	for _, class := range nativeTimeClasses {
		timeRecorder.IncTimeSegments(class)
	}
	require.NoError(t, owner.Close())
	families, err := reg.Gather()
	require.NoError(t, err)
	require.Empty(t, families, "a closed owner leaves no series behind")
}

func TestRetiredMetricsAreNeverRegistered(t *testing.T) {
	h := newHarness(t)
	h.openOwner("s1", native.OwnerOptions{Path: t.TempDir()})
	families, err := h.reg.Gather()
	require.NoError(t, err)
	for _, family := range families {
		name := strings.TrimPrefix(family.GetName(), prefix)
		_, retired := RetiredMetrics[name]
		require.False(t, retired, "%s is retired and must be absent, not zero", name)
	}
	require.NotEmpty(t, RetiredMetrics)
}

func TestEventsUpdateSeriesDirectly(t *testing.T) {
	h := newHarness(t)
	owner := h.openOwner("s1", native.OwnerOptions{Path: t.TempDir(), CompactionThreshold: -1, PresenceCacheBytes: 1 << 16})
	ctx := context.Background()
	persisted(t, owner, "a")
	persisted(t, owner, "b")
	require.NoError(t, owner.Batch(ctx, native.Batch{Deletes: [][]byte{[]byte("a")}}))
	require.Equal(t, 3.0, h.must("inverted_index_total_batches", "s1"))
	require.Equal(t, 2.0, h.must("inverted_index_total_updates", "s1"))
	require.Equal(t, 1.0, h.must("inverted_index_total_deletes", "s1"))
	require.Equal(t, 1.0, h.must("inverted_index_total_doc_count", "s1"))
	require.Equal(t, float64(1<<16), h.must("native_presence_cache_max_bytes", "s1"))

	view, err := owner.Acquire(ctx)
	require.NoError(t, err)
	require.Equal(t, 1.0, h.must("native_open_views", "s1"))
	require.NoError(t, view.Close())
	require.Zero(t, h.must("native_open_views", "s1"))
	require.Equal(t, h.must("inverted_index_total_term_searchers_started", "s1"), h.must("inverted_index_total_term_searchers_finished", "s1"))

	require.Eventually(t, func() bool {
		return h.must("native_persist_pending_generations", "s1") == 0 && h.must("native_persist_total", "s1") > 0
	},
		5*time.Second, 10*time.Millisecond)
	require.Positive(t, h.must("inverted_index_cur_on_disk_bytes", "s1"))
	require.Positive(t, h.must("inverted_index_cur_on_disk_files", "s1"))
	require.Positive(t, h.must("inverted_index_native_snapshot_bytes", "s1"))
}

func TestRefusedWritesAreCountedAndCancellationIsNot(t *testing.T) {
	h := newHarness(t)
	owner := h.openOwner("s1", native.OwnerOptions{})
	require.ErrorIs(t, owner.Batch(context.Background(), native.Batch{Documents: []native.Document{{}}}), native.ErrInvalidDocument)
	require.Equal(t, 1.0, h.must("inverted_index_total_errors", "s1"))
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, owner.Batch(canceled, native.Batch{Documents: []native.Document{doc("a")}}), context.Canceled)
	require.Equal(t, 1.0, h.must("inverted_index_total_errors", "s1"))
	require.Zero(t, h.must("inverted_index_total_batches", "s1"), "a refused batch is not admitted")
}

func TestOwnersSharingLabelsAddUpAndEachTakesItsShareBack(t *testing.T) {
	h := newHarness(t)
	first := h.openOwner("s1", native.OwnerOptions{Path: t.TempDir()})
	second := h.openOwner("s1", native.OwnerOptions{Path: t.TempDir()})
	other := h.openOwner("s2", native.OwnerOptions{})
	persisted(t, first, "a")
	persisted(t, first, "b")
	persisted(t, second, "c")
	require.NoError(t, other.Batch(context.Background(), native.Batch{Documents: []native.Document{doc("z")}}))
	require.Equal(t, 3.0, h.must("inverted_index_total_doc_count", "s1"), "a healthy shard does not overwrite another")
	require.Equal(t, 3.0, h.must("inverted_index_total_updates", "s1"))
	require.Equal(t, 1.0, h.must("inverted_index_total_doc_count", "s2"))
	require.ErrorIs(t, second.Batch(context.Background(), native.Batch{Documents: []native.Document{{}}}), native.ErrInvalidDocument)
	require.Equal(t, 1.0, h.must("inverted_index_total_errors", "s1"))
	require.Zero(t, h.must("inverted_index_total_errors", "s2"))

	require.NoError(t, second.Close())
	require.Equal(t, 2.0, h.must("inverted_index_total_doc_count", "s1"), "a closed shard takes only its own documents back")
	require.Equal(t, 1.0, h.must("inverted_index_total_errors", "s1"), "its cumulative failures stay")
	require.NoError(t, first.Close())
	_, exists := h.value("inverted_index_total_doc_count", "s1")
	require.False(t, exists, "the last owner out removes the label set")
	require.Equal(t, 1.0, h.must("inverted_index_total_doc_count", "s2"), "another label set is untouched")
}

func TestOwnerReopenStartsAFreshSeries(t *testing.T) {
	h := newHarness(t)
	dir := t.TempDir()
	first := h.openOwner("s1", native.OwnerOptions{Path: dir})
	persisted(t, first, "a")
	require.NoError(t, first.Close())
	_, exists := h.value("inverted_index_total_updates", "s1")
	require.False(t, exists)
	reopened := h.openOwner("s1", native.OwnerOptions{Path: dir})
	require.Zero(t, h.must("inverted_index_total_updates", "s1"), "the lifetime of a counter is the open owner")
	require.Equal(t, 1.0, h.must("inverted_index_total_doc_count", "s1"), "the reopened owner reports what it loaded")
	require.NoError(t, reopened.Close())
}

func TestDeleteAllMakesBoundRecordersInert(t *testing.T) {
	h := newHarness(t)
	owner := h.openOwner("s1", native.OwnerOptions{})
	view, err := owner.Acquire(context.Background())
	require.NoError(t, err)
	h.metrics.DeleteAll("s1")
	_, exists := h.value("native_open_views", "s1")
	require.False(t, exists)
	require.NoError(t, view.Close())
	require.NoError(t, owner.Close())
	for _, name := range ownerSeries {
		_, exists := h.value(name, "s1")
		require.False(t, exists, "%s must not come back after DeleteAll", name)
	}
}

func TestMergeAndPersistEventsMapToSeries(t *testing.T) {
	h := newHarness(t)
	recorder := h.metrics.Owner("s1")
	recorder.MergeStarted()
	require.Equal(t, 1.0, h.must("native_merge_running", "s1"))
	recorder.MergeFinished(1500 * time.Millisecond)
	recorder.MergeStarted()
	recorder.MergeFailed()
	recorder.MergeStarted()
	recorder.MergeAborted()
	require.Zero(t, h.must("native_merge_running", "s1"))
	require.Equal(t, 3.0, h.must("native_merge_started_total", "s1"))
	require.Equal(t, 1.0, h.must("native_merge_finished_total", "s1"))
	require.Equal(t, 1.0, h.must("native_merge_failed_total", "s1"))
	require.Equal(t, 1.0, h.must("native_merge_aborted_total", "s1"))
	require.InDelta(t, 1.5, h.must("native_merge_duration_seconds_total", "s1"), 1e-9)
	recorder.Persisted(250 * time.Millisecond)
	require.Equal(t, 1.0, h.must("native_persist_total", "s1"))
	require.InDelta(t, 0.25, h.must("native_persist_duration_seconds_total", "s1"), 1e-9)
	recorder.PresenceLookup(true)
	recorder.PresenceLookup(false)
	recorder.PresenceStored()
	recorder.PresenceEvicted(3)
	require.Equal(t, 1.0, h.must("native_presence_cache_hits_total", "s1"))
	require.Equal(t, 1.0, h.must("native_presence_cache_misses_total", "s1"))
	require.Equal(t, 1.0, h.must("native_presence_cache_stores_total", "s1"))
	require.Equal(t, 3.0, h.must("native_presence_cache_evictions_total", "s1"))
}

func TestNilMetricsAndBypassFactory(t *testing.T) {
	var nilMetrics *Metrics
	require.Nil(t, nilMetrics.Owner("s1"))
	nilMetrics.DeleteAll("s1")
	owner, err := native.NewOwner(native.OwnerOptions{Lease: testLease{}, Metrics: nilMetrics.Owner("s1")})
	require.NoError(t, err)
	require.NoError(t, owner.Batch(context.Background(), native.Batch{Documents: []native.Document{doc("a")}}))
	require.NoError(t, owner.Close())
}

func TestDeleteAllRemovesSeriesOfOneLabelSetOnly(t *testing.T) {
	h := newHarness(t)
	h.openOwner("20240501", native.OwnerOptions{})
	h.openOwner("20240502", native.OwnerOptions{})
	require.Equal(t, 2, seriesOf(t, h.reg, prefix+"inverted_index_total_doc_count"))
	h.metrics.DeleteAll("20240501")
	require.Equal(t, 1, seriesOf(t, h.reg, prefix+"inverted_index_total_doc_count"))
	require.Equal(t, 1, seriesOf(t, h.reg, prefix+"inverted_index_native_snapshot_bytes"))
}

func seriesOf(t *testing.T, reg *prometheus.Registry, name string) int {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == name {
			return len(family.GetMetric())
		}
	}
	return 0
}

func TestLateEventsOfAClosedOwnerNeverTouchTheReopenedSeries(t *testing.T) {
	h := newHarness(t)
	dir := t.TempDir()
	old := h.openOwner("s1", native.OwnerOptions{Path: dir})
	staleView, err := old.Acquire(context.Background())
	require.NoError(t, err)
	timeRecorder := h.metrics.NativeTimeMetrics("s1")
	require.NoError(t, old.Close())
	_, exists := h.value("native_open_views", "s1")
	require.False(t, exists, "the last owner out removed the label set while a view was still open")

	reopened := h.openOwner("s1", native.OwnerOptions{Path: dir})
	require.NoError(t, staleView.Close())
	timeRecorder.IncTimeSegments("contained")
	timeRecorder.AddTimeCandidatesPruned(5)
	require.Zero(t, h.must("native_open_views", "s1"), "a view released after the reopen must not drive the new gauge to -1")
	require.Zero(t, h.must("inverted_index_total_term_searchers_finished", "s1"))
	require.Zero(t, seriesOf(t, h.reg, prefix+"native_time_candidates_pruned_total"), "a query of the old owner cannot recreate a removed series")
	require.NoError(t, reopened.Close())
}

func TestOverlappingReopenKeepsTheSeriesUntilTheLastOwnerCloses(t *testing.T) {
	h := newHarness(t)
	dir := t.TempDir()
	old := h.openOwner("s1", native.OwnerOptions{Path: dir})
	persisted(t, old, "a")
	next := h.openOwner("s1", native.OwnerOptions{Path: t.TempDir()})
	persisted(t, next, "b")
	require.Equal(t, 2.0, h.must("inverted_index_total_doc_count", "s1"))
	require.NoError(t, old.Close())
	require.Equal(t, 1.0, h.must("inverted_index_total_doc_count", "s1"), "the closing owner took only its own share")
	require.Equal(t, 2.0, h.must("inverted_index_total_updates", "s1"), "cumulative counts stay while the label set lives")
	require.NoError(t, next.Close())
	_, exists := h.value("inverted_index_total_doc_count", "s1")
	require.False(t, exists)
}

func TestConcurrentEventsAndCloseKeepGaugesBalanced(t *testing.T) {
	h := newHarness(t)
	owner := h.openOwner("s1", native.OwnerOptions{})
	other := h.openOwner("s1", native.OwnerOptions{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				view, err := owner.Acquire(context.Background())
				if err != nil {
					return
				}
				_ = view.Close()
			}
		}()
	}
	wg.Wait()
	require.Zero(t, h.must("native_open_views", "s1"))
	require.Equal(t, 400.0, h.must("inverted_index_total_term_searchers_started", "s1"))
	require.Equal(t, 400.0, h.must("inverted_index_total_term_searchers_finished", "s1"))
	require.NoError(t, owner.Close())
	require.Zero(t, h.must("native_open_views", "s1"), "the other owner still holds the label set")
	require.NoError(t, other.Close())
}
