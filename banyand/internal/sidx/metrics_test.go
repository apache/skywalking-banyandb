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
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/banyand/internal/snapshot"
	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/banyand/observability/services"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/meter"
	"github.com/apache/skywalking-banyandb/pkg/meter/prom"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

var metricLabelNames = []string{"seg", "shard", "index"}

type metricsHarness struct {
	t       *testing.T
	reg     *prometheus.Registry
	metrics *Metrics
}

func newMetricsHarness(t *testing.T) *metricsHarness {
	t.Helper()
	reg := prometheus.NewRegistry()
	scope := meter.NewHierarchicalScope("banyandb", "_").SubScope("sidxtest")
	factory := services.NewFactory(prom.NewProvider(scope, reg), nil, nil)
	return &metricsHarness{t: t, reg: reg, metrics: NewMetrics(factory, metricLabelNames...)}
}

// open creates a real sidx reporting under seg/shard/index.
func (h *metricsHarness) open(shard, index string) *sidx {
	h.t.Helper()
	instance := createTestSIDXWithOptions(h.t, func(opts *Options) {
		opts.Metrics = h.metrics
		opts.MetricLabels = []string{"seg-1", shard, index}
	}).(*sidx)
	h.t.Cleanup(func() { require.NoError(h.t, instance.Close()) })
	return instance
}

// value returns the sample of name for one label set, and whether the series exists.
func (h *metricsHarness) value(name, shard, index string) (float64, bool) {
	h.t.Helper()
	families, err := h.reg.Gather()
	require.NoError(h.t, err)
	for _, family := range families {
		if family.GetName() != "banyandb_sidxtest_"+name {
			continue
		}
		for _, metric := range family.GetMetric() {
			got := map[string]string{}
			for _, label := range metric.GetLabel() {
				got[label.GetName()] = label.GetValue()
			}
			if got["seg"] == "seg-1" && got["shard"] == shard && got["index"] == index {
				if metric.GetGauge() != nil {
					return metric.GetGauge().GetValue(), true
				}
				return metric.GetCounter().GetValue(), true
			}
		}
	}
	return 0, false
}

func (h *metricsHarness) must(name, shard, index string) float64 {
	h.t.Helper()
	got, ok := h.value(name, shard, index)
	require.True(h.t, ok, "series %s{%s,%s} must exist", name, shard, index)
	return got
}

func (h *metricsHarness) expect(shard string, want map[string]float64) {
	h.t.Helper()
	for name, value := range want {
		require.Equal(h.t, value, h.must(name, shard, "idx"), name)
	}
}

var sidxSeries = []string{
	"mem_parts", "file_parts", "mem_elements", "file_elements", "mem_part_bytes", "file_part_bytes", "merge_running", "active_queries",
	"elements_written_total", "write_failed_total", "flush_finished_total", "flushed_parts_total", "flush_aborted_total",
	"flush_duration_seconds_total", "merge_started_total", "merge_finished_total", "merge_failed_total", "merge_aborted_total",
	"merge_duration_seconds_total", "merge_pruned_rows_total", "queries_started_total", "queries_finished_total",
	"queries_failed_total", "queries_canceled_total", "query_duration_seconds_total", "synced_parts_total", "synced_elements_total",
}

func flushAndIntroduce(t *testing.T, instance *sidx, partIDs ...uint64) {
	t.Helper()
	ids := make(map[uint64]struct{}, len(partIDs))
	for _, id := range partIDs {
		ids[id] = struct{}{}
	}
	intro, err := instance.Flush(nil, ids)
	require.NoError(t, err)
	instance.IntroduceFlushed(intro)
	intro.Release()
}

func TestMetricsHealthyIndexExportsEverySeriesAtZero(t *testing.T) {
	h := newMetricsHarness(t)
	h.open("0", "trace_id")
	for _, name := range sidxSeries {
		require.Equal(t, float64(0), h.must(name, "0", "trace_id"), name)
	}
	// An instance that was never opened has no series: missing is not zero.
	_, ok := h.value("mem_parts", "0", "other")
	require.False(t, ok)
}

func TestMetricsWritesAndSnapshotState(t *testing.T) {
	h := newMetricsHarness(t)
	instance := h.open("0", "idx")

	writeTestData(t, instance, []WriteRequest{createTestWriteRequest(1, 1, "a"), createTestWriteRequest(1, 2, "b")}, 1, 1)
	h.expect("0", map[string]float64{"elements_written_total": 2, "mem_parts": 1, "mem_elements": 2, "file_parts": 0, "file_elements": 0})
	require.Greater(t, h.must("mem_part_bytes", "0", "idx"), float64(0))
	require.Equal(t, float64(0), h.must("file_part_bytes", "0", "idx"))

	flushAndIntroduce(t, instance, 1)
	h.expect("0", map[string]float64{
		"flush_finished_total": 1, "flushed_parts_total": 1, "mem_parts": 0, "mem_elements": 0, "mem_part_bytes": 0,
		"file_parts": 1, "file_elements": 2,
	})
	require.Greater(t, h.must("file_part_bytes", "0", "idx"), float64(0))
}

func TestMetricsRejectedWritesAreFailuresNotWrites(t *testing.T) {
	h := newMetricsHarness(t)
	instance := h.open("0", "idx")

	_, err := instance.ConvertToMemPart([]WriteRequest{{SeriesID: 0, Key: 1, Data: []byte("x")}}, 1, nil, nil)
	require.Error(t, err)
	minTS, maxTS := int64(10), int64(1)
	_, err = instance.ConvertToMemPart([]WriteRequest{createTestWriteRequest(1, 1, "x")}, 1, &minTS, &maxTS)
	require.Error(t, err)
	h.expect("0", map[string]float64{"write_failed_total": 2, "elements_written_total": 0, "mem_parts": 0})
}

func TestMetricsFlushAbortedByCloseIsNotAFinishedFlush(t *testing.T) {
	h := newMetricsHarness(t)
	instance := h.open("0", "idx")
	writeTestData(t, instance, []WriteRequest{createTestWriteRequest(1, 1, "a")}, 1, 1)

	closed := make(chan struct{})
	close(closed)
	_, err := instance.Flush(closed, map[uint64]struct{}{1: {}})
	require.ErrorIs(t, err, ErrFlushInterrupted)
	h.expect("0", map[string]float64{"flush_aborted_total": 1, "flush_finished_total": 0, "flushed_parts_total": 0, "mem_parts": 1})
}

func TestMetricsMergeFinishedAbortedAndPruned(t *testing.T) {
	h := newMetricsHarness(t)
	instance := h.open("0", "idx")
	writeTestData(t, instance, []WriteRequest{createTestWriteRequest(1, 1, "drop"), createTestWriteRequest(1, 2, "keep")}, 1, 1)
	writeTestData(t, instance, []WriteRequest{createTestWriteRequest(1, 3, "drop"), createTestWriteRequest(1, 4, "drop")}, 2, 2)
	flushAndIntroduce(t, instance, 1, 2)
	h.expect("0", map[string]float64{"file_parts": 2, "file_elements": 4})
	partIDs := map[uint64]struct{}{1: {}, 2: {}}

	closed := make(chan struct{})
	close(closed)
	_, err := instance.Merge(closed, partIDs, 10, nil)
	require.ErrorIs(t, err, errClosed)
	h.expect("0", map[string]float64{
		"merge_started_total": 1, "merge_aborted_total": 1, "merge_finished_total": 0, "merge_failed_total": 0,
		"merge_running": 0, "merge_pruned_rows_total": 0,
	})

	intro, err := instance.Merge(nil, partIDs, 10, func(data []byte) bool { return string(data) != "drop" })
	require.NoError(t, err)
	h.expect("0", map[string]float64{
		"merge_started_total": 2, "merge_finished_total": 1, "merge_aborted_total": 1, "merge_running": 0, "merge_pruned_rows_total": 3,
	})
	// The merge output is not published until the caller introduces it, so the state still shows the inputs.
	h.expect("0", map[string]float64{"file_parts": 2, "file_elements": 4})
	release := instance.IntroduceMerged(intro)
	release()
	intro.Release()
	h.expect("0", map[string]float64{"file_parts": 1, "file_elements": 1})
}

func TestMetricsMergeReadFaultIsAFailure(t *testing.T) {
	h := newMetricsHarness(t)
	instance := h.open("0", "idx")
	writeTestData(t, instance, []WriteRequest{createTestWriteRequest(1, 1, "a")}, 1, 1)
	writeTestData(t, instance, []WriteRequest{createTestWriteRequest(1, 2, "b")}, 2, 2)
	flushAndIntroduce(t, instance, 1, 2)

	// Overwrite the flushed part's block data with garbage of the same length, under its open
	// readers, so the merge fails decoding the blocks it reads.
	partDir := partPath(instance.root, 1)
	entries, err := os.ReadDir(partDir)
	require.NoError(t, err)
	for _, entry := range entries {
		if entry.Name() == dataFilename || entry.Name() == primaryFilename || entry.Name() == keysFilename {
			file := filepath.Join(partDir, entry.Name())
			info, statErr := os.Stat(file)
			require.NoError(t, statErr)
			garbage := bytes.Repeat([]byte{0xff}, int(info.Size()))
			require.NoError(t, os.WriteFile(file, garbage, 0o600))
		}
	}
	_, mergeErr := instance.Merge(nil, map[uint64]struct{}{1: {}, 2: {}}, 10, nil)
	require.Error(t, mergeErr)
	require.NotErrorIs(t, mergeErr, errClosed)
	h.expect("0", map[string]float64{"merge_started_total": 1, "merge_failed_total": 1, "merge_finished_total": 0, "merge_running": 0})
}

func TestMetricsQueriesCountOutcomesAndExcludeCancellation(t *testing.T) {
	h := newMetricsHarness(t)
	instance := h.open("0", "idx")
	writeTestData(t, instance, []WriteRequest{createTestWriteRequest(1, 1, "a")}, 1, 1)

	_, err := instance.QuerySync(context.Background(), createTestQueryRequest(1))
	require.NoError(t, err)
	_, err = instance.ScanQuery(context.Background(), ScanQueryRequest{})
	require.NoError(t, err)
	resultsCh, errCh := instance.StreamingQuery(context.Background(), createTestQueryRequest(1))
	for res := range resultsCh {
		_ = res
	}
	require.NoError(t, <-errCh)
	h.expect("0", map[string]float64{"queries_started_total": 3, "queries_finished_total": 3, "active_queries": 0, "queries_canceled_total": 0})

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = instance.QuerySync(canceled, createTestQueryRequest(1))
	require.ErrorIs(t, err, context.Canceled)
	h.expect("0", map[string]float64{"queries_canceled_total": 1, "queries_failed_total": 0, "active_queries": 0})

	// An invalid request is rejected before a query starts and is not counted.
	_, err = instance.QuerySync(context.Background(), QueryRequest{})
	require.Error(t, err)
	require.Equal(t, float64(4), h.must("queries_started_total", "0", "idx"))

	instance.rec.beginQuery()(errors.New("boom"))
	h.expect("0", map[string]float64{"queries_failed_total": 1, "active_queries": 0})
}

func TestMetricsActiveQueryGaugeFollowsInFlightQuery(t *testing.T) {
	h := newMetricsHarness(t)
	instance := h.open("0", "idx")
	end := instance.rec.beginQuery()
	require.Equal(t, float64(1), h.must("active_queries", "0", "idx"))
	end(nil)
	require.Equal(t, float64(0), h.must("active_queries", "0", "idx"))
}

func TestMetricsShardsSharingLabelsAggregateAndOthersStayApart(t *testing.T) {
	h := newMetricsHarness(t)
	first := h.open("0", "idx")
	second := h.open("0", "idx")
	other := h.open("1", "idx")
	writeTestData(t, first, []WriteRequest{createTestWriteRequest(1, 1, "a")}, 1, 1)
	writeTestData(t, second, []WriteRequest{createTestWriteRequest(1, 1, "a"), createTestWriteRequest(1, 2, "b")}, 1, 1)
	writeTestData(t, other, []WriteRequest{createTestWriteRequest(1, 1, "a")}, 1, 1)
	h.expect("0", map[string]float64{"mem_parts": 2, "mem_elements": 3, "elements_written_total": 3})
	h.expect("1", map[string]float64{"mem_parts": 1, "mem_elements": 1})

	// Closing one sharer removes only its share; the series survives for the other.
	require.NoError(t, first.Close())
	h.expect("0", map[string]float64{"mem_parts": 1, "mem_elements": 2})
	// Late events from the closed instance cannot move the shared series.
	writeTestData(t, first, []WriteRequest{createTestWriteRequest(1, 9, "late")}, 1, 5)
	h.expect("0", map[string]float64{"mem_parts": 1, "mem_elements": 2})
}

func TestMetricsInFlightQuerySettlesWhenASharerCloses(t *testing.T) {
	h := newMetricsHarness(t)
	first := h.open("0", "idx")
	h.open("0", "idx")
	end := first.rec.beginQuery()
	require.NoError(t, first.Close())
	end(nil)
	require.Equal(t, float64(0), h.must("active_queries", "0", "idx"), "the closed instance must return its gauge share")
}

func TestMetricsLastCloseRemovesSeriesAndLateEventsDoNotRecreateThem(t *testing.T) {
	h := newMetricsHarness(t)
	instance := h.open("0", "idx")
	writeTestData(t, instance, []WriteRequest{createTestWriteRequest(1, 1, "a")}, 1, 1)
	rec := instance.rec
	end := rec.beginQuery()
	require.NoError(t, instance.Close())
	for _, name := range sidxSeries {
		_, ok := h.value(name, "0", "idx")
		require.False(t, ok, "%s must be removed on close", name)
	}
	end(nil)
	rec.written(5)
	rec.mergeEnded(nil, 1, 0)
	writeTestData(t, instance, []WriteRequest{createTestWriteRequest(1, 2, "b")}, 1, 2)
	for _, name := range sidxSeries {
		_, ok := h.value(name, "0", "idx")
		require.False(t, ok, "late event must not recreate %s", name)
	}
	// Closing twice is harmless.
	require.NoError(t, instance.Close())
}

func TestMetricsReopenStartsFromTheDurableStateAndZeroCounters(t *testing.T) {
	h := newMetricsHarness(t)
	root := t.TempDir()
	open := func(available []uint64) *sidx {
		opts := createTestOptions(t)
		opts.Path = root
		opts.AvailablePartIDs = available
		opts.Metrics = h.metrics
		opts.MetricLabels = []string{"seg-1", "0", "idx"}
		instance, err := NewSIDX(fs.NewLocalFileSystem(), opts)
		require.NoError(t, err)
		return instance.(*sidx)
	}
	first := open(nil)
	writeTestData(t, first, []WriteRequest{createTestWriteRequest(1, 1, "a"), createTestWriteRequest(1, 2, "b")}, 1, 1)
	flushAndIntroduce(t, first, 1)
	require.NoError(t, first.Close())
	_, ok := h.value("file_parts", "0", "idx")
	require.False(t, ok)

	second := open([]uint64{1})
	t.Cleanup(func() { require.NoError(t, second.Close()) })
	h.expect("0", map[string]float64{"file_parts": 1, "file_elements": 2, "elements_written_total": 0, "flush_finished_total": 0})
}

func TestMetricsNilMetricsIsHarmless(t *testing.T) {
	instance := createTestSIDX(t)
	writeTestData(t, instance, []WriteRequest{createTestWriteRequest(1, 1, "a")}, 1, 1)
	_, err := instance.QuerySync(context.Background(), createTestQueryRequest(1))
	require.NoError(t, err)
	require.NoError(t, instance.Close())
}

func benchmarkConvert(b *testing.B, withMetrics bool) {
	reg := prometheus.NewRegistry()
	scope := meter.NewHierarchicalScope("banyandb", "_").SubScope("sidxbench")
	opts := NewDefaultOptions()
	opts.Memory = protector.NewMemory(observability.NewBypassRegistry())
	opts.Path = b.TempDir()
	if withMetrics {
		opts.Metrics = NewMetrics(services.NewFactory(prom.NewProvider(scope, reg), nil, nil), metricLabelNames...)
		opts.MetricLabels = []string{"seg", "0", "idx"}
	}
	instance, err := NewSIDX(fs.NewLocalFileSystem(), opts)
	require.NoError(b, err)
	defer instance.Close()
	reqs := make([]WriteRequest, 64)
	for i := range reqs {
		reqs[i] = createTestWriteRequest(1, int64(i), "data")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		mp, convErr := instance.ConvertToMemPart(reqs, 1, nil, nil)
		if convErr != nil {
			b.Fatal(convErr)
		}
		ReleaseMemPart(mp)
	}
}

func BenchmarkConvertToMemPartWithoutMetrics(b *testing.B) { benchmarkConvert(b, false) }
func BenchmarkConvertToMemPartWithMetrics(b *testing.B)    { benchmarkConvert(b, true) }

// BenchmarkSyncState is the per-snapshot-replacement cost: one pass over the parts of the new snapshot.
func BenchmarkSyncState(b *testing.B) {
	for _, parts := range []int{8, 32, 128} {
		b.Run(fmt.Sprintf("parts=%d", parts), func(b *testing.B) {
			snp := &Snapshot{}
			for i := 0; i < parts; i++ {
				snp.parts = append(snp.parts, &partWrapper{p: &part{partMetadata: &partMetadata{TotalCount: 10, CompressedSizeBytes: 100}}})
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = stateOf(snp)
			}
		})
	}
}

func BenchmarkBeginQuery(b *testing.B) {
	reg := prometheus.NewRegistry()
	scope := meter.NewHierarchicalScope("banyandb", "_").SubScope("sidxbench")
	rec := NewMetrics(services.NewFactory(prom.NewProvider(scope, reg), nil, nil), metricLabelNames...).Bind("seg", "0", "idx")
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		rec.beginQuery()(nil)
	}
}

func TestMetricsMergePanicIsAFailureAndThePanicPropagates(t *testing.T) {
	h := newMetricsHarness(t)
	instance := h.open("0", "idx")
	writeTestData(t, instance, []WriteRequest{createTestWriteRequest(1, 1, "a")}, 1, 1)
	writeTestData(t, instance, []WriteRequest{createTestWriteRequest(1, 2, "b")}, 2, 2)
	flushAndIntroduce(t, instance, 1, 2)

	require.PanicsWithValue(t, "keep failed", func() {
		_, _ = instance.Merge(nil, map[uint64]struct{}{1: {}, 2: {}}, 10, func([]byte) bool { panic("keep failed") })
	})
	h.expect("0", map[string]float64{
		"merge_started_total": 1, "merge_failed_total": 1, "merge_finished_total": 0, "merge_aborted_total": 0, "merge_running": 0,
	})
}

func TestMetricsSyncedPartsAreCountedApartFromWritesAndFlushes(t *testing.T) {
	h := newMetricsHarness(t)
	sender := h.open("0", "idx")
	writeTestData(t, sender, []WriteRequest{createTestWriteRequest(1, 1, "a"), createTestWriteRequest(1, 2, "b")}, 1, 1)
	flushAndIntroduce(t, sender, 1)
	receiver := h.open("1", "idx")
	received := partPath(receiver.root, 1)
	require.NoError(t, os.CopyFS(received, os.DirFS(partPath(sender.root, 1))))

	// The way the trace table introduces a part it received.
	txn := snapshot.NewTransaction()
	transition := snapshot.NewTransition(receiver, receiver.PrepareFilePart(1, received))
	snapshot.AddTransition(txn, transition)
	txn.Commit()
	transition.Release()
	txn.Release()

	h.expect("1", map[string]float64{
		"synced_parts_total": 1, "synced_elements_total": 2, "file_parts": 1, "file_elements": 2,
		"elements_written_total": 0, "flush_finished_total": 0, "flushed_parts_total": 0,
	})
	// Later snapshots carry the part along without receiving it again.
	writeTestData(t, receiver, []WriteRequest{createTestWriteRequest(1, 3, "c")}, 2, 2)
	flushAndIntroduce(t, receiver, 2)
	h.expect("1", map[string]float64{"synced_parts_total": 1, "synced_elements_total": 2, "file_parts": 2})
	// The sender received nothing.
	h.expect("0", map[string]float64{"synced_parts_total": 0, "synced_elements_total": 0})
}

// cursorOver starts a cursor over the current snapshots of instances, as an ordered trace query does.
func cursorOver(ctx context.Context, instances ...*sidx) *QueryCursor {
	snapshots := make([]*Snapshot, 0, len(instances))
	for _, instance := range instances {
		snapshots = append(snapshots, instance.CurrentSnapshot())
	}
	return NewQueryCursor(ctx, createTestQueryRequest(1), snapshots, instances[0].pm, instances[0].l)
}

func drain(ctx context.Context, cursor *QueryCursor) (rows int, err error) {
	for {
		_, ok, err := cursor.Next(ctx)
		if err != nil || !ok {
			return rows, err
		}
		rows++
	}
}

func TestMetricsCursorQueryIsCountedOnEveryIndexItReads(t *testing.T) {
	h := newMetricsHarness(t)
	first := h.open("0", "idx")
	second := h.open("1", "idx")
	writeTestData(t, first, []WriteRequest{createTestWriteRequest(1, 1, "a")}, 1, 1)
	writeTestData(t, second, []WriteRequest{createTestWriteRequest(1, 2, "b")}, 1, 1)

	cursor := cursorOver(context.Background(), first, second)
	for _, shard := range []string{"0", "1"} {
		h.expect(shard, map[string]float64{"queries_started_total": 1, "active_queries": 1, "queries_finished_total": 0})
	}
	rows, err := drain(context.Background(), cursor)
	require.NoError(t, err)
	require.Equal(t, 2, rows)
	cursor.Close()
	cursor.Close()
	for _, shard := range []string{"0", "1"} {
		h.expect(shard, map[string]float64{
			"queries_started_total": 1, "queries_finished_total": 1, "queries_failed_total": 0, "queries_canceled_total": 0, "active_queries": 0,
		})
		require.Greater(t, h.must("query_duration_seconds_total", shard, "idx"), float64(0))
	}

	// A caller that stops early, as at a limit, finished its query.
	cursor = cursorOver(context.Background(), first)
	cursor.Close()
	h.expect("0", map[string]float64{"queries_finished_total": 2, "queries_canceled_total": 0, "active_queries": 0})
}

func TestMetricsCursorQueryCancellationAndFailure(t *testing.T) {
	h := newMetricsHarness(t)
	instance := h.open("0", "idx")
	writeTestData(t, instance, []WriteRequest{createTestWriteRequest(1, 1, "a")}, 1, 1)
	flushAndIntroduce(t, instance, 1)

	canceled, cancel := context.WithCancel(context.Background())
	cursor := cursorOver(canceled, instance)
	cancel()
	_, err := drain(canceled, cursor)
	require.ErrorIs(t, err, context.Canceled)
	cursor.Close()
	h.expect("0", map[string]float64{"queries_canceled_total": 1, "queries_failed_total": 0, "queries_finished_total": 0, "active_queries": 0})

	// Canceled while the caller was not reading the cursor.
	canceled, cancel = context.WithCancel(context.Background())
	cursor = cursorOver(canceled, instance)
	cancel()
	cursor.Close()
	h.expect("0", map[string]float64{"queries_canceled_total": 2, "queries_finished_total": 0, "active_queries": 0})

	overBudget := query.WithBudgetLease(context.Background(), &tinySIDXLease{})
	cursor = cursorOver(overBudget, instance)
	_, err = drain(overBudget, cursor)
	require.Error(t, err)
	require.NotErrorIs(t, err, context.Canceled)
	cursor.Close()
	h.expect("0", map[string]float64{"queries_failed_total": 1, "queries_finished_total": 0, "active_queries": 0})
}
