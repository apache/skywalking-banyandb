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

package trace

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

func spanTestSchema() *databasev1.Trace {
	return &databasev1.Trace{
		Metadata:         &commonv1.Metadata{Name: "segment", Group: "span-group"},
		TraceIdTagName:   "trace_id",
		SpanIdTagName:    "span_id",
		TimestampTagName: "timestamp",
		Tags: []*databasev1.TraceTagSpec{
			{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "span_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "timestamp", Type: databasev1.TagType_TAG_TYPE_TIMESTAMP},
			{Name: "svc", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "code", Type: databasev1.TagType_TAG_TYPE_INT},
		},
	}
}

func openSpanTestFixture(t *testing.T) *SpanStreamFixture {
	t.Helper()
	fixture, err := OpenSpanStreamFixture(t.TempDir(), spanTestSchema())
	require.NoError(t, err)
	t.Cleanup(fixture.Close)
	return fixture
}

func spanTestNoon() time.Time {
	now := time.Now().Local()
	return time.Date(now.Year(), now.Month(), now.Day()-1, 12, 0, 0, 0, time.Local)
}

func fixtureSpan(traceID, spanID, payload, svc string, code int64, ts time.Time) SpanStreamFixtureSpan {
	return SpanStreamFixtureSpan{
		TraceID: traceID, SpanID: spanID, Span: []byte(payload), Timestamp: ts,
		Tags: map[string]any{"svc": svc, "code": code},
	}
}

func openSpans(ctx context.Context, t *testing.T, fixture *SpanStreamFixture, traceID string, timeRange timestamp.TimeRange,
	mutate func(*model.TraceSpanQueryOptions),
) model.TraceSpanStream {
	t.Helper()
	opts := model.TraceSpanQueryOptions{Name: "segment", TraceID: traceID, TimeRange: &timeRange, Tags: []string{"svc", "code"}}
	if mutate != nil {
		mutate(&opts)
	}
	querier, ok := fixture.Trace().(SpanQuerier)
	require.True(t, ok)
	stream, err := querier.QuerySpans(ctx, opts)
	require.NoError(t, err)
	t.Cleanup(stream.Close)
	return stream
}

type drainedSpans struct {
	ids     []string
	bodies  []string
	svcs    []string
	codes   []int64
	batches []int
	end     model.TraceSpanEvent
}

func drainSpans(ctx context.Context, t *testing.T, stream model.TraceSpanStream) *drainedSpans {
	t.Helper()
	out := &drainedSpans{}
	for {
		event, err := stream.Next(ctx)
		require.NoError(t, err)
		if event.Kind == model.TraceSpanEventEndTrace {
			out.end = event
			break
		}
		batch := event.Batch
		out.ids = append(out.ids, batch.SpanIDs...)
		for _, body := range batch.Spans {
			out.bodies = append(out.bodies, string(body))
		}
		for row := range batch.SpanIDs {
			out.svcs = append(out.svcs, batch.Columns[0][row].GetStr().GetValue())
			out.codes = append(out.codes, batch.Columns[1][row].GetInt().GetValue())
		}
		out.batches = append(out.batches, len(batch.SpanIDs))
		batch.Release()
	}
	_, err := stream.Next(ctx)
	require.ErrorIs(t, err, io.EOF, "nothing follows the end event")
	return out
}

func dayRange(noon time.Time) timestamp.TimeRange {
	return timestamp.NewInclusiveTimeRange(noon.Add(-time.Hour), noon.Add(time.Hour))
}

// TestSpanStreamOverlappingPartsAndMultiSpanBlock reads a trace stored as one block with several spans and, in a second
// part overlapping it in time, one more block. The spans come in the order the readers meet the blocks.
func TestSpanStreamOverlappingPartsAndMultiSpanBlock(t *testing.T) {
	fixture := openSpanTestFixture(t)
	noon := spanTestNoon()
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{
		fixtureSpan("trace-X", "x1", "body-x1", "svc-a", 11, noon),
		fixtureSpan("trace-X", "x3", "body-x3", "svc-c", 33, noon.Add(2*time.Second)),
		fixtureSpan("trace-Y", "y1", "body-y1", "svc-y", 99, noon.Add(time.Second)),
	}))
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{
		fixtureSpan("trace-X", "x2", "body-x2", "svc-b", 22, noon.Add(time.Second)),
	}))

	ctx := context.Background()
	stream := openSpans(ctx, t, fixture, "trace-X", dayRange(noon), func(o *model.TraceSpanQueryOptions) { o.MaxBatchRows = 2 })
	got := drainSpans(ctx, t, stream)
	require.Equal(t, []string{"x1", "x3", "x2"}, got.ids)
	require.Equal(t, []string{"body-x1", "body-x3", "body-x2"}, got.bodies)
	require.Equal(t, []string{"svc-a", "svc-c", "svc-b"}, got.svcs)
	require.Equal(t, []int64{11, 33, 22}, got.codes)
	require.Equal(t, []int{2, 1}, got.batches, "a block is cut into bounded batches and a batch never spans two blocks")
	require.Equal(t, uint64(3), got.end.Spans)
	require.Equal(t, uint64(2), got.end.Batches)
}

func TestSpanStreamMissingTraceAndExcludeSpan(t *testing.T) {
	fixture := openSpanTestFixture(t)
	noon := spanTestNoon()
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{
		fixtureSpan("trace-X", "x1", "body-x1", "svc-a", 11, noon),
		{TraceID: "trace-X", SpanID: "x2", Span: []byte("body-x2"), Timestamp: noon.Add(time.Second), Tags: map[string]any{"svc": "svc-b"}},
	}))
	ctx := context.Background()

	missing := drainSpans(ctx, t, openSpans(ctx, t, fixture, "no-such-trace", dayRange(noon), nil))
	require.Empty(t, missing.ids)
	require.Equal(t, uint64(0), missing.end.Spans)

	excluded := openSpans(ctx, t, fixture, "trace-X", dayRange(noon), func(o *model.TraceSpanQueryOptions) { o.ExcludeSpan = true })
	event, err := excluded.Next(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"x1", "x2"}, event.Batch.SpanIDs)
	require.Nil(t, event.Batch.Spans, "span bodies are left out")
	require.Equal(t, "svc-a", event.Batch.Columns[0][0].GetStr().GetValue())
	require.Equal(t, int64(11), event.Batch.Columns[1][0].GetInt().GetValue())
	require.NotNil(t, event.Batch.Columns[1][1].GetNull(), "a span without the tag has an explicit null")
	event.Batch.Release()

	outside := timestamp.NewInclusiveTimeRange(noon.Add(48*time.Hour), noon.Add(49*time.Hour))
	require.Empty(t, drainSpans(ctx, t, openSpans(ctx, t, fixture, "trace-X", outside, nil)).ids, "no segment holds the range")
}

// TestSpanStreamCompletesAcrossSegments reads a trace whose spans straddle a segment boundary with a range that covers only one
// side, and still excludes a span farther than the completion window.
func TestSpanStreamCompletesAcrossSegments(t *testing.T) {
	fixture := openSpanTestFixture(t)
	now := time.Now().Local()
	boundary := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.Local).AddDate(0, 0, -10)
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{fixtureSpan("trace-S", "dayA", "body-A", "a", 1, boundary.Add(-30*time.Second))}))
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{fixtureSpan("trace-S", "dayB", "body-B", "b", 2, boundary.Add(30*time.Second))}))
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{fixtureSpan("trace-S", "dayC", "body-C", "c", 3, boundary.Add(26*time.Hour))}))

	ctx := context.Background()
	narrow := timestamp.NewTimeRange(boundary.Add(-60*time.Second), boundary, true, false)
	got := drainSpans(ctx, t, openSpans(ctx, t, fixture, "trace-S", narrow, nil))
	require.Equal(t, []string{"dayA", "dayB"}, got.ids)
	require.Equal(t, []string{"body-A", "body-B"}, got.bodies)
}

type spanTestLease struct {
	limit uint64
	used  uint64
	peak  uint64
	mu    sync.Mutex
}

func (l *spanTestLease) Charge(bytes uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.used+bytes > l.limit {
		return errors.New("lease exhausted")
	}
	l.used += bytes
	l.peak = max(l.peak, l.used)
	return nil
}

func (l *spanTestLease) Refund(bytes uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.used -= min(bytes, l.used)
}

func (l *spanTestLease) Limit() uint64 { return l.limit }

func (l *spanTestLease) Used() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.used
}

func (l *spanTestLease) Owner() any { return l }

func writeSizedBlocks(t *testing.T, fixture *SpanStreamFixture, payloadSize, blocks int) {
	t.Helper()
	noon := spanTestNoon()
	for i := 0; i < blocks; i++ {
		id := string(rune('a' + i))
		require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{
			fixtureSpan("trace-B", id, string(bytes.Repeat([]byte{byte('A' + i)}, payloadSize)), "svc-"+id, int64(i), noon.Add(time.Duration(i)*time.Second)),
		}))
	}
}

// TestSpanStreamStaysWithinASmallLease reads three blocks under a lease that holds a few of them at once, and checks that
// the charges never pass the lease, that a batch gives its charge back when released, and that nothing stays charged.
func TestSpanStreamStaysWithinASmallLease(t *testing.T) {
	fixture := openSpanTestFixture(t)
	writeSizedBlocks(t, fixture, 4<<10, 3)
	lease := &spanTestLease{limit: 64 << 10}
	ctx := query.WithBudgetLease(context.Background(), lease)
	stream := openSpans(ctx, t, fixture, "trace-B", dayRange(spanTestNoon()), nil)
	for i := 0; i < 3; i++ {
		event, err := stream.Next(ctx)
		require.NoError(t, err)
		require.Greater(t, event.Batch.Charge.Size(), uint64(4<<10), "a batch is charged for its spans")
		event.Batch.Release()
	}
	event, err := stream.Next(ctx)
	require.NoError(t, err)
	require.Equal(t, model.TraceSpanEventEndTrace, event.Kind)
	require.LessOrEqual(t, lease.peak, lease.limit)
	stream.Close()
	require.Zero(t, lease.Used(), "closing the stream returns every charge")
}

func TestSpanStreamFailsCleanlyOnAnOversizedDecodeUnit(t *testing.T) {
	fixture := openSpanTestFixture(t)
	writeSizedBlocks(t, fixture, 48<<10, 2)
	lease := &spanTestLease{limit: 32 << 10}
	ctx := query.WithBudgetLease(context.Background(), lease)
	stream := openSpans(ctx, t, fixture, "trace-B", dayRange(spanTestNoon()), nil)
	_, err := stream.Next(ctx)
	require.ErrorContains(t, err, "lease exhausted")
	_, again := stream.Next(ctx)
	require.Equal(t, err, again, "an error is final")
	stream.Close()
	require.Zero(t, lease.Used())
}

func TestSpanStreamReleasesEverythingOnCancelAndReaderPanic(t *testing.T) {
	fixture := openSpanTestFixture(t)
	writeSizedBlocks(t, fixture, 1<<10, 3)
	baseline := settledSnapshotRefs(t, fixture)

	t.Run("cancel", func(t *testing.T) {
		lease := &spanTestLease{limit: 1 << 20}
		ctx, cancel := context.WithCancel(query.WithBudgetLease(context.Background(), lease))
		stream := openSpans(ctx, t, fixture, "trace-B", dayRange(spanTestNoon()), nil)
		event, err := stream.Next(ctx)
		require.NoError(t, err)
		cancel()
		_, err = stream.Next(ctx)
		require.ErrorIs(t, err, context.Canceled)
		event.Batch.Release()
		stream.Close()
		stream.Close()
		require.Zero(t, lease.Used())
		requireSnapshotRefs(t, fixture, baseline)
	})

	t.Run("reader panic", func(t *testing.T) {
		lease := &spanTestLease{limit: 1 << 20}
		ctx := query.WithBudgetLease(context.Background(), lease)
		var reads atomic.Int32
		restore := SetSpanBlockReadHookForTest(func(int) {
			if reads.Add(1) == 2 {
				panic("corrupt block")
			}
		})
		defer restore()
		stream := openSpans(ctx, t, fixture, "trace-B", dayRange(spanTestNoon()), nil)
		event, err := stream.Next(ctx)
		require.NoError(t, err)
		event.Batch.Release()
		_, err = stream.Next(ctx)
		require.ErrorContains(t, err, "corrupt block")
		stream.Close()
		require.Zero(t, lease.Used())
		requireSnapshotRefs(t, fixture, baseline)
	})
}

// TestSpanStreamReadsBlocksOnDemand pins that a block is decoded only when a batch from it is asked for.
func TestSpanStreamReadsBlocksOnDemand(t *testing.T) {
	fixture := openSpanTestFixture(t)
	writeSizedBlocks(t, fixture, 512, 3)
	var reads atomic.Int32
	restore := SetSpanBlockReadHookForTest(func(int) { reads.Add(1) })
	defer restore()
	ctx := context.Background()
	stream := openSpans(ctx, t, fixture, "trace-B", dayRange(spanTestNoon()), nil)
	require.Zero(t, reads.Load(), "opening the stream reads no block")
	for want := int32(1); want <= 3; want++ {
		event, err := stream.Next(ctx)
		require.NoError(t, err)
		event.Batch.Release()
		require.Equal(t, want, reads.Load())
	}
}

// settledSnapshotRefs waits until the reference count stops changing; the background loops hold a snapshot for a moment
// after a part is written.
func settledSnapshotRefs(t *testing.T, fixture *SpanStreamFixture) int32 {
	t.Helper()
	last, stable := fixtureSnapshotRefs(t, fixture), 0
	for deadline := time.Now().Add(10 * time.Second); stable < 5 && time.Now().Before(deadline); {
		time.Sleep(20 * time.Millisecond)
		if now := fixtureSnapshotRefs(t, fixture); now == last {
			stable++
		} else {
			last, stable = now, 0
		}
	}
	return last
}

// requireSnapshotRefs checks that the stream gave its storage references back, allowing the background loops to let go of theirs.
func requireSnapshotRefs(t *testing.T, fixture *SpanStreamFixture, want int32) {
	t.Helper()
	require.Eventually(t, func() bool { return fixtureSnapshotRefs(t, fixture) == want }, 10*time.Second, 20*time.Millisecond,
		"the storage references are released")
}

// fixtureSnapshotRefs sums the reference counts of the snapshots of the fixture tables.
func fixtureSnapshotRefs(t *testing.T, fixture *SpanStreamFixture) int32 {
	t.Helper()
	segments, err := fixture.tsdb.SelectSegments(timestamp.NewInclusiveTimeRange(time.Now().AddDate(-1, 0, 0), time.Now().AddDate(1, 0, 0)), true)
	require.NoError(t, err)
	var refs int32
	for _, segment := range segments {
		tables, _ := segment.Tables()
		for _, table := range tables {
			if s := table.currentSnapshot(); s != nil {
				refs += atomic.LoadInt32(&s.ref) - 1
				s.decRef()
			}
		}
		segment.DecRef()
	}
	return refs
}

func addOneBlockTrace(t *testing.T, fixture *SpanStreamFixture, traceID string, rows int, bodySize int) time.Time {
	t.Helper()
	noon := spanTestNoon()
	spans := make([]SpanStreamFixtureSpan, 0, rows)
	for i := 0; i < rows; i++ {
		spans = append(spans, fixtureSpan(traceID, fmt.Sprintf("s%d", i), strings.Repeat(string(rune('a'+i)), bodySize),
			fmt.Sprintf("svc-%d", i), int64(100+i), noon.Add(time.Duration(i)*time.Second)))
	}
	require.NoError(t, fixture.AddPart(spans))
	return noon
}

// TestSpanStreamCutsABlockIntoBatchesByRows reads one block of five spans with a row limit of two, so the limit cuts inside the
// block, and requires every span once, in order, with the batch sizes the limit implies.
func TestSpanStreamCutsABlockIntoBatchesByRows(t *testing.T) {
	fixture := openSpanTestFixture(t)
	noon := addOneBlockTrace(t, fixture, "trace-rows", 5, 8)
	ctx := context.Background()
	stream := openSpans(ctx, t, fixture, "trace-rows", dayRange(noon), func(o *model.TraceSpanQueryOptions) { o.MaxBatchRows = 2 })
	got := drainSpans(ctx, t, stream)
	require.Equal(t, []int{2, 2, 1}, got.batches)
	require.Equal(t, []string{"s0", "s1", "s2", "s3", "s4"}, got.ids)
	require.Equal(t, []string{"aaaaaaaa", "bbbbbbbb", "cccccccc", "dddddddd", "eeeeeeee"}, got.bodies)
	require.Equal(t, []string{"svc-0", "svc-1", "svc-2", "svc-3", "svc-4"}, got.svcs)
	require.Equal(t, []int64{100, 101, 102, 103, 104}, got.codes)
	require.Equal(t, uint64(5), got.end.Spans)
	require.Equal(t, uint64(3), got.end.Batches)
}

// TestSpanStreamCutsABlockIntoBatchesByBytes reads one block of four 1000-byte spans. A byte limit that fits two of them cuts
// every batch at two rows, and a limit smaller than one row still hands out one row at a time.
func TestSpanStreamCutsABlockIntoBatchesByBytes(t *testing.T) {
	fixture := openSpanTestFixture(t)
	noon := addOneBlockTrace(t, fixture, "trace-bytes", 4, 1000)
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		expected []int
		limit    uint64
	}{
		{name: "two rows fit", expected: []int{2, 2}, limit: 3000},
		{name: "one oversized row at a time", expected: []int{1, 1, 1, 1}, limit: 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stream := openSpans(ctx, t, fixture, "trace-bytes", dayRange(noon), func(o *model.TraceSpanQueryOptions) { o.MaxBatchBytes = tc.limit })
			got := drainSpans(ctx, t, stream)
			require.Equal(t, tc.expected, got.batches)
			require.Equal(t, []string{"s0", "s1", "s2", "s3"}, got.ids)
			require.Equal(t, []int64{100, 101, 102, 103}, got.codes)
			require.Equal(t, strings.Repeat("c", 1000), got.bodies[2])
			require.Equal(t, uint64(4), got.end.Spans)
		})
	}
}

// TestSpanStreamReadsACompactedTrace stores one trace in three parts, lets the storage compact them into one part, and reads
// the trace back. The spans, payloads and projected columns are the literal values the parts were written with.
func TestSpanStreamReadsACompactedTrace(t *testing.T) {
	fixture, err := OpenCompactingSpanStreamFixture(t.TempDir(), spanTestSchema())
	require.NoError(t, err)
	t.Cleanup(fixture.Close)
	noon := spanTestNoon()
	for i := 0; i < 3; i++ {
		require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{
			fixtureSpan("trace-C", fmt.Sprintf("c%d", i+1), fmt.Sprintf("payload-c%d", i+1), fmt.Sprintf("svc-%d", i+1), int64(10*(i+1)), noon.Add(time.Duration(i)*time.Second)),
			fixtureSpan("trace-other", fmt.Sprintf("o%d", i+1), "other", "svc-o", -1, noon.Add(time.Duration(i)*time.Second)),
		}))
	}
	require.NoError(t, fixture.WaitForParts(1))
	ctx := context.Background()
	got := drainSpans(ctx, t, openSpans(ctx, t, fixture, "trace-C", dayRange(noon), nil))
	// A merge writes the spans of one trace newest first, so the compacted layout reverses the arrival order.
	require.Equal(t, []string{"c3", "c2", "c1"}, got.ids)
	require.Equal(t, []string{"payload-c3", "payload-c2", "payload-c1"}, got.bodies)
	require.Equal(t, []string{"svc-3", "svc-2", "svc-1"}, got.svcs)
	require.Equal(t, []int64{30, 20, 10}, got.codes)
	require.Equal(t, uint64(3), got.end.Spans)
}
