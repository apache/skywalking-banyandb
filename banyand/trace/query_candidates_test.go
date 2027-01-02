// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package trace

import (
	"cmp"
	"context"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

const (
	candidatesPerDay = 16
	// candidateIDLength is long enough to tell the charge for a buffered ID from the other charges of a query.
	candidateIDLength = 1024
)

type candidate struct {
	id  string
	key int64
}

func pendingCandidates(source *orderedTraceSource) []candidate {
	candidates := make([]candidate, 0, len(source.pending))
	for _, selected := range source.pending {
		candidates = append(candidates, candidate{id: selected.id, key: selected.key})
	}
	return candidates
}

// openCandidateSource opens the ordered source of q on the given series. maxBatchSize is the raw row limit of the index
// request. The returned function releases the source and its segments.
func openCandidateSource(ctx context.Context, t *testing.T, f *orderedFixture, q orderedQuery, maxBatchSize int,
	series ...common.SeriesID,
) (*orderedTraceSource, func()) {
	t.Helper()
	segments, err := f.tsdb.SelectSegments(q.timeRange, true)
	require.NoError(t, err)
	tables := collectTables(segments)
	options := f.options(q)
	qo := queryOptions{
		TraceQueryOptions: options, schemaTagTypes: map[string]pbv1.ValueType{"strTag": pbv1.ValueTypeStr, "timestamp": pbv1.ValueTypeTimestamp},
		seriesToEntity: make(map[common.SeriesID][]*modelv1.TagValue), incremental: query.IncrementalResults(ctx),
	}
	for _, id := range series {
		qo.seriesToEntity[id] = nil
	}
	instances, req, _, err := f.tr.prepareSIDXStreaming(options, qo, tables)
	require.NoError(t, err)
	req.MaxBatchSize = maxBatchSize
	source, err := f.tr.newOrderedTraceSource(ctx, tables, qo, instances, req, q.limit, f.tsdb, segments, q.timeRange)
	require.NoError(t, err)
	return source, sync.OnceFunc(func() {
		source.release(ctx)
		for _, segment := range segments {
			segment.DecRef()
		}
	})
}

// writeCandidateDays writes one-span traces, a part for each day, and returns them in ascending order.
func writeCandidateDays(t *testing.T, f *orderedFixture, perDay int) ([]candidate, timestamp.TimeRange) {
	t.Helper()
	var written []candidate
	for day := range 2 {
		spans := make([]orderedSpan, 0, perDay)
		for i := range perDay {
			at := f.boundary.AddDate(0, 0, day).Add(time.Hour + time.Duration(i)*time.Second)
			id := fmt.Sprintf("trace-%d-%04d-", day, i)
			id += strings.Repeat("x", candidateIDLength-len(id))
			spans = append(spans, orderedSpan{traceID: id, spanID: fmt.Sprintf("span-%d-%d", day, i), at: at, series: 1})
			written = append(written, candidate{id: id, key: at.UnixNano()})
		}
		f.write(t, spans)
	}
	return written, timestamp.NewInclusiveTimeRange(f.boundary, f.boundary.Add(47*time.Hour))
}

// chargeRecorder is a budget that remembers what was used before the last charge.
type chargeRecorder struct {
	countingLease
	before uint64
}

func (l *chargeRecorder) Charge(bytes uint64) error {
	l.before = l.used
	return l.countingLease.Charge(bytes)
}

func (l *chargeRecorder) Owner() any { return l }

// takeWindow returns the traces of a window and gives up its cursors and their charge.
func takeWindow(batch *scanBatch) []candidate {
	traces := make([]candidate, 0, len(batch.traceIDsOrder))
	for _, id := range batch.traceIDsOrder {
		traces = append(traces, candidate{id: id, key: batch.keys[id]})
	}
	releaseBlockCursorList(batch.cursors)
	batch.charge.Release()
	return traces
}

// secondWindowBarrier holds the index rows behind the first window of candidates back until open is called. crossed is closed
// when the first of them is reached. The caller must call open, or a read behind the barrier never returns.
func secondWindowBarrier() (filter *rowCounter, crossed <-chan struct{}, open func()) {
	barrier, reached := make(chan struct{}), make(chan struct{})
	filter = &rowCounter{onRow: func(row int) {
		if row <= candidatesPerDay {
			return
		}
		if row == candidatesPerDay+1 {
			close(reached)
		}
		<-barrier
	}}
	return filter, reached, sync.OnceFunc(func() { close(barrier) })
}

// Reading the IDs of the first window neither reads the index of the next one nor opens a payload cursor. The candidates are
// charged to the query while their blocks are looked up.
func TestTraceCandidatesYieldTheFirstWindowBeforeTheNext(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	written, timeRange := writeCandidateDays(t, fixture, candidatesPerDay)
	requireReleased := fixture.settle(t, timeRange)
	for _, desc := range []bool{false, true} {
		t.Run(fmt.Sprintf("desc=%t", desc), func(t *testing.T) {
			expected := slices.Clone(written)
			if desc {
				slices.Reverse(expected)
			}
			filter, crossed, openBarrier := secondWindowBarrier()
			// A failed assertion must not leave the second window waiting.
			defer openBarrier()
			lease := &countingLease{limit: 1 << 30}
			ctx := query.WithIncrementalResults(query.WithBudgetLease(context.Background(), lease))
			cursorRefs := blockCursorPool.RefsCount()
			source, release := openCandidateSource(ctx, t, fixture,
				orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, filter: filter, desc: desc}, 0, 1)
			defer release()

			first := make(chan error, 1)
			run.Go(ctx, "first-window", nil, func(ctx context.Context) { first <- source.selectTraces(ctx, candidatesPerDay) })
			select {
			case err := <-first:
				require.NoError(t, err)
			case <-crossed:
				openBarrier()
				<-first
				t.Fatal("the first window waits for the second one")
			}
			require.Equal(t, expected[:candidatesPerDay], pendingCandidates(source))
			require.Equal(t, cursorRefs, blockCursorPool.RefsCount(), "candidates open no payload cursor")

			second := make(chan error, 1)
			run.Go(ctx, "second-window", nil, func(ctx context.Context) { second <- source.selectTraces(ctx, 2*candidatesPerDay) })
			select {
			case <-crossed:
			case err := <-second:
				t.Fatalf("the second window did not wait for the barrier: %v", err)
			}
			openBarrier()
			require.NoError(t, <-second)
			require.Equal(t, expected, pendingCandidates(source))
			require.Equal(t, cursorRefs, blockCursorPool.RefsCount())
			release()
			require.Zero(t, lease.Used())

			// One window with all the traces. The limit ends the index, so its blocks are given up before the payload is charged,
			// and what is left then are the candidates and the duplicate state.
			recorder := &chargeRecorder{countingLease: countingLease{limit: 1 << 30}}
			ctx = query.WithIncrementalResults(query.WithBudgetLease(context.Background(), recorder))
			whole, releaseWhole := openCandidateSource(ctx, t, fixture,
				orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, desc: desc, limit: len(expected)}, 0, 1)
			defer releaseWhole()
			batch, err := whole.next(ctx)
			require.NoError(t, err)
			require.Equal(t, expected, takeWindow(batch))
			require.GreaterOrEqual(t, recorder.before, uint64(len(expected))*(candidateIDLength+8+seenTraceBytes),
				"the buffered IDs and keys are charged")
			releaseWhole()
			require.Zero(t, recorder.Used())
		})
	}
	requireReleased(t)
}

// The ordered source opens the payload cursors of the traces of a window only, and returns it before it reads the index of the
// next one.
func TestTraceCandidatesWindowOpensItsPayloadCursorsOnly(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	written, timeRange := writeCandidateDays(t, fixture, candidatesPerDay)
	requireReleased := fixture.settle(t, timeRange)
	for _, desc := range []bool{false, true} {
		t.Run(fmt.Sprintf("desc=%t", desc), func(t *testing.T) {
			expected := slices.Clone(written)
			if desc {
				slices.Reverse(expected)
			}
			filter, crossed, openBarrier := secondWindowBarrier()
			defer openBarrier()
			lease := &countingLease{limit: 1 << 30}
			ctx := query.WithIncrementalResults(query.WithBudgetLease(context.Background(), lease))
			cursorRefs := blockCursorPool.RefsCount()
			source, release := openCandidateSource(ctx, t, fixture,
				orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, filter: filter, desc: desc}, 0, 1)
			defer release()
			source.window = candidatesPerDay

			type result struct {
				batch *scanBatch
				err   error
			}
			first := make(chan result, 1)
			run.Go(ctx, "first-window", nil, func(ctx context.Context) {
				batch, err := source.next(ctx)
				first <- result{batch, err}
			})
			var got result
			select {
			case got = <-first:
				require.NoError(t, got.err)
			case <-crossed:
				openBarrier()
				<-first
				t.Fatal("the first window waits for the second one")
			}
			require.Equal(t, cursorRefs+candidatesPerDay, blockCursorPool.RefsCount(), "only the window opens payload cursors")
			traces := takeWindow(got.batch)
			require.Equal(t, expected[:candidatesPerDay], traces)

			second := make(chan result, 1)
			run.Go(ctx, "second-window", nil, func(ctx context.Context) {
				batch, err := source.next(ctx)
				second <- result{batch, err}
			})
			select {
			case <-crossed:
			case got = <-second:
				t.Fatalf("the second window did not wait for the barrier: %v", got.err)
			}
			openBarrier()
			got = <-second
			require.NoError(t, got.err)
			require.Equal(t, expected, append(traces, takeWindow(got.batch)...))
			require.Equal(t, cursorRefs, blockCursorPool.RefsCount())
			release()
			require.Zero(t, lease.Used())
		})
	}
	requireReleased(t)
}

// Drained candidates are the traces of the data, each once, ordered by their first key in the direction of the query,
// whatever the raw row limit of the index request.
func TestTraceCandidatesMatchTheData(t *testing.T) {
	random := rand.New(rand.NewSource(14472)) //nolint:gosec // a reproducible sequence
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	const traceCount, days = 200, 3
	spans := make(map[string][]orderedSpan)
	var parts [6][]orderedSpan
	next := 0
	for n := range traceCount {
		id := fmt.Sprintf("trace-%03d", n)
		for s := range 1 + random.Intn(6) {
			next++
			span := orderedSpan{
				traceID: id, spanID: fmt.Sprintf("%s-%d", id, s), series: common.SeriesID(1 + random.Intn(3)), duration: int64(random.Intn(40)),
				// Several traces share each timestamp.
				at: fixture.boundary.AddDate(0, 0, random.Intn(days)).Add(time.Duration(random.Intn(100)) * time.Minute),
			}
			spans[id] = append(spans[id], span)
			part := next % len(parts)
			parts[part] = append(parts[part], span)
		}
	}
	for _, part := range parts {
		fixture.write(t, part)
	}
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.AddDate(0, 0, days).Add(-time.Second))
	// The parts are merged before the queries, so index blocks hold several rows of a trace.
	fixture.settle(t, timeRange)
	for _, name := range []string{orderedTimestampIndex, orderedDurationIndex} {
		for _, desc := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/desc=%t", name, desc), func(t *testing.T) {
				compare := func(a, b int64) int {
					if desc {
						return cmp.Compare(b, a)
					}
					return cmp.Compare(a, b)
				}
				var want []candidate
				for id, all := range spans {
					keys := make([]int64, 0, len(all))
					for _, span := range all {
						if name == orderedTimestampIndex {
							keys = append(keys, span.at.UnixNano())
						} else {
							keys = append(keys, span.duration)
						}
					}
					want = append(want, candidate{id: id, key: slices.MinFunc(keys, compare)})
				}
				slices.SortFunc(want, func(a, b candidate) int { return compare(a.key, b.key) })
				keysOf := func(candidates []candidate) []int64 {
					keys := make([]int64, 0, len(candidates))
					for _, c := range candidates {
						keys = append(keys, c.key)
					}
					return keys
				}
				q := orderedQuery{index: name, timeRange: timeRange, desc: desc}

				// Candidates only, pulled 7 more at a time.
				source, release := openCandidateSource(context.Background(), t, fixture, q, 1, 1, 2, 3)
				defer release()
				for size := 7; size <= traceCount+7; size += 7 {
					require.NoError(t, source.selectTraces(context.Background(), size))
					require.Len(t, source.pending, min(size, traceCount))
				}
				got := pendingCandidates(source)
				require.Equal(t, keysOf(want), keysOf(got))
				require.ElementsMatch(t, want, got)

				// Windows that are consumed, so that repeated hits meet traces of earlier windows.
				windowed, releaseWindowed := openCandidateSource(context.Background(), t, fixture, q, 1, 1, 2, 3)
				defer releaseWindowed()
				windowed.window = 7
				got = got[:0]
				for !windowed.done {
					batch, err := windowed.next(context.Background())
					require.NoError(t, err)
					for _, id := range batch.traceIDsOrder {
						got = append(got, candidate{id: id, key: batch.keys[id]})
					}
					releaseBlockCursorList(batch.cursors)
				}
				require.Equal(t, keysOf(want), keysOf(got))
				require.ElementsMatch(t, want, got)

				// The limit of the ordered source counts traces, not index rows.
				q.limit = 9
				limited, releaseLimited := openCandidateSource(context.Background(), t, fixture, q, 9, 1, 2, 3)
				defer releaseLimited()
				require.NoError(t, limited.selectTraces(context.Background(), traceCount))
				require.Equal(t, keysOf(want[:9]), keysOf(pendingCandidates(limited)))
			})
		}
	}
}

// A part with several spans of a trace in one series keeps the key the query meets first.
func TestTraceCandidatesKeepTheFirstKeyOfATrace(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	span := func(traceID, spanID string, minute int) orderedSpan {
		return orderedSpan{traceID: traceID, spanID: spanID, series: 1, duration: int64(minute), at: fixture.boundary.Add(time.Duration(minute) * time.Minute)}
	}
	fixture.write(t, []orderedSpan{span("a", "a1", 1), span("b", "b1", 2), span("a", "a3", 3)})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(time.Hour))
	at := func(minute int) int64 { return fixture.boundary.Add(time.Duration(minute) * time.Minute).UnixNano() }
	for _, tc := range []struct {
		index string
		want  []candidate
		desc  bool
	}{
		{index: orderedTimestampIndex, want: []candidate{{id: "a", key: at(1)}, {id: "b", key: at(2)}}},
		{index: orderedTimestampIndex, desc: true, want: []candidate{{id: "a", key: at(3)}, {id: "b", key: at(2)}}},
		{index: orderedDurationIndex, want: []candidate{{id: "a", key: 1}, {id: "b", key: 2}}},
		{index: orderedDurationIndex, desc: true, want: []candidate{{id: "a", key: 3}, {id: "b", key: 2}}},
	} {
		t.Run(fmt.Sprintf("%s/desc=%t", tc.index, tc.desc), func(t *testing.T) {
			source, release := openCandidateSource(context.Background(), t, fixture,
				orderedQuery{index: tc.index, timeRange: timeRange, desc: tc.desc}, 0, 1)
			defer release()
			require.NoError(t, source.selectTraces(context.Background(), len(tc.want)))
			require.Equal(t, tc.want, pendingCandidates(source))
		})
	}
}

// A closed source selects nothing more, does not report its end as success and holds nothing.
func TestTraceCandidatesStopOnClose(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	_, timeRange := writeCandidateDays(t, fixture, candidatesPerDay)
	requireReleased := fixture.settle(t, timeRange)
	filter := &rowCounter{}
	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, filter: filter}, 0, 1)
	require.NoError(t, source.selectTraces(ctx, candidatesPerDay))
	require.Equal(t, candidatesPerDay, filter.rows, "only the first window was read")
	release()
	require.Error(t, source.selectTraces(ctx, 2*candidatesPerDay))
	require.Equal(t, candidatesPerDay, filter.rows)
	require.Zero(t, lease.Used())
	requireReleased(t)
}

// Cancellation stops the selection, also of rows that are already loaded, and releases what the candidates hold.
func TestTraceCandidatesStopOnCancel(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	_, timeRange := writeCandidateDays(t, fixture, candidatesPerDay)
	requireReleased := fixture.settle(t, timeRange)
	filter := &rowCounter{}
	lease := &countingLease{limit: 1 << 30}
	ctx, cancel := context.WithCancel(query.WithBudgetLease(context.Background(), lease))
	defer cancel()
	source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, filter: filter}, 0, 1)
	view := lease.Used()
	require.NoError(t, source.selectTraces(ctx, candidatesPerDay/2))
	cancel()
	require.ErrorIs(t, source.selectTraces(ctx, candidatesPerDay), context.Canceled)
	require.Equal(t, view, lease.Used(), "only the view stays charged")
	require.ErrorIs(t, source.selectTraces(context.WithoutCancel(ctx), candidatesPerDay), context.Canceled, "the failure stays")
	require.Equal(t, candidatesPerDay, filter.rows)
	release()
	require.Zero(t, lease.Used())
	requireReleased(t)
}

// An index failure after the first window is reported each time and never looks like the end of the candidates.
func TestTraceCandidatesReportIndexFailures(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	_, timeRange := writeCandidateDays(t, fixture, candidatesPerDay)
	requireReleased := fixture.settle(t, timeRange)
	memory := &shrinkingMemory{available: 1 << 30}
	fixture.tr.pm = memory
	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
	view := lease.Used()
	require.NoError(t, source.selectTraces(ctx, candidatesPerDay))
	memory.available = 1
	for range 2 {
		require.ErrorContains(t, source.selectTraces(ctx, 2*candidatesPerDay), "quota")
		require.Equal(t, view, lease.Used(), "only the view stays charged")
	}
	release()
	require.Zero(t, lease.Used())
	requireReleased(t)
}

// However many traces match, only a window of candidates is buffered. The duplicate state is charged apart from it.
func TestTraceCandidatesHoldOnlyOneWindow(t *testing.T) {
	for _, perDay := range []int{5 * candidatesPerDay, 20 * candidatesPerDay} {
		t.Run(fmt.Sprintf("traces=%d", 2*perDay), func(t *testing.T) {
			fixture := newOrderedFixture(t)
			defer fixture.cleanup()
			written, timeRange := writeCandidateDays(t, fixture, perDay)
			requireReleased := fixture.settle(t, timeRange)
			lease := &countingLease{limit: 1 << 30}
			ctx := query.WithBudgetLease(context.Background(), lease)
			source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
			view := lease.Used()
			source.window = candidatesPerDay
			traces := 0
			for !source.done {
				batch, err := source.next(ctx)
				require.NoError(t, err)
				traces += len(batch.traceIDsOrder)
				releaseBlockCursorList(batch.cursors)
				require.Empty(t, source.pending)
				require.LessOrEqual(t, cap(source.pending), 2*candidatesPerDay)
			}
			require.Equal(t, len(written), traces)
			// Payload blocks tell the source when a trace ends, so the duplicate state does not grow with the matches either.
			require.LessOrEqual(t, source.seen.slots, 2*candidatesPerDay)
			require.LessOrEqual(t, cap(source.seen.ends), 4*candidatesPerDay)
			require.Equal(t, seenTracesCharge(source.seen), source.seen.charged)
			require.Equal(t, view+source.seen.charged, lease.Used(), "no consumed candidate stays charged")
			release()
			require.Zero(t, lease.Used())
			requireReleased(t)
		})
	}
}

// refusingLease refuses the charges that refuse picks.
type refusingLease struct {
	refuse func(bytes uint64) bool
	countingLease
}

func (l *refusingLease) Charge(bytes uint64) error {
	if l.refuse(bytes) {
		return fmt.Errorf("refused %d bytes", bytes)
	}
	return l.countingLease.Charge(bytes)
}

func (l *refusingLease) Owner() any { return l }

// A refused charge for a candidate or for the duplicate state fails the selection for good. Only the view stays charged, until
// the source is released.
func TestTraceCandidatesFailWithoutBudget(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	_, timeRange := writeCandidateDays(t, fixture, candidatesPerDay)
	requireReleased := fixture.settle(t, timeRange)
	for name, refused := range map[string]func(uint64) bool{
		"candidate": func(bytes uint64) bool { return bytes == candidateBytes },
		"duplicate": func(bytes uint64) bool { return bytes >= candidateIDLength && bytes < 2*candidateIDLength },
	} {
		t.Run(name, func(t *testing.T) {
			matched := 0
			lease := &refusingLease{countingLease: countingLease{limit: 1 << 30}, refuse: func(bytes uint64) bool {
				if refused(bytes) {
					matched++
				}
				return matched > candidatesPerDay/2
			}}
			ctx := query.WithBudgetLease(context.Background(), lease)
			source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
			view := lease.Used()
			defer release()
			for range 2 {
				require.ErrorContains(t, source.selectTraces(ctx, candidatesPerDay), "refused")
				require.Equal(t, view, lease.Used(), "only the view stays charged")
				require.Empty(t, source.pending)
			}
			release()
			require.Zero(t, lease.Used())
		})
	}
	requireReleased(t)
}
