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
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/logical"
	logicaltrace "github.com/apache/skywalking-banyandb/pkg/query/logical/trace"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// qualifiedPull pulls the next qualified trace.
type qualifiedPull = func(context.Context) (selectedTrace, bool, error)

// qualification returns the qualification step over the candidates of source.
func qualification(t *testing.T, source *orderedTraceSource, spanIDs, tags []string) qualifiedPull {
	t.Helper()
	qualifier, ok := any(source).(interface {
		qualifiedTraces(spanIDs, tags []string) func(context.Context) (selectedTrace, bool, error)
	})
	require.True(t, ok, "the ordered candidates have no qualification step")
	return qualifier.qualifiedTraces(spanIDs, tags)
}

func drainQualified(ctx context.Context, t *testing.T, next qualifiedPull) []candidate {
	t.Helper()
	got := make([]candidate, 0)
	for {
		selected, found, err := next(ctx)
		require.NoError(t, err)
		if !found {
			return got
		}
		got = append(got, candidate{id: selected.id, key: selected.key})
	}
}

// recordingTrace remembers the options the planner asks the storage with.
type recordingTrace struct {
	*trace
	options model.TraceQueryOptions
}

func (r *recordingTrace) Query(ctx context.Context, options model.TraceQueryOptions) (model.TraceQueryResult, error) {
	r.options = options
	return r.trace.Query(ctx, options)
}

// existingQuery runs criteria through the logical plan. It returns the traces of the plan and what the plan asked the storage.
func existingQuery(t *testing.T, f *orderedFixture, criteria *modelv1.Criteria, indexName string, desc bool,
	timeRange timestamp.TimeRange,
) ([]candidate, model.TraceQueryOptions) {
	t.Helper()
	schema, err := logicaltrace.BuildSchema(f.tr.schema, f.tr.GetIndexRules())
	require.NoError(t, err)
	order := &modelv1.QueryOrder{IndexRuleName: indexName, Sort: modelv1.Sort_SORT_ASC}
	if desc {
		order.Sort = modelv1.Sort_SORT_DESC
	}
	recorder := &recordingTrace{trace: f.tr}
	plan, err := logicaltrace.Analyze(&tracev1.QueryRequest{
		TimeRange:     &modelv1.TimeRange{Begin: timestamppb.New(timeRange.Start), End: timestamppb.New(timeRange.End)},
		Criteria:      criteria,
		OrderBy:       order,
		Limit:         1000,
		TagProjection: []string{"strTag"},
	}, []*commonv1.Metadata{f.tr.schema.GetMetadata()}, []logical.Schema{schema}, []executor.TraceExecutionContext{recorder},
		[]string{"trace_id"}, []string{"span_id"}, []string{"timestamp"})
	require.NoError(t, err)
	executable := plan.(executor.TraceExecutable)
	defer executable.Close()
	results, err := executable.Execute(context.Background())
	require.NoError(t, err)
	traces := make([]candidate, 0)
	for {
		result, ok := results.Next()
		require.NoError(t, result.Error)
		if !ok {
			return traces, recorder.options
		}
		traces = append(traces, candidate{id: result.TID, key: result.Key})
		result.Charge.Release()
	}
}

// qualificationSource opens the ordered source of the options of a plan. The returned function releases the source and its
// segments.
func qualificationSource(ctx context.Context, t *testing.T, f *orderedFixture, options model.TraceQueryOptions) (*orderedTraceSource, func()) {
	t.Helper()
	segments, err := f.tsdb.SelectSegments(*options.TimeRange, true)
	require.NoError(t, err)
	tables := collectTables(segments)
	schemaTagTypes := make(map[string]pbv1.ValueType)
	for _, spec := range f.tr.schema.GetTags() {
		schemaTagTypes[spec.GetName()] = pbv1.TagValueSpecToValueType(spec.GetType())
	}
	qo := queryOptions{
		TraceQueryOptions: options, schemaTagTypes: schemaTagTypes,
		seriesToEntity: map[common.SeriesID][]*modelv1.TagValue{1: nil}, incremental: query.IncrementalResults(ctx),
	}
	instances, req, ordered, err := f.tr.prepareSIDXStreaming(options, qo, tables)
	require.NoError(t, err)
	require.True(t, ordered)
	source, err := f.tr.newOrderedTraceSource(ctx, tables, qo, instances, req, options.MaxTraceSize, f.tsdb, segments, *options.TimeRange)
	require.NoError(t, err)
	return source, sync.OnceFunc(func() {
		source.release(ctx)
		for _, segment := range segments {
			segment.DecRef()
		}
	})
}

// retrieve reads the spans of a selected trace from the view of the source, as the ordered query does.
func retrieve(ctx context.Context, t *testing.T, source *orderedTraceSource, selected selectedTrace) []string {
	t.Helper()
	cursors, _, err := source.t.scanTraceWindow(ctx, source.snapshots, source.qo, newTraceWindow([]selectedTrace{selected}))
	require.NoError(t, err)
	var spanIDs []string
	for _, cursor := range cursors {
		decoded := generateBlock()
		require.True(t, cursor.loadData(decoded))
		spanIDs = append(spanIDs, cursor.spanIDs...)
		releaseBlock(decoded)
		releaseBlockCursor(cursor)
	}
	return spanIDs
}

func condition(name string, op modelv1.Condition_BinaryOp, value *modelv1.TagValue) *modelv1.Criteria {
	return &modelv1.Criteria{Exp: &modelv1.Criteria_Condition{Condition: &modelv1.Condition{Name: name, Op: op, Value: value}}}
}

func spanIDIn(spanIDs ...string) *modelv1.Criteria {
	return condition("span_id", modelv1.Condition_BINARY_OP_IN, strArrTagValue(spanIDs))
}

func strTagIs(value string) *modelv1.Criteria {
	return condition("strTag", modelv1.Condition_BINARY_OP_EQ, strTagValue(value))
}

func both(left, right *modelv1.Criteria) *modelv1.Criteria {
	return &modelv1.Criteria{Exp: &modelv1.Criteria_Le{Le: &modelv1.LogicalExpression{
		Op: modelv1.LogicalExpression_LOGICAL_OP_AND, Left: left, Right: right,
	}}}
}

// countDecodes counts the blocks that are decoded from now on, and calls onDecode for each.
func countDecodes(t *testing.T, onDecode func()) *int {
	t.Helper()
	decodes := new(int)
	hook := func(int) {
		*decodes++
		if onDecode != nil {
			onDecode()
		}
	}
	spanBlockReadHook.Store(&hook)
	t.Cleanup(func() { spanBlockReadHook.Store(nil) })
	return decodes
}

// rowBarrier is a tag filter that accepts every row and holds those after the first rows back until open is called.
func rowBarrier(rows int) (filter *rowCounter, crossed <-chan struct{}, open func()) {
	barrier, reached := make(chan struct{}), make(chan struct{})
	filter = &rowCounter{onRow: func(row int) {
		if row <= rows {
			return
		}
		if row == rows+1 {
			close(reached)
		}
		<-barrier
	}}
	return filter, reached, sync.OnceFunc(func() { close(barrier) })
}

// panicAfter is a tag filter that accepts the first rows and panics on the next one.
type panicAfter struct {
	rows int
}

func (p *panicAfter) Match([]*modelv1.Tag) (bool, error) {
	if p.rows == 0 {
		panic("the filter failed")
	}
	p.rows--
	return true, nil
}

func (p *panicAfter) GetDecoder() model.TagValueDecoder { return mustDecodeTagValueAndArray }

// writeStraddlingTrace writes a trace with a span on each of two days, whose blocks are in two tables.
func writeStraddlingTrace(t *testing.T, f *orderedFixture, body string) timestamp.TimeRange {
	t.Helper()
	f.write(t, []orderedSpan{
		{traceID: "straddle", spanID: "first", tag: "ok", body: body, series: 1, duration: 1, at: f.boundary.Add(23 * time.Hour)},
		{traceID: "straddle", spanID: "second", tag: "error", body: body, series: 1, duration: 2, at: f.boundary.Add(25 * time.Hour)},
	})
	return timestamp.NewInclusiveTimeRange(f.boundary, f.boundary.Add(47*time.Hour))
}

// The qualification step yields the traces the existing query returns, in its order and with its keys, once each and one at a
// time. It reads no more than the predicate needs and holds nothing once it ends.
func TestTraceCandidateQualification(t *testing.T) {
	t.Run("matches the existing query", testQualificationParity)
	t.Run("one span of a large trace", testQualificationLargeTrace)
	t.Run("raw hits are not limited", testQualificationIgnoresTheLimit)
	t.Run("blocked later window", testQualificationBeforeTheLaterWindow)
	t.Run("reads what the predicate needs", testQualificationReads)
	t.Run("budget", testQualificationBudget)
	t.Run("cancellation and panic", testQualificationInterrupted)
	t.Run("index rows without stored spans", testQualificationWithoutStoredSpans)
	t.Run("missing and retyped predicate columns", testQualificationNullColumns)
	t.Run("a later requested span of a block", testQualificationLaterSpan)
	t.Run("mixed timestamp bounds", testQualificationMixedBounds)
}

func testQualificationParity(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	span := func(traceID, spanID, tag string, minute int) orderedSpan {
		return orderedSpan{
			traceID: traceID, spanID: spanID, tag: tag, series: 1, duration: int64(minute),
			at: fixture.boundary.Add(time.Duration(minute) * time.Minute),
		}
	}
	fixture.write(t, []orderedSpan{
		span("same", "same-a", "error", 60), span("same", "same-b", "ok", 61),
		span("split", "split-a", "ok", 62), span("split", "split-c", "error", 63),
		span("error", "error-d", "error", 64),
		span("ok", "ok-e", "ok", 65),
		span("parts", "parts-f", "ok", 66),
		span("straddle", "straddle-g", "ok", 23*60+30),
	})
	fixture.write(t, []orderedSpan{span("parts", "parts-a", "error", 59)})
	fixture.write(t, []orderedSpan{span("straddle", "straddle-a", "error", 24*60+10)})
	day := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(24*time.Hour-time.Second))
	days := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(47*time.Hour))
	requireReleased := fixture.settle(t, days)
	requested := []string{"same-a", "split-a", "parts-a", "straddle-a"}
	all := []string{"same", "split", "error", "ok", "parts", "straddle"}
	for _, tc := range []struct {
		criteria *modelv1.Criteria
		name     string
		spanIDs  []string
		tags     []string
		// traces are the traces of the two days that match.
		traces []string
	}{
		{name: "no condition", traces: all},
		{name: "tag", criteria: strTagIs("error"), tags: []string{"strTag"}, traces: []string{"same", "split", "error", "parts", "straddle"}},
		{name: "span IDs", criteria: spanIDIn(requested...), spanIDs: requested, traces: []string{"same", "split", "parts", "straddle"}},
		{
			name: "span IDs and tag on one span", criteria: both(spanIDIn(requested...), strTagIs("error")),
			spanIDs: requested, tags: []string{"strTag"}, traces: []string{"same", "parts", "straddle"},
		},
		{
			name: "span IDs and the other tag value", criteria: both(spanIDIn(requested...), strTagIs("ok")),
			spanIDs: requested, tags: []string{"strTag"}, traces: []string{"split"},
		},
		{
			name: "span ID and tag on different spans", criteria: both(spanIDIn("split-a"), strTagIs("error")),
			spanIDs: []string{"split-a"}, tags: []string{"strTag"},
		},
		{
			name: "span ID equality and tag", criteria: both(condition("span_id", modelv1.Condition_BINARY_OP_EQ, strTagValue("same-a")), strTagIs("error")),
			spanIDs: []string{"same-a"}, tags: []string{"strTag"}, traces: []string{"same"},
		},
		{name: "no span ID", criteria: spanIDIn(), spanIDs: []string{}},
	} {
		for _, indexName := range []string{orderedTimestampIndex, orderedDurationIndex} {
			for _, desc := range []bool{false, true} {
				for _, timeRange := range []timestamp.TimeRange{day, days} {
					name := fmt.Sprintf("%s/%s/desc=%t/days=%t", tc.name, indexName, desc, timeRange.End.Equal(days.End))
					t.Run(name, func(t *testing.T) {
						want, options := existingQuery(t, fixture, tc.criteria, indexName, desc, timeRange)
						if timeRange.End.Equal(days.End) {
							ids := make([]string, 0, len(want))
							for _, c := range want {
								ids = append(ids, c.id)
							}
							require.ElementsMatch(t, tc.traces, ids, "the existing query")
						}
						lease := &countingLease{limit: 1 << 30}
						ctx := query.WithBudgetLease(context.Background(), lease)
						source, release := qualificationSource(ctx, t, fixture, options)
						defer release()
						next := qualification(t, source, tc.spanIDs, tc.tags)
						require.Equal(t, want, drainQualified(ctx, t, next))
						require.Zero(t, lease.Used(), "nothing stays charged once the candidates are exhausted")
						require.Empty(t, drainQualified(ctx, t, next), "the end stays")
						release()
						require.Zero(t, lease.Used())
					})
				}
			}
		}
	}
	requireReleased(t)
}

// largeTraceSpans is the number of spans of the large trace, and matchingSpan is the only one of them tagged "error".
const (
	largeTraceSpans = 1000
	matchingSpan    = 900
)

// writeLargeTrace writes the large trace over several parts, next to a trace that matches nothing. It returns the span IDs of
// the large one.
func writeLargeTrace(t *testing.T, f *orderedFixture) ([]string, timestamp.TimeRange) {
	t.Helper()
	const perPart = 250
	var written []string
	for part := range largeTraceSpans / perPart {
		spans := make([]orderedSpan, 0, perPart+1)
		for i := range perPart {
			n := part*perPart + i + 1
			tag := "ok"
			if n == matchingSpan {
				tag = "error"
			}
			spanID := fmt.Sprintf("span-%04d", n)
			written = append(written, spanID)
			spans = append(spans, orderedSpan{
				traceID: "large", spanID: spanID, tag: tag, series: 1, duration: int64(n), at: f.boundary.Add(time.Duration(n) * time.Second),
			})
		}
		spans = append(spans, orderedSpan{
			traceID: "nonmatching", spanID: fmt.Sprintf("other-%d", part), tag: "ok", series: 1, duration: int64(part), at: f.boundary.Add(time.Hour),
		})
		f.write(t, spans)
	}
	return written, timestamp.NewInclusiveTimeRange(f.boundary, f.boundary.Add(23*time.Hour))
}

func testQualificationLargeTrace(t *testing.T) {
	spanID := fmt.Sprintf("span-%04d", matchingSpan)
	for _, tc := range []struct {
		criteria *modelv1.Criteria
		name     string
		spanIDs  []string
		tags     []string
		matches  bool
	}{
		{name: "index-resolved", criteria: strTagIs("error"), tags: []string{"strTag"}, matches: true},
		{name: "span ID", criteria: spanIDIn(spanID), spanIDs: []string{spanID}, matches: true},
		{name: "span ID and tag", criteria: both(spanIDIn(spanID), strTagIs("error")), spanIDs: []string{spanID}, tags: []string{"strTag"}, matches: true},
		{name: "no span matches", criteria: spanIDIn("missing"), spanIDs: []string{"missing"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newOrderedFixture(t)
			defer fixture.cleanup()
			written, timeRange := writeLargeTrace(t, fixture)
			require.Len(t, written, largeTraceSpans)
			requireReleased := fixture.settle(t, timeRange)
			want, options := existingQuery(t, fixture, tc.criteria, orderedTimestampIndex, false, timeRange)
			lease := &countingLease{limit: 1 << 30}
			ctx := query.WithBudgetLease(context.Background(), lease)
			source, release := qualificationSource(ctx, t, fixture, options)
			defer release()
			next := qualification(t, source, tc.spanIDs, tc.tags)
			if !tc.matches {
				require.Empty(t, want)
				require.Empty(t, drainQualified(ctx, t, next))
				release()
				require.Zero(t, lease.Used())
				requireReleased(t)
				return
			}
			require.Len(t, want, 1)
			require.Equal(t, "large", want[0].id)
			selected, found, err := next(ctx)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, want[0], candidate{id: selected.id, key: selected.key})
			require.Empty(t, drainQualified(ctx, t, next), "the trace qualifies once")
			pinned := slices.Clone(source.snapshots)
			require.NotEmpty(t, pinned)

			// A span published later is not part of the view.
			fixture.write(t, []orderedSpan{{traceID: "large", spanID: "late", series: 1, at: fixture.boundary.Add(2 * time.Hour)}})
			require.ElementsMatch(t, written, retrieve(ctx, t, source, selected))
			release()
			require.Zero(t, lease.Used())
			// A background loop of the table may still look at the retired view, so the check waits for it.
			require.Eventually(t, func() bool {
				return !slices.ContainsFunc(pinned, func(s *snapshot) bool { return atomic.LoadInt32(&s.ref) != 0 })
			}, 5*time.Second, 10*time.Millisecond, "the view that the write retired is still held")
			requireReleased(t)
		})
	}
}

func testQualificationIgnoresTheLimit(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	written, timeRange := writeCandidateDays(t, fixture, candidatesPerDay)
	requireReleased := fixture.settle(t, timeRange)
	source, release := openCandidateSource(context.Background(), t, fixture,
		orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, limit: 1}, 0, 1)
	defer release()
	next := qualification(t, source, []string{"span-0-5", "span-1-3"}, nil)
	require.Equal(t, []candidate{written[5], written[candidatesPerDay+3]}, drainQualified(context.Background(), t, next))
	release()
	requireReleased(t)
}

func testQualificationBeforeTheLaterWindow(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	written, timeRange := writeCandidateDays(t, fixture, candidatesPerDay)
	requireReleased := fixture.settle(t, timeRange)
	var firstDay []string
	for i := range candidatesPerDay {
		firstDay = append(firstDay, fmt.Sprintf("span-0-%d", i))
	}
	for _, tc := range []struct {
		name    string
		spanIDs []string
		// rows are the rows the filter sees for the traces of the first day: their index rows, and their spans when the
		// predicate is not resolved by the index.
		rows int
	}{
		{name: "index-resolved", rows: candidatesPerDay},
		{name: "residual", spanIDs: firstDay, rows: 2 * candidatesPerDay},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filter, crossed, openBarrier := rowBarrier(tc.rows)
			lease := &countingLease{limit: 1 << 30}
			ctx, cancel := context.WithCancel(query.WithBudgetLease(context.Background(), lease))
			cursorRefs := blockCursorPool.RefsCount()
			source, release := openCandidateSource(ctx, t, fixture,
				orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, filter: filter}, 0, 1)
			defer release()
			// A failed assertion must not release the source under the worker: the worker is canceled, let out of the barrier
			// and waited for first.
			var workers sync.WaitGroup
			defer func() {
				cancel()
				openBarrier()
				workers.Wait()
			}()
			next := qualification(t, source, tc.spanIDs, []string{"strTag"})

			type pulled struct {
				err      error
				selected selectedTrace
				found    bool
			}
			results := make(chan pulled, candidatesPerDay+1)
			pull := func(count int) {
				workers.Add(1)
				run.Go(ctx, "qualify", nil, func(ctx context.Context) {
					defer workers.Done()
					for range count {
						selected, found, err := next(ctx)
						results <- pulled{selected: selected, found: found, err: err}
					}
				})
			}
			pull(candidatesPerDay)
			for i := range candidatesPerDay {
				select {
				case got := <-results:
					require.NoError(t, got.err)
					require.True(t, got.found)
					require.Equal(t, written[i], candidate{id: got.selected.id, key: got.selected.key})
				case <-crossed:
					t.Fatalf("trace %d waits for the later window", i)
				}
			}

			pull(1)
			select {
			case <-crossed:
			case got := <-results:
				t.Fatalf("the later window did not wait for the barrier: %v", got.err)
			}
			cancel()
			openBarrier()
			got := <-results
			require.ErrorIs(t, got.err, context.Canceled)
			require.False(t, got.found)
			require.Zero(t, lease.Used())
			require.Equal(t, cursorRefs, blockCursorPool.RefsCount())
			release()
		})
	}
	requireReleased(t)
}

func testQualificationReads(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	timeRange := writeStraddlingTrace(t, fixture, "")
	requireReleased := fixture.settle(t, timeRange)
	for _, tc := range []struct {
		name    string
		spanIDs []string
		decodes int
		matches int
	}{
		{name: "index-resolved", matches: 1},
		{name: "a match stops the decoding", spanIDs: []string{"first", "second"}, decodes: 1, matches: 1},
		{name: "no block matches", spanIDs: []string{"missing"}, decodes: 2},
		{name: "no span can match", spanIDs: []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, release := openCandidateSource(context.Background(), t, fixture,
				orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
			defer release()
			decodes := countDecodes(t, nil)
			require.Len(t, drainQualified(context.Background(), t, qualification(t, source, tc.spanIDs, nil)), tc.matches)
			require.Equal(t, tc.decodes, *decodes)
			release()
		})
	}
	requireReleased(t)
}

func testQualificationBudget(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	const bodySize = 1 << 20
	timeRange := writeStraddlingTrace(t, fixture, strings.Repeat("prompt", bodySize/6))
	requireReleased := fixture.settle(t, timeRange)
	// pull qualifies the trace under lease and releases everything.
	pull := func(t *testing.T, lease query.BudgetLease) (bool, error) {
		t.Helper()
		ctx := query.WithBudgetLease(context.Background(), lease)
		cursorRefs := blockCursorPool.RefsCount()
		source, release := openCandidateSource(ctx, t, fixture,
			orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, filter: &rowCounter{}}, 0, 1)
		defer release()
		next := qualification(t, source, []string{"second"}, []string{"strTag"})
		_, found, err := next(ctx)
		if err != nil {
			require.Zero(t, lease.Used(), "a failure releases everything")
			_, foundAgain, again := next(ctx)
			require.False(t, foundAgain)
			require.ErrorIs(t, again, err, "the failure stays")
		}
		release()
		require.Zero(t, lease.Used())
		require.Equal(t, cursorRefs, blockCursorPool.RefsCount())
		return found, err
	}

	t.Run("span bodies are not paid for", func(t *testing.T) {
		found, err := pull(t, &countingLease{limit: bodySize / 4})
		require.NoError(t, err)
		require.True(t, found)
	})
	t.Run("low credit", func(t *testing.T) {
		found, err := pull(t, &countingLease{limit: 16 << 10})
		require.ErrorContains(t, err, "over the limit")
		require.False(t, found)
	})
	t.Run("any charge can be refused", func(t *testing.T) {
		failures := 0
		for refused := 1; ; refused++ {
			charges := 0
			found, err := pull(t, &refusingLease{countingLease: countingLease{limit: 1 << 30}, refuse: func(uint64) bool {
				charges++
				return charges == refused
			}})
			if err != nil {
				require.ErrorContains(t, err, "refused")
				require.False(t, found)
				failures++
				continue
			}
			require.True(t, found)
			require.Less(t, charges, refused, "the pull went on after charge %d was refused", refused)
			break
		}
		// The candidate, and for each of the two blocks at least its metadata, its decode and the values of the matched row.
		require.Greater(t, failures, 5)
	})
	requireReleased(t)
	t.Run("predicate values expand beyond the decoder bound", testQualificationExpandingValues)
}

// A predicate column is stored compressed, so what it takes is known only as it is decoded. The decoder is bound to what the
// lease has left, and refuses the expansion as a budget failure.
func testQualificationExpandingValues(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	const rows, valueBytes = 300, 8 << 10
	at := fixture.boundary.Add(time.Hour)
	data := &traces{}
	for row := range rows {
		value := fmt.Appendf(nil, "%04d%s", row, strings.Repeat("x", valueBytes))
		appendSpan(data, "expanding", fmt.Sprintf("span-%04d", row), at, strTagColumn(value))
	}
	addIndexed(t, fixture, memPartOfTraces(data), []orderedSpan{{traceID: "expanding", tag: "x", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	requireReleased := fixture.settle(t, timeRange)

	// The stored block fits the lease many times over, the decoded values do not.
	lease := &countingLease{limit: 1 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	cursorRefs := blockCursorPool.RefsCount()
	source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
	defer release()
	decodes := countDecodes(t, nil)
	next := qualification(t, source, []string{"span-0000"}, []string{"strTag"})
	_, found, err := next(ctx)
	require.ErrorIs(t, err, vectorized.ErrMemoryBudgetExceeded)
	require.False(t, found)
	require.Equal(t, 1, *decodes)
	require.Zero(t, lease.Used())
	require.Equal(t, cursorRefs, blockCursorPool.RefsCount())
	_, found, again := next(ctx)
	require.ErrorIs(t, again, err, "the failure stays")
	require.False(t, found)
	release()
	requireReleased(t)
}

func testQualificationInterrupted(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	timeRange := writeStraddlingTrace(t, fixture, "")
	requireReleased := fixture.settle(t, timeRange)

	t.Run("cancellation during a decode", func(t *testing.T) {
		lease := &countingLease{limit: 1 << 30}
		ctx, cancel := context.WithCancel(query.WithBudgetLease(context.Background(), lease))
		defer cancel()
		cursorRefs := blockCursorPool.RefsCount()
		source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
		defer release()
		decodes := countDecodes(t, cancel)
		_, found, err := qualification(t, source, []string{"first"}, nil)(ctx)
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, found)
		require.Equal(t, 1, *decodes)
		require.Zero(t, lease.Used())
		require.Equal(t, cursorRefs, blockCursorPool.RefsCount())
		release()
	})
	t.Run("panic while matching", func(t *testing.T) {
		lease := &countingLease{limit: 1 << 30}
		ctx := query.WithBudgetLease(context.Background(), lease)
		cursorRefs := blockCursorPool.RefsCount()
		// The filter sees the index row of the candidate before its span.
		source, release := openCandidateSource(ctx, t, fixture,
			orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, filter: &panicAfter{rows: 1}}, 0, 1)
		defer release()
		_, found, err := qualification(t, source, []string{"first"}, []string{"strTag"})(ctx)
		require.ErrorContains(t, err, "the filter failed")
		require.False(t, found)
		require.Zero(t, lease.Used())
		require.Equal(t, cursorRefs, blockCursorPool.RefsCount())
		release()
	})
	t.Run("filter error while matching", func(t *testing.T) {
		errFilter := errors.New("the filter cannot match the span")
		lease := &countingLease{limit: 1 << 30}
		ctx := query.WithBudgetLease(context.Background(), lease)
		cursorRefs := blockCursorPool.RefsCount()
		// The filter accepts the index row of the candidate and fails on its span.
		source, release := openCandidateSource(ctx, t, fixture,
			orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, filter: &failingAfter{rows: 1, err: errFilter}}, 0, 1)
		defer release()
		next := qualification(t, source, []string{"first"}, []string{"strTag"})
		_, found, err := next(ctx)
		require.ErrorIs(t, err, errFilter)
		require.ErrorContains(t, err, "qualify trace straddle", "the failure is that of the span, not of an index row")
		require.False(t, found)
		require.Zero(t, lease.Used())
		require.Equal(t, cursorRefs, blockCursorPool.RefsCount())
		_, found, err = next(ctx)
		require.ErrorIs(t, err, errFilter, "the failure stays")
		require.False(t, found)
		release()
	})
	requireReleased(t)
	t.Run("storage reader panic", testQualificationReaderPanic)
}

// failingAfter is a tag filter that accepts the first rows and fails on the next ones.
type failingAfter struct {
	err  error
	rows int
}

func (f *failingAfter) Match([]*modelv1.Tag) (bool, error) {
	if f.rows == 0 {
		return false, f.err
	}
	f.rows--
	return true, nil
}

func (f *failingAfter) GetDecoder() model.TagValueDecoder { return mustDecodeTagValueAndArray }

// panickingReader is a storage reader that panics on every read.
type panickingReader struct {
	fs.Reader
}

func (panickingReader) Read(int64, []byte) (int, error) { panic("the storage reader failed") }

// A block that cannot be read fails the qualification for good, also after an earlier block was decoded and given up.
func testQualificationReaderPanic(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	requireReleased := fixture.settle(t, timeRange)
	for failing, name := range []string{"first block", "later block"} {
		t.Run(name, func(t *testing.T) {
			wrappers := make([]*partWrapper, 2)
			for i := range wrappers {
				data := &traces{}
				appendSpan(data, "big", fmt.Sprintf("span-%d", i), at)
				mp := memPartOfTraces(data)
				mp.partMetadata.ID = 1<<40 + uint64(i)
				wrappers[i] = newPartWrapper(mp, openMemPart(mp))
				defer wrappers[i].decRef()
			}
			wrappers[failing].p.spans = panickingReader{Reader: wrappers[failing].p.spans}

			lease := &countingLease{limit: 1 << 30}
			ctx := query.WithBudgetLease(context.Background(), lease)
			cursorRefs := blockCursorPool.RefsCount()
			source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
			pinned := source.snapshots
			// The source releases the snapshots it pinned, not the view of the test.
			defer func() {
				source.snapshots = pinned
				release()
			}()
			// The walk reads the parts in this order.
			source.snapshots = []*snapshot{{parts: wrappers, ref: 1}}
			decodes := countDecodes(t, nil)
			next := qualification(t, source, []string{"missing"}, nil)
			_, found, err := next(ctx)
			require.ErrorContains(t, err, "the storage reader failed")
			require.False(t, found)
			require.Equal(t, failing+1, *decodes)
			require.Zero(t, lease.Used())
			require.Equal(t, cursorRefs, blockCursorPool.RefsCount())
			_, found, again := next(ctx)
			require.ErrorIs(t, again, err, "the failure stays")
			require.False(t, found)
		})
	}
	requireReleased(t)
}

// strTagColumn is the strTag column of a span with a string value.
func strTagColumn(value []byte) *tagValue {
	return &tagValue{tag: "strTag", valueType: pbv1.ValueTypeStr, value: value}
}

// appendSpan adds a span with the given tag columns to data.
func appendSpan(data *traces, traceID, spanID string, at time.Time, columns ...*tagValue) {
	data.traceIDs = append(data.traceIDs, traceID)
	data.timestamps = append(data.timestamps, at.UnixNano())
	data.spanIDs = append(data.spanIDs, spanID)
	data.spans = append(data.spans, []byte("body of "+spanID))
	data.tags = append(data.tags, columns)
}

func memPartOfTraces(data *traces) *memPart {
	mp := generateMemPart()
	mp.mustInitFromTraces(data)
	return mp
}

// addIndexed publishes the part mp and a timestamp index row for each entry of index, as one change. Unlike the writes of the
// fixture, the index rows need not match what the part holds. They all are of one day.
func addIndexed(t *testing.T, f *orderedFixture, mp *memPart, index []orderedSpan) {
	t.Helper()
	seg, err := f.tsdb.CreateSegmentIfNotExist(index[0].at)
	require.NoError(t, err)
	defer seg.DecRef()
	tst, err := seg.CreateTSTableIfNotExist(common.ShardID(0))
	require.NoError(t, err)
	requests := make([]sidx.WriteRequest, 0, len(index))
	for _, row := range index {
		requests = append(requests, sidx.WriteRequest{
			Data: encodeTraceIDForTest(row.traceID), SeriesID: row.series, Key: row.at.UnixNano(),
			Tags: []sidx.Tag{{Name: "strTag", Value: []byte(row.tag), ValueType: pbv1.ValueTypeStr}},
		})
	}
	instance, err := tst.getOrCreateSidx(orderedTimestampIndex)
	require.NoError(t, err)
	segmentRange := seg.GetTimeRange()
	minTS, maxTS := segmentRange.Start.UnixNano(), segmentRange.End.UnixNano()
	part, err := instance.ConvertToMemPart(requests, minTS, &minTS, &maxTS)
	require.NoError(t, err)
	tst.mustAddMemPart(mp, map[string]*sidx.MemPart{orderedTimestampIndex: part})
}

// qualify compares the qualification of the criteria with the existing query and returns the traces of both.
func qualify(t *testing.T, f *orderedFixture, criteria *modelv1.Criteria, spanIDs, tags []string, desc bool,
	timeRange timestamp.TimeRange,
) []string {
	t.Helper()
	want, options := existingQuery(t, f, criteria, orderedTimestampIndex, desc, timeRange)
	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := qualificationSource(ctx, t, f, options)
	defer release()
	got := drainQualified(ctx, t, qualification(t, source, spanIDs, tags))
	require.Equal(t, want, got)
	require.Zero(t, lease.Used())
	ids := make([]string, 0, len(got))
	for _, c := range got {
		ids = append(ids, c.id)
	}
	return ids
}

// A candidate whose index row has no stored span in the view yields nothing, whether or not the index resolves the predicate.
func testQualificationWithoutStoredSpans(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	data := &traces{}
	appendSpan(data, "stored", "stored-a", at.Add(time.Minute), strTagColumn([]byte("error")))
	addIndexed(t, fixture, memPartOfTraces(data), []orderedSpan{
		{traceID: "ghost", tag: "error", series: 1, at: at},
		{traceID: "stored", tag: "error", series: 1, at: at.Add(time.Minute)},
		{traceID: "late-ghost", tag: "error", series: 1, at: at.Add(2 * time.Minute)},
	})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	requireReleased := fixture.settle(t, timeRange)
	for _, desc := range []bool{false, true} {
		require.Equal(t, []string{"stored"}, qualify(t, fixture, nil, nil, nil, desc, timeRange))
		require.Equal(t, []string{"stored"}, qualify(t, fixture, strTagIs("error"), nil, []string{"strTag"}, desc, timeRange))
		require.Equal(t, []string{"stored"}, qualify(t, fixture, spanIDIn("stored-a", "ghost-a"), []string{"stored-a", "ghost-a"}, nil, desc, timeRange))
	}
	requireReleased(t)
}

// A span whose predicate column is missing, or stored with another type than the schema has, reads as null, as it does for the
// existing query. The index rows say "error" for all the traces, so only the stored columns tell them apart.
func testQualificationNullColumns(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	var spanIDs []string
	for i, tc := range []struct {
		traceID string
		columns []*tagValue
	}{
		{traceID: "typed", columns: []*tagValue{strTagColumn([]byte("error"))}},
		{traceID: "absent"},
		{traceID: "retyped", columns: []*tagValue{{tag: "strTag", valueType: pbv1.ValueTypeInt64, value: convert.Int64ToBytes(7)}}},
	} {
		spanAt := at.Add(time.Duration(i) * time.Minute)
		spanID := tc.traceID + "-a"
		spanIDs = append(spanIDs, spanID)
		data := &traces{}
		appendSpan(data, tc.traceID, spanID, spanAt, tc.columns...)
		addIndexed(t, fixture, memPartOfTraces(data), []orderedSpan{{traceID: tc.traceID, tag: "error", series: 1, at: spanAt}})
	}
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	requireReleased := fixture.settle(t, timeRange)
	notOther := condition("strTag", modelv1.Condition_BINARY_OP_NE, strTagValue("other"))
	require.Equal(t, []string{"typed"},
		qualify(t, fixture, both(spanIDIn(spanIDs...), strTagIs("error")), spanIDs, []string{"strTag"}, false, timeRange))
	require.Equal(t, []string{"typed", "absent", "retyped"},
		qualify(t, fixture, both(spanIDIn(spanIDs...), notOther), spanIDs, []string{"strTag"}, false, timeRange))
	requireReleased(t)
}

// A requested span that fails the tag filter does not settle the block: a later one of the same block may pass it.
func testQualificationLaterSpan(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	// The spans of a trace are written to one block. Each trace has its matching span at another place.
	fixture.write(t, []orderedSpan{
		{traceID: "match-last", spanID: "last-a", tag: "ok", series: 1, at: at},
		{traceID: "match-last", spanID: "last-b", tag: "error", series: 1, at: at.Add(time.Second)},
		{traceID: "match-first", spanID: "first-a", tag: "error", series: 1, at: at.Add(time.Minute)},
		{traceID: "match-first", spanID: "first-b", tag: "ok", series: 1, at: at.Add(time.Minute + time.Second)},
	})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	requireReleased := fixture.settle(t, timeRange)
	requested := []string{"last-a", "last-b", "first-a", "first-b"}
	decodes := countDecodes(t, nil)
	source, release := openCandidateSource(context.Background(), t, fixture,
		orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
	defer release()
	require.Len(t, drainQualified(context.Background(), t, qualification(t, source, requested, nil)), 2)
	require.Equal(t, 2, *decodes, "one block for each trace")
	release()
	require.Equal(t, []string{"match-last", "match-first"},
		qualify(t, fixture, both(spanIDIn(requested...), strTagIs("error")), requested, []string{"strTag"}, false, timeRange))
	requireReleased(t)
}

// timedBlock is a block of one span. When its bounds are unknown, the timestamps its metadata stores tell nothing.
type timedBlock struct {
	at      time.Time
	bounds  time.Time
	traceID string
	spanID  string
	unknown bool
}

// memPartOfBlocks writes each block as it is, in the order given, which must be that of the trace IDs.
func memPartOfBlocks(traceCount int, blocks []timedBlock) *memPart {
	mp := generateMemPart()
	mp.reset()
	writer := generateBlockWriter()
	defer releaseBlockWriter(writer)
	writer.MustInitForMemPart(mp, traceCount)
	for _, tb := range blocks {
		b := &block{}
		b.mustInitFromTrace([][]byte{[]byte("body")}, [][]*tagValue{{strTagColumn([]byte("error"))}}, []int64{tb.at.UnixNano()}, []string{tb.spanID})
		if tb.unknown {
			b.timestampBoundsUnknown = true
			b.minTS, b.maxTS = tb.bounds.UnixNano(), tb.bounds.UnixNano()
		}
		writer.mustWriteBlock(tb.traceID, b)
	}
	writer.Flush(&mp.partMetadata, &mp.traceIDFilter, &mp.tagType)
	return mp
}

// A trace with a block of unknown bounds may have an index row at any key, so it must not be forgotten for what its other
// blocks say, whichever of them the walk meets first. Each trace qualifies once, although another trace comes between its rows.
func testQualificationMixedBounds(t *testing.T) {
	for _, desc := range []bool{false, true} {
		t.Run(fmt.Sprintf("desc=%t", desc), func(t *testing.T) {
			fixture := newOrderedFixture(t)
			defer fixture.cleanup()
			minute := func(n int) time.Time { return fixture.boundary.Add(time.Hour + time.Duration(n)*time.Minute) }
			// The first row of a trace in the order of the scan is the one of its block with known bounds.
			first, last := [2]int{10, 11}, [2]int{40, 41}
			want := []string{"known-first", "unknown-first", "between"}
			if desc {
				first, last = [2]int{41, 40}, [2]int{11, 10}
			}
			known := func(traceID string, n int) timedBlock {
				return timedBlock{traceID: traceID, spanID: traceID + "-known", at: minute(n)}
			}
			unknown := func(traceID string, n, claimed int) timedBlock {
				return timedBlock{traceID: traceID, spanID: traceID + "-unknown", at: minute(n), bounds: minute(claimed), unknown: true}
			}
			blocks := []timedBlock{
				known("between", 20),
				known("known-first", first[0]), unknown("known-first", last[0], first[0]),
				unknown("unknown-first", last[1], first[1]), known("unknown-first", first[1]),
			}
			// An index block keeps one row of a trace, so the second rows go into an index part of their own.
			var firstRows, secondRows []orderedSpan
			for _, b := range blocks {
				row := orderedSpan{traceID: b.traceID, tag: "error", series: 1, at: b.at}
				if b.unknown == (b.traceID == "known-first") {
					secondRows = append(secondRows, row)
				} else {
					firstRows = append(firstRows, row)
				}
			}
			addIndexed(t, fixture, memPartOfBlocks(3, blocks), firstRows)
			addIndexed(t, fixture, memPartOfBlocks(1, []timedBlock{known("unindexed", 30)}), secondRows)
			timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
			requireReleased := fixture.settle(t, timeRange)

			require.Equal(t, want, qualify(t, fixture, nil, nil, nil, desc, timeRange))
			requested := []string{"between-known", "known-first-unknown", "unknown-first-known"}
			require.Equal(t, want, qualify(t, fixture, spanIDIn(requested...), requested, nil, desc, timeRange))
			requireReleased(t)
		})
	}
}
