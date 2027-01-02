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
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/index"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	vtrace "github.com/apache/skywalking-banyandb/pkg/query/vectorized/trace"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

const (
	orderedTimestampIndex = "timestamp_idx"
	orderedDurationIndex  = "duration_idx"
)

// orderedSpan is one span of the ordered query tests. Its index rows are in the series it names. An index block holds a trace
// more than once when a part, written or merged, has several spans of the trace in one series.
type orderedSpan struct {
	at      time.Time
	traceID string
	spanID  string
	// body is the content of the span. It is made of the span ID when it is empty.
	body string
	// tag is the value of strTag. It is the span ID when it is empty.
	tag      string
	series   common.SeriesID
	duration int64
}

// orderedFixture is a day-sharded database with a timestamp and a duration index.
type orderedFixture struct {
	*crossSegmentFixture
	tr *trace
}

func newOrderedFixture(t testing.TB) *orderedFixture {
	const name = "ordered-query"
	fixture := &orderedFixture{crossSegmentFixture: newCrossSegmentFixture(t, name)}
	fixture.tr = &trace{
		pm:         protector.Nop{},
		vectorized: vtrace.VectorizedConfig{BatchSize: 10, QueryMemoryMiB: 100},
		schema: &databasev1.Trace{
			Metadata:         &commonv1.Metadata{Name: name, Group: name},
			TraceIdTagName:   "trace_id",
			SpanIdTagName:    "span_id",
			TimestampTagName: "timestamp",
			Tags: []*databasev1.TraceTagSpec{
				{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
				{Name: "timestamp", Type: databasev1.TagType_TAG_TYPE_TIMESTAMP},
				{Name: "duration", Type: databasev1.TagType_TAG_TYPE_INT},
				{Name: "strTag", Type: databasev1.TagType_TAG_TYPE_STRING},
				{Name: "span_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			},
		},
	}
	fixture.tr.tsdb.Store(fixture.tsdb)
	fixture.tr.OnIndexUpdate([]*databasev1.IndexRule{
		{Metadata: &commonv1.Metadata{Name: orderedTimestampIndex}, Tags: []string{"timestamp"}},
		{Metadata: &commonv1.Metadata{Name: orderedDurationIndex}, Tags: []string{"duration"}},
	})
	return fixture
}

// write adds the spans, those of one day as one part with its index parts, as one published change.
func (f *orderedFixture) write(t testing.TB, spans []orderedSpan) {
	t.Helper()
	days := make(map[int64][]orderedSpan)
	for _, span := range spans {
		day := int64(math.Floor(span.at.Sub(f.boundary).Hours() / 24))
		days[day] = append(days[day], span)
	}
	for _, rows := range days {
		seg, err := f.tsdb.CreateSegmentIfNotExist(rows[0].at)
		require.NoError(t, err)
		tst, err := seg.CreateTSTableIfNotExist(common.ShardID(0))
		require.NoError(t, err)
		data := &traces{}
		requests := make(map[string][]sidx.WriteRequest)
		for _, row := range rows {
			data.traceIDs = append(data.traceIDs, row.traceID)
			data.timestamps = append(data.timestamps, row.at.UnixNano())
			data.spanIDs = append(data.spanIDs, row.spanID)
			data.spans = append(data.spans, []byte(cmp.Or(row.body, "body of "+row.spanID)))
			strTag := []byte(cmp.Or(row.tag, row.spanID))
			data.tags = append(data.tags, []*tagValue{{tag: "strTag", valueType: pbv1.ValueTypeStr, value: strTag}})
			for name, key := range map[string]int64{orderedTimestampIndex: row.at.UnixNano(), orderedDurationIndex: row.duration} {
				request := sidx.WriteRequest{
					Data: encodeTraceIDForTest(row.traceID), SeriesID: row.series, Key: key,
					Tags: []sidx.Tag{{Name: "strTag", Value: strTag, ValueType: pbv1.ValueTypeStr}},
				}
				if name == orderedDurationIndex {
					request.Tags = append(request.Tags, sidx.Tag{
						Name: "timestamp", Value: convert.Int64ToBytes(row.at.UnixNano()), ValueType: pbv1.ValueTypeTimestamp,
					})
				}
				requests[name] = append(requests[name], request)
			}
		}
		segmentRange := seg.GetTimeRange()
		minTS, maxTS := segmentRange.Start.UnixNano(), segmentRange.End.UnixNano()
		parts := make(map[string]*sidx.MemPart)
		for name, rows := range requests {
			instance, sidxErr := tst.getOrCreateSidx(name)
			require.NoError(t, sidxErr)
			parts[name], err = instance.ConvertToMemPart(rows, minTS, &minTS, &maxTS)
			require.NoError(t, err)
		}
		tst.mustAddTraces(data, parts)
		seg.DecRef()
	}
}

type orderedQuery struct {
	filter    model.TagFilterMatcher
	timeRange timestamp.TimeRange
	index     string
	limit     int
	desc      bool
}

func (f *orderedFixture) options(q orderedQuery) model.TraceQueryOptions {
	order := &index.OrderBy{Index: f.tr.selectedIndexRule(q.index), Sort: modelv1.Sort_SORT_ASC}
	if q.desc {
		order.Sort = modelv1.Sort_SORT_DESC
	}
	return model.TraceQueryOptions{
		Order: order, TimeRange: &q.timeRange, TagFilter: q.filter, MaxTraceSize: q.limit, MinVal: math.MinInt64, MaxVal: math.MaxInt64,
		TagProjection: &model.TagProjection{Names: []string{"strTag"}},
	}
}

// query runs q on series 1, which is the one a query without entities reads.
func (f *orderedFixture) query(ctx context.Context, q orderedQuery) (model.TraceQueryResult, error) {
	return f.tr.Query(ctx, f.options(q))
}

// querySeries runs q on the given series. The fixture has no series index to resolve them from entities.
func (f *orderedFixture) querySeries(ctx context.Context, t testing.TB, q orderedQuery, series ...common.SeriesID) model.TraceQueryResult {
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
	source, err := f.tr.newOrderedTraceSource(ctx, tables, qo, instances, req, q.limit, f.tsdb, segments, q.timeRange)
	require.NoError(t, err)
	result, err := newVectorizedTraceQueryResult(ctx, &scanBatch{source: source}, qo, segments, nil, nil, nil)
	require.NoError(t, err)
	return result
}

// settle waits until no part is flushed or merged any longer and returns a check that nobody but the tables refers to their
// snapshots.
func (f *orderedFixture) settle(t testing.TB, timeRange timestamp.TimeRange) (requireReleased func(t testing.TB)) {
	t.Helper()
	current := func() (snapshots []*snapshot) {
		segments, err := f.tsdb.SelectSegments(timeRange, true)
		require.NoError(t, err)
		for _, segment := range segments {
			tables, _ := segment.Tables()
			for _, table := range tables {
				table.RLock()
				snapshots = append(snapshots, table.snapshot)
				table.RUnlock()
			}
			segment.DecRef()
		}
		return snapshots
	}
	snapshots, since := current(), time.Now()
	for start := since; time.Since(since) < 500*time.Millisecond; time.Sleep(20 * time.Millisecond) {
		require.Less(t, time.Since(start), time.Minute, "the tables keep changing")
		if now := current(); !slices.Equal(now, snapshots) {
			snapshots, since = now, time.Now()
		}
	}
	return func(t testing.TB) {
		t.Helper()
		require.Eventually(t, func() bool {
			return !slices.ContainsFunc(snapshots, func(s *snapshot) bool { return atomic.LoadInt32(&s.ref) > 1 })
		}, 5*time.Second, 10*time.Millisecond, "a snapshot is still referred to")
	}
}

// rowCounter is a tag filter that accepts every index row, so it sees how far the index was read.
type rowCounter struct {
	onRow func(row int)
	rows  int
}

func (c *rowCounter) Match([]*modelv1.Tag) (bool, error) {
	c.rows++
	if c.onRow != nil {
		c.onRow(c.rows)
	}
	return true, nil
}

func (c *rowCounter) GetDecoder() model.TagValueDecoder { return mustDecodeTagValueAndArray }

// orderedDays writes one trace every 20 seconds, 4320 a day, with two spans each, 5 seconds apart. An index block offers the
// filter one row of a trace. Every day has four
// parts.
func orderedDays(t testing.TB, f *orderedFixture, days int) timestamp.TimeRange {
	const perPart = 1080
	for part := range days * 4 {
		spans := make([]orderedSpan, 0, 2*perPart)
		for i := range perPart {
			n := part*perPart + i
			at := f.boundary.Add(time.Duration(n) * 20 * time.Second)
			id := fmt.Sprintf("trace-%08d", n)
			for span := range 2 {
				spans = append(spans, orderedSpan{
					traceID: id, spanID: fmt.Sprintf("%s-%d", id, span), at: at.Add(time.Duration(5*span) * time.Second), series: 1,
					duration: int64(n),
				})
			}
		}
		f.write(t, spans)
	}
	return timestamp.NewInclusiveTimeRange(f.boundary, f.boundary.Add(time.Duration(days)*24*time.Hour-time.Second))
}

// The consumer gets the first trace before the index blocks behind it are read: the filter is a barrier that no row of the
// third day may cross until then. It also gets it without the spans of the traces behind it.
func TestOrderedQueryReturnsTheFirstTraceBeforeTheRestOfTheIndex(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	const days, rowsPerDay = 5, 4320
	timeRange := orderedDays(t, fixture, days)
	for _, desc := range []bool{false, true} {
		t.Run(fmt.Sprintf("desc=%t", desc), func(t *testing.T) {
			returned := false
			filter := &rowCounter{onRow: func(row int) {
				if row > rowsPerDay && !returned {
					t.Errorf("index row %d was read before the first trace was returned", row)
					returned = true
				}
			}}
			ctx := query.WithIncrementalResults(context.Background())
			result, err := fixture.query(ctx, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, filter: filter, desc: desc})
			require.NoError(t, err)
			defer result.Release()
			first := result.Pull()
			require.NotNil(t, first)
			require.NoError(t, first.Error)
			returned = true
			require.Len(t, first.SpanIDs, 2)
			require.Len(t, collectResults(t, result), days*4320-1)
			require.Equal(t, days*rowsPerDay, filter.rows, "the whole index is read in the end")
		})
	}
}

// A consumer that leaves after a chunk costs no more than the part of the index the chunk needed, and nothing stays open.
func TestOrderedQueryStopsReadingWhenItsConsumerLeaves(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	const days, rowsPerDay = 5, 4320
	timeRange := orderedDays(t, fixture, days)
	requireReleased := fixture.settle(t, timeRange)
	for _, tc := range []struct {
		leave func(cancel context.CancelFunc, result model.TraceQueryResult)
		name  string
		limit int
	}{
		{name: "cancellation", leave: func(cancel context.CancelFunc, result model.TraceQueryResult) {
			cancel()
			require.ErrorIs(t, result.Pull().Error, context.Canceled)
		}},
		{name: "release", leave: func(context.CancelFunc, model.TraceQueryResult) {}},
		{name: "limit", limit: 256, leave: func(_ context.CancelFunc, result model.TraceQueryResult) {
			require.Nil(t, result.Pull())
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filter := &rowCounter{}
			lease := &countingLease{limit: 1 << 30}
			ctx, cancel := context.WithCancel(query.WithBudgetLease(query.WithIncrementalResults(context.Background()), lease))
			defer cancel()
			result, err := fixture.query(ctx, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, filter: filter, limit: tc.limit})
			require.NoError(t, err)
			for range 256 {
				r := result.Pull()
				require.NoError(t, r.Error)
				r.Charge.Release()
			}
			tc.leave(cancel, result)
			result.Release()
			require.LessOrEqual(t, filter.rows, rowsPerDay)
			require.Zero(t, lease.Used(), "every charge was given back")
			requireReleased(t)
		})
	}
}

// A panic in the middle of a scan leaves nothing open, whether the query has returned its result or not.
func TestOrderedQueryReleasesEverythingAfterAPanic(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	timeRange := orderedDays(t, fixture, 2)
	requireReleased := fixture.settle(t, timeRange)
	for name, row := range map[string]int{"before the result": 1, "while the result is read": 4320 + 1} {
		t.Run(name, func(t *testing.T) {
			lease := &countingLease{limit: 1 << 30}
			ctx := query.WithBudgetLease(query.WithIncrementalResults(context.Background()), lease)
			require.PanicsWithValue(t, "broken filter", func() {
				result, err := fixture.query(ctx, orderedQuery{
					index: orderedTimestampIndex, timeRange: timeRange,
					filter: &rowCounter{onRow: func(n int) {
						if n == row {
							panic("broken filter")
						}
					}},
				})
				require.NoError(t, err)
				defer result.Release()
				collectResults(t, result)
			})
			require.Zero(t, lease.Used())
			requireReleased(t)
		})
	}
}

// What an incremental query holds does not depend on how much it returns. In timestamp order that includes the traces it
// remembers to return each one once. In any other order it remembers all of them, charged to the query.
func TestOrderedQueryHoldsABoundedState(t *testing.T) {
	peak := func(days int, index string) (seen, cursors, held, traces int) {
		fixture := newOrderedFixture(t)
		defer fixture.cleanup()
		timeRange := orderedDays(t, fixture, days)
		fixture.settle(t, timeRange)
		lease := &countingLease{limit: 1 << 30}
		ctx := query.WithBudgetLease(query.WithIncrementalResults(context.Background()), lease)
		result, err := fixture.query(ctx, orderedQuery{index: index, timeRange: timeRange})
		require.NoError(t, err)
		defer result.Release()
		loader := result.(*vectorizedTraceQueryResult).loader
		for r := result.Pull(); r != nil; r = result.Pull() {
			require.NoError(t, r.Error)
			r.Charge.Release()
			traces++
			seen = max(seen, len(loader.source.seen.traces))
			cursors = max(cursors, len(loader.byTrace))
			held = max(held, int(lease.Used()))
			require.LessOrEqual(t, len(loader.source.seen.ends), len(loader.source.seen.traces))
			// The IDs of orderedDays have one length. Adding them up after every trace would make the test quadratic. Slots of
			// forgotten traces stay charged, so this is the least the remembered traces take.
			remembered := loader.source.seen
			require.GreaterOrEqual(t, remembered.charged, uint64(len(remembered.traces))*(seenTraceBytes+uint64(len("trace-00000000")))+
				uint64(cap(remembered.ends))*traceEndSize)
		}
		return seen, cursors, held, traces
	}
	seen, cursors, held, traces := peak(2, orderedTimestampIndex)
	require.Equal(t, 2*4320, traces)
	const largestWindow = int(query.TraceWindowBytes / cursorBytes)
	require.LessOrEqual(t, seen, largestWindow+firstTraceWindow)
	require.LessOrEqual(t, cursors, largestWindow)
	moreSeen, moreCursors, moreHeld, moreTraces := peak(10, orderedTimestampIndex)
	require.Equal(t, 10*4320, moreTraces)
	require.LessOrEqual(t, moreSeen, seen+1)
	require.LessOrEqual(t, moreCursors, cursors)
	// The size of the index blocks varies with the merges of the parts, so there is a limit for both instead of a comparison.
	const mostHeld = 4 << 20
	require.Less(t, held, mostHeld)
	require.Less(t, moreHeld, mostHeld)

	seen, cursors, _, traces = peak(2, orderedDurationIndex)
	require.Equal(t, 2*4320, traces)
	require.Equal(t, traces, seen)
	require.LessOrEqual(t, cursors, largestWindow)
}

// The traces of random data come back once each, whole and in order, for a consumer that streams and for one that collects,
// with spans of a trace far apart, in several parts and days, before and after the range, and with limits inside and
// between the windows.
func TestOrderedQueryMatchesTheData(t *testing.T) {
	random := rand.New(rand.NewSource(14296)) //nolint:gosec // a reproducible sequence
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	const traceCount, days = 1500, 4
	end := days * 24 * time.Hour
	offsets := random.Perm(int(end / time.Second))
	durations := random.Perm(1 << 20)
	spans := make(map[string][]orderedSpan)
	var parts [12][]orderedSpan
	next := 0
	for n := range traceCount {
		id := fmt.Sprintf("trace-%05d-%d", random.Intn(100000), n)
		for s := range 1 + random.Intn(4) {
			offset := time.Duration(offsets[next]) * time.Second
			if s > 0 && n%10 > 0 {
				// Most traces are short, and some of them cross midnight or the end of the range.
				offset = spans[id][0].at.Sub(fixture.boundary) + time.Duration(1+random.Intn(1200))*time.Second + time.Duration(next)
			}
			span := orderedSpan{
				traceID: id, spanID: fmt.Sprintf("%s-%d", id, s), at: fixture.boundary.Add(offset), series: common.SeriesID(s + 1), duration: int64(durations[next]),
			}
			next++
			spans[id] = append(spans[id], span)
			part := random.Intn(len(parts))
			parts[part] = append(parts[part], span)
		}
	}
	for _, part := range parts {
		fixture.write(t, part)
	}
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary.Add(5*time.Hour), fixture.boundary.Add(end-3*time.Hour))

	for _, name := range []string{orderedTimestampIndex, orderedDurationIndex} {
		for _, desc := range []bool{false, true} {
			type trace struct {
				id  string
				key int64
			}
			var want []trace
			for id, all := range spans {
				found, best := false, int64(0)
				for _, span := range all {
					if !timeRange.Contains(span.at.UnixNano()) {
						continue
					}
					key := span.duration
					if name == orderedTimestampIndex {
						key = span.at.UnixNano()
					}
					if !found || (desc && key > best) || (!desc && key < best) {
						found, best = true, key
					}
				}
				if found {
					want = append(want, trace{id: id, key: best})
				}
			}
			slices.SortFunc(want, func(a, b trace) int {
				if desc {
					return cmp.Compare(b.key, a.key)
				}
				return cmp.Compare(a.key, b.key)
			})
			require.Greater(t, len(want), 3*firstTraceWindow)
			for _, limit := range []int{0, 1, firstTraceWindow - 1, firstTraceWindow, firstTraceWindow + 1, 700, traceCount} {
				for _, incremental := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/desc=%t/limit=%d/incremental=%t", name, desc, limit, incremental), func(t *testing.T) {
						ctx := context.Background()
						if incremental {
							ctx = query.WithIncrementalResults(ctx)
						}
						result := fixture.querySeries(ctx, t, orderedQuery{index: name, timeRange: timeRange, limit: limit, desc: desc}, 1, 2, 3, 4)
						defer result.Release()
						got := collectResults(t, result)
						expected := want
						if limit > 0 && limit < len(expected) {
							expected = expected[:limit]
						}
						require.Len(t, got, len(expected))
						for i, r := range got {
							require.Equal(t, expected[i].id, r.TID, "trace %d", i)
							require.Equal(t, expected[i].key, r.Key)
							var ids []string
							for _, span := range spans[r.TID] {
								// A span that is far outside the range stays out (see traceCompletionWindow).
								if fixture.inScannedSegment(span.at, timeRange) {
									ids = append(ids, span.spanID)
								}
							}
							require.ElementsMatch(t, ids, r.SpanIDs)
						}
					})
				}
			}
		}
	}
}

// inScannedSegment reports whether the day of at overlaps the range with the completion window around it.
func (f *orderedFixture) inScannedSegment(at time.Time, timeRange timestamp.TimeRange) bool {
	completion := traceCompletionRange(timeRange)
	day := f.boundary.AddDate(0, 0, int(math.Floor(at.Sub(f.boundary).Hours()/24)))
	return day.Before(completion.End) && day.AddDate(0, 0, 1).After(completion.Start)
}

// A query reads the index and the spans as they were when it started, although it reads most of them later, and it does not
// hold up what is published in the meantime.
func TestOrderedQueryReadsOneView(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	const days = 2
	timeRange := orderedDays(t, fixture, days)
	result, err := fixture.query(query.WithIncrementalResults(context.Background()), orderedQuery{index: orderedTimestampIndex, timeRange: timeRange})
	require.NoError(t, err)
	defer result.Release()
	require.NoError(t, result.Pull().Error)

	published := make(chan struct{})
	go func() {
		defer close(published)
		late := fixture.boundary.Add(47 * time.Hour)
		fixture.write(t, []orderedSpan{
			{traceID: "late", spanID: "late-0", at: late, series: 1},
			{traceID: fmt.Sprintf("trace-%08d", days*4320-1), spanID: "late-1", at: late, series: 1},
		})
	}()
	select {
	case <-published:
	case <-time.After(10 * time.Second):
		t.Fatal("the open query blocks the publication of new spans")
	}
	rest := collectResults(t, result)
	require.Len(t, rest, days*4320-1)
	for _, r := range rest {
		require.Len(t, r.SpanIDs, 2, r.TID)
	}
}

// The segments that only complete a trace belong to the same view as the index: nothing that is published while the index is
// read shows up in them.
func TestOrderedQueryCompletesTracesFromTheSameView(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	midnight := fixture.boundary.Add(24 * time.Hour)
	write := func(span string, at time.Time) {
		fixture.write(t, []orderedSpan{{traceID: "straddling", spanID: span, at: at, series: 1}})
	}
	write("first day", midnight.Add(-time.Minute))
	write("second day", midnight.Add(time.Minute))
	published := false
	result, err := fixture.query(query.WithIncrementalResults(context.Background()), orderedQuery{
		index: orderedTimestampIndex, timeRange: timestamp.NewTimeRange(fixture.boundary, midnight, true, false),
		filter: &rowCounter{onRow: func(int) {
			if !published {
				published = true
				write("late, first day", midnight.Add(-30*time.Second))
				write("late, second day", midnight.Add(30*time.Second))
			}
		}},
	})
	require.NoError(t, err)
	defer result.Release()
	got := collectResults(t, result)
	require.True(t, published)
	require.Len(t, got, 1)
	require.ElementsMatch(t, []string{"first day", "second day"}, got[0].SpanIDs)
}

// An incremental scan fails when a block does not fit the memory that is left. It does not end early.
func TestOrderedQueryFailsWithoutMemory(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	timeRange := orderedDays(t, fixture, 1)
	memory := &shrinkingMemory{available: 1 << 30}
	fixture.tr.pm = memory
	result, err := fixture.query(query.WithIncrementalResults(context.Background()), orderedQuery{index: orderedTimestampIndex, timeRange: timeRange})
	require.NoError(t, err)
	defer result.Release()
	require.NoError(t, result.Pull().Error)
	memory.available = 1
	for {
		r := result.Pull()
		require.NotNil(t, r, "a scan without memory must not look complete")
		if r.Error != nil {
			require.ErrorContains(t, r.Error, "quota")
			return
		}
	}
}

type shrinkingMemory struct {
	protector.Nop
	available int64
}

func (m *shrinkingMemory) AvailableBytes() int64 { return m.available }

// countingLease is a budget with a limit.
type countingLease struct {
	used  uint64
	limit uint64
}

func (l *countingLease) Charge(bytes uint64) error {
	if l.used+bytes > l.limit {
		return errors.New("over the limit")
	}
	l.used += bytes
	return nil
}

func (l *countingLease) Refund(bytes uint64) { l.used -= bytes }
func (l *countingLease) Limit() uint64       { return l.limit }
func (l *countingLease) Used() uint64        { return l.used }
func (l *countingLease) Owner() any          { return l }

// traceEndSize is the size of one slot of the eviction heap of seenTraces.
const traceEndSize = uint64(unsafe.Sizeof(traceEnd{}))

// A trace is forgotten only once no row of it can follow, in both directions, and never when its bounds are unknown.
func TestSeenTracesForgetsOnlyFinishedTraces(t *testing.T) {
	block := func(traceID string, low, high int64, known bool) *blockCursor {
		return &blockCursor{bm: blockMetadata{traceID: traceID, timestamps: timestampsMetadata{min: low, max: high, known: known}}}
	}
	for _, desc := range []bool{false, true} {
		t.Run(fmt.Sprintf("desc=%t", desc), func(t *testing.T) {
			key := func(progress int64) int64 {
				if desc {
					return 100 - progress
				}
				return progress
			}
			span := func(id string, from, to int64, known bool) *blockCursor {
				return block(id, min(key(from), key(to)), max(key(from), key(to)), known)
			}
			lease := &countingLease{limit: 1 << 20}
			ctx := query.WithBudgetLease(context.Background(), lease)
			seen := newSeenTraces(desc, true)
			for _, id := range []string{"short", "split", "unknown", "no block"} {
				added, err := seen.add(ctx, id)
				require.NoError(t, err)
				require.True(t, added)
			}
			seen.settle([]*blockCursor{
				span("short", 1, 10, true), span("split", 1, 5, true), span("split", 20, 30, true), span("unknown", 1, 5, true), span("unknown", 1, 5, false),
			})
			// The slots stay allocated, so only the bytes of a forgotten ID come back.
			full := lease.Used()
			all := []string{"short", "split", "unknown", "no block"}
			for _, step := range []struct {
				want     []string
				progress int64
			}{{progress: 10, want: all}, {progress: 11, want: all[1:]}, {progress: 30, want: all[1:]}, {progress: 31, want: all[2:]}, {progress: 90, want: all[2:]}} {
				seen.advance(ctx, key(step.progress))
				require.ElementsMatch(t, step.want, slices.Collect(maps.Keys(seen.traces)), "at %d", step.progress)
				require.Equal(t, full-uint64(len(strings.Join(all, ""))-len(strings.Join(step.want, ""))), lease.Used())
				for _, end := range seen.ends[len(seen.ends):cap(seen.ends)] {
					require.Zero(t, end, "a popped slot keeps no ID")
				}
			}
			added, err := seen.add(ctx, "unknown")
			require.NoError(t, err)
			require.False(t, added)
			seen.release(ctx)
			require.Zero(t, lease.Used())
		})
	}
}

// A failed reservation, whether for an ID, a lookup slot or a larger heap, changes nothing.
func TestSeenTracesKeepsItsStateWhenAReservationFails(t *testing.T) {
	lease := &countingLease{limit: 1 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	seen := newSeenTraces(false, true)
	defer func() {
		seen.release(ctx)
		require.Zero(t, lease.Used())
	}()
	add := func(id string) {
		added, err := seen.add(ctx, id)
		require.NoError(t, err)
		require.True(t, added)
	}
	refuse := func(id string, room uint64) {
		used, charged, ends, traces := lease.Used(), seen.charged, cap(seen.ends), maps.Clone(seen.traces)
		lease.limit = used + room
		added, err := seen.add(ctx, id)
		require.ErrorContains(t, err, "over the limit")
		require.False(t, added)
		require.Equal(t, used, lease.Used())
		require.Equal(t, charged, seen.charged)
		require.Equal(t, ends, cap(seen.ends))
		require.Equal(t, traces, seen.traces)
		lease.limit = 1 << 20
	}
	// The first capacity of the eviction heap.
	const firstEnds = 8
	idBytes := uint64(len("next"))
	for i := range firstEnds {
		refuse("id", uint64(len("id"))+seenTraceBytes-1)
		id := fmt.Sprintf("trace-%d", i)
		add(id)
		idBytes += uint64(len(id))
	}
	// The heap is full: there is room for the ID and its lookup slot only.
	refuse("next", uint64(len("next"))+seenTraceBytes)
	add("next")
	// Nothing was forgotten yet, so every slot holds a trace.
	require.Equal(t, uint64(len(seen.traces))*seenTraceBytes+uint64(cap(seen.ends))*traceEndSize+idBytes, lease.Used())

	seen.settle([]*blockCursor{{bm: blockMetadata{traceID: "next", timestamps: timestampsMetadata{min: 1, max: 1, known: true}}}})
	seen.advance(ctx, 2)
	require.NotContains(t, seen.traces, "next")
	// The slot of the forgotten trace is free, its ID is not.
	refuse("other", uint64(len("other"))-1)
	lease.limit = lease.Used() + uint64(len("other"))
	add("other")
}

// The index rows of a trace that come in later windows do not select it again, whether their keys differ or not. IDs that
// share a long prefix stay apart.
func TestOrderedQueryDeduplicatesExactIDsAcrossWindows(t *testing.T) {
	prefix := strings.Repeat("p", 1<<10)
	a, b := prefix+"a", prefix+"b"

	buffer := []byte(a)
	seen := newSeenTraces(false, false)
	for _, step := range []struct {
		id    string
		added bool
	}{{a, true}, {b, true}, {a, false}} {
		copy(buffer, step.id)
		added, err := seen.add(context.Background(), convert.BytesToString(buffer))
		require.NoError(t, err)
		require.Equal(t, step.added, added)
	}
	copy(buffer, strings.Repeat("x", len(buffer)))
	require.Equal(t, map[string]string{a: a, b: b}, seen.traces)

	for name, offsets := range map[string][3]time.Duration{"distinct keys": {0, time.Second, 2 * time.Second}, "equal keys": {}} {
		for _, desc := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/desc=%t", name, desc), func(t *testing.T) {
				fixture := newOrderedFixture(t)
				defer fixture.cleanup()
				at := fixture.boundary.Add(time.Hour)
				// The index drops a repeat within one of its blocks, so every row has a series, and with it a block, of its own.
				fixture.write(t, []orderedSpan{
					{traceID: a, spanID: "a-0", at: at.Add(offsets[0]), series: 1},
					{traceID: b, spanID: "b-0", at: at.Add(offsets[1]), series: 2},
					{traceID: a, spanID: "a-1", at: at.Add(offsets[2]), series: 3},
				})
				// A node without headroom takes one trace a window.
				lease := &pressureLease{countingLease: countingLease{limit: 1 << 30}}
				ctx := query.WithBudgetLease(query.WithIncrementalResults(context.Background()), lease)
				timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(2*time.Hour))
				result := fixture.querySeries(ctx, t, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, desc: desc}, 1, 2, 3)
				defer result.Release()
				var got []string
				for r := result.Pull(); r != nil; r = result.Pull() {
					require.NoError(t, r.Error)
					require.Len(t, result.(*vectorizedTraceQueryResult).loader.order, 1)
					got = append(got, r.TID)
					r.Charge.Release()
				}
				if offsets[1] == 0 {
					require.ElementsMatch(t, []string{a, b}, got)
				} else {
					require.Equal(t, []string{a, b}, got)
				}
				result.Release()
				require.Zero(t, lease.Used())
			})
		}
	}
}

// A scan that reads the whole index and one that runs out of budget, at its start or in the middle, give every charge back.
func TestOrderedQueryReturnsItsChargesOnExhaustionAndBudgetFailure(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	const traces = 32
	var spans []orderedSpan
	for i := range traces {
		spans = append(spans, orderedSpan{
			traceID: fmt.Sprintf("%s-%02d", strings.Repeat("p", 4<<10), i), spanID: fmt.Sprintf("s%02d", i),
			at: fixture.boundary.Add(time.Hour + time.Duration(i)*time.Second), series: 1, duration: int64(i),
		})
	}
	fixture.write(t, spans)
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(2*time.Hour))
	requireReleased := fixture.settle(t, timeRange)
	// The duration order remembers every ID until the end.
	q := orderedQuery{index: orderedDurationIndex, timeRange: timeRange}
	// read returns the number of traces the query gave, its failure and the most it held.
	read := func(t *testing.T, limit uint64, incremental bool) (int, uint64, error) {
		lease := &pressureLease{countingLease: countingLease{limit: limit}}
		ctx := query.WithBudgetLease(context.Background(), lease)
		if incremental {
			ctx = query.WithIncrementalResults(ctx)
		}
		result, err := fixture.query(ctx, q)
		got := 0
		if err == nil {
			defer result.Release()
			for r := result.Pull(); r != nil && err == nil; r = result.Pull() {
				if err = r.Error; err == nil {
					got++
					r.Charge.Release()
				}
			}
			result.Release()
		}
		require.Zero(t, lease.Used())
		requireReleased(t)
		return got, lease.peak, err
	}
	got, peak, err := read(t, 1<<30, true)
	require.NoError(t, err)
	require.Equal(t, traces, got)

	// The remembered IDs grow to the end of the scan, so a lease a few IDs short of the peak fails late.
	got, _, err = read(t, peak-16<<10, true)
	require.ErrorContains(t, err, "over the limit")
	require.Positive(t, got)
	require.Less(t, got, traces)

	// A query that collects its result selects every trace first: the index block fits, all the IDs do not.
	got, _, err = read(t, 200<<10, false)
	require.EqualError(t, err, "over the limit")
	require.Zero(t, got)
}

// A scan of many parts keeps one primary block at a time, whatever the number of parts.
func TestScanKeepsTheBuffersOfOnePart(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	const days = 6
	for day := range days {
		fixture.write(t, []orderedSpan{{traceID: "long", spanID: fmt.Sprintf("span-%d", day), at: fixture.boundary.AddDate(0, 0, day), series: 1}})
	}
	segments, err := fixture.tsdb.SelectSegments(timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.AddDate(0, 0, days)), true)
	require.NoError(t, err)
	snapshots := currentSnapshots(collectTables(segments))
	defer func() {
		for _, s := range snapshots {
			s.decRef()
		}
		releaseTraceCompletionSegments(segments)
	}()
	var parts []*part
	var traceIDs [][]string
	for _, s := range snapshots {
		for _, pw := range s.parts {
			parts, traceIDs = append(parts, pw.p), append(traceIDs, []string{"long"})
		}
	}
	require.GreaterOrEqual(t, len(parts), days)
	blocks := generateBlockMetadataArray()
	defer releaseBlockMetadataArray(blocks)
	it := &tstIter{}
	it.init(blocks, parts, traceIDs)
	found := 0
	for it.nextBlock() {
		require.Equal(t, "long", it.piPool[it.idx].curBlock.traceID)
		found++
		holding := 0
		for _, pi := range it.piPool {
			if cap(pi.primaryBuf)+cap(pi.compressedPrimaryBuf) > 0 {
				holding++
			}
		}
		require.Equal(t, 1, holding)
	}
	require.NoError(t, it.Error())
	require.Equal(t, days, found)
	require.Equal(t, len(parts), it.primaryBlocks())
}

// A part may read many primary blocks before it finds a block of the traces it looks for, and each of them is progress of the
// scan, so a scan that reads all the time does not time out.
func TestPartIterReportsEveryPrimaryBlock(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	spans := make([]orderedSpan, 20000)
	for i := range spans {
		spans[i] = orderedSpan{traceID: fmt.Sprintf("t%05d", i), spanID: fmt.Sprintf("s%05d", i), at: fixture.boundary.Add(time.Duration(i) * time.Second), series: 1}
	}
	fixture.write(t, spans)
	segments, err := fixture.tsdb.SelectSegments(timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.AddDate(0, 0, 1)), true)
	require.NoError(t, err)
	snapshots := currentSnapshots(collectTables(segments))
	defer func() {
		for _, s := range snapshots {
			s.decRef()
		}
		releaseTraceCompletionSegments(segments)
	}()
	var parts []*part
	var traceIDs [][]string
	for _, s := range snapshots {
		for _, pw := range s.parts {
			// One trace ID that the part does not have in the range of each primary block.
			var absent []string
			for _, pbm := range pw.p.primaryBlockMetadata {
				absent = append(absent, pbm.traceID+"x")
			}
			parts, traceIDs = append(parts, pw.p), append(traceIDs, absent)
		}
	}
	require.Len(t, parts, 1)
	require.Greater(t, len(traceIDs[0]), 1, "the part needs more than one primary block")
	blocks := generateBlockMetadataArray()
	defer releaseBlockMetadataArray(blocks)
	it := &tstIter{}
	it.init(blocks, parts, traceIDs)
	reads := 0
	it.piPool[0].onRead = func() { reads++ }
	require.False(t, it.nextBlock())
	require.Equal(t, len(traceIDs[0]), it.primaryBlocks())
	require.Equal(t, it.primaryBlocks(), reads)
}

// The windows double up to their size in bytes, which depends on what a trace needs, on the lease and on whether the trace IDs
// are scattered.
func TestTraceWindowFollowsTheMemory(t *testing.T) {
	lease := &pressureLease{countingLease: countingLease{limit: 1 << 30}, headroom: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)
	s := &orderedTraceSource{window: firstTraceWindow, traceBytes: firstTraceBytes, qo: queryOptions{incremental: true}}
	require.Equal(t, firstTraceWindow, s.windowTraces(ctx))
	s.measure(256, 256*1000, 1)
	require.Equal(t, 512, s.windowTraces(ctx))
	for range 10 {
		s.measure(s.windowTraces(ctx), uint64(s.windowTraces(ctx)*1000), 4)
	}
	require.Equal(t, int(query.TraceWindowBytes/1000), s.windowTraces(ctx))
	s.measure(1000, 4000*1000, 4)
	require.Equal(t, int(query.TraceWindowBytes/4000), s.windowTraces(ctx), "larger traces make smaller windows")
	s.measure(1000, 1000*1000, 1000)
	require.Equal(t, int(query.ScatteredTraceWindowBytes/1000), s.windowTraces(ctx), "each primary block gave one trace")
	lease.headroom = 100 * 1000
	require.Equal(t, 25, s.windowTraces(ctx))
	lease.headroom = 0
	require.Equal(t, 1, s.windowTraces(ctx), "there is always room for one trace")
	lease.headroom = 1 << 30
	require.Equal(t, int(query.ScatteredTraceWindowBytes/1000), s.windowTraces(ctx))
	lease.used = lease.limit - 40*1000
	require.Equal(t, 10, s.windowTraces(ctx))
	require.Equal(t, int(query.ScatteredTraceWindowBytes/1000), s.windowTraces(context.Background()), "without a limit the bound applies")
}

// pressureLease is a lease of a node whose memory is taken by others from time to time.
type pressureLease struct {
	countingLease
	headroom uint64
	peak     uint64
}

func (l *pressureLease) Headroom() uint64 { return l.headroom }

func (l *pressureLease) Charge(bytes uint64) error {
	err := l.countingLease.Charge(bytes)
	l.peak = max(l.peak, l.used)
	return err
}

func (l *pressureLease) Owner() any { return l }

// consumeOrdered keeps the charges of some traces, as a chunk does, and checks the traces.
func consumeOrdered(t *testing.T, result model.TraceQueryResult, traces int, onTrace func(n int)) {
	t.Helper()
	var held []*query.HeldCharge
	for n := range traces {
		r := result.Pull()
		require.NotNil(t, r, "trace %d is missing", n)
		require.NoError(t, r.Error)
		require.Equal(t, fmt.Sprintf("trace-%08d", n), r.TID)
		require.Len(t, r.SpanIDs, 2)
		held = append(held, r.Charge)
		if len(held) == 16 {
			for _, charge := range held {
				charge.Release()
			}
			held = held[:0]
		}
		if onTrace != nil {
			onTrace(n)
		}
	}
	require.Nil(t, result.Pull())
	for _, charge := range held {
		charge.Release()
	}
}

// Under memory pressure the batches shrink to single traces, and they grow again afterwards. The result is complete, and what
// the query holds never exceeds its lease.
func TestOrderedQueryShrinksItsBatchesUnderPressure(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	timeRange := orderedDays(t, fixture, 2)
	fixture.settle(t, timeRange)
	for _, limit := range []uint64{1 << 30, 4 << 20, 1 << 20} {
		t.Run(fmt.Sprintf("limit=%d", limit), func(t *testing.T) {
			lease := &pressureLease{countingLease: countingLease{limit: limit}, headroom: 1 << 40}
			ctx := query.WithBudgetLease(query.WithIncrementalResults(context.Background()), lease)
			result, err := fixture.query(ctx, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange})
			require.NoError(t, err)
			loader := result.(*vectorizedTraceQueryResult).loader
			largest := func() int { return len(loader.order) }
			const pressureFrom, pressureTo = 2000, 5000
			before, during, after := 0, 0, 0
			consumeOrdered(t, result, 2*4320, func(n int) {
				switch {
				case n < pressureFrom:
					before = max(before, largest())
				case n == pressureFrom:
					lease.headroom = 0
				case n == pressureTo:
					during = largest()
					lease.headroom = 1 << 40
				case n > 6000:
					after = max(after, largest())
				}
			})
			result.Release()
			require.Zero(t, lease.Used())
			require.LessOrEqual(t, lease.peak, limit)
			require.Greater(t, before, 50)
			require.Greater(t, after, 50)
			require.Equal(t, 1, during, "a window has one trace while the node has no memory left")
		})
	}
}

// A trace that does not fit the lease fails the query as exhausted. The traces before it are whole.
func TestOrderedQueryRefusesATraceThatDoesNotFit(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	fixture.write(t, []orderedSpan{
		{traceID: "small", spanID: "small", at: at, series: 1},
		{traceID: "large", spanID: "large", body: strings.Repeat("x", 5<<20), at: at.Add(time.Second), series: 1},
		{traceID: "later", spanID: "later", at: at.Add(2 * time.Second), series: 1},
	})
	budget := protector.NewQueryBudget(limitedMemory{limit: 128 << 20})
	ctx, release, err := budget.AdmitStreamContext(query.WithIncrementalResults(context.Background()))
	require.NoError(t, err)
	defer release()
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(2*time.Hour))
	result, err := fixture.query(ctx, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange})
	require.NoError(t, err)
	defer result.Release()
	first := result.Pull()
	require.NoError(t, first.Error)
	require.Equal(t, "small", first.TID)
	first.Charge.Release()
	require.ErrorIs(t, result.Pull().Error, protector.ErrQueryResourceExhausted)
}

type limitedMemory struct {
	protector.Nop
	limit uint64
}

func (m limitedMemory) GetLimit() uint64      { return m.limit }
func (m limitedMemory) AvailableBytes() int64 { return int64(m.limit) }

// Many queries at once stay in their leases and in the pool they share, and each has the whole result.
func TestOrderedQueriesShareThePool(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	timeRange := orderedDays(t, fixture, 1)
	fixture.settle(t, timeRange)
	budget := protector.NewQueryBudget(limitedMemory{limit: 64 << 20})
	const queries = 32
	var group sync.WaitGroup
	workersCtx, cancelWorkers := context.WithTimeout(t.Context(), 2*time.Minute)
	// Stop and join readers before the fixture is removed, including when an assertion fails.
	defer func() {
		cancelWorkers()
		group.Wait()
	}()
	errs := make(chan error, queries)
	for range queries {
		group.Go(func() {
			for {
				select {
				case <-workersCtx.Done():
					errs <- workersCtx.Err()
					return
				case <-time.After(time.Millisecond):
				}
				// Match public streaming: each attempt has its own progress clock and retains the idle timeout.
				scanCtx, _ := query.WithScanClock(query.WithIncrementalResults(workersCtx))
				ctx, release, err := budget.AdmitStreamContext(scanCtx)
				if err != nil {
					if errors.Is(err, protector.ErrQueryResourceExhausted) {
						// The pool is full. A client tries again until the worker deadline.
						continue
					}
					errs <- err
					return
				}
				traces, err := countOrdered(ctx, fixture, timeRange)
				lease, _ := query.BudgetLeaseFromContext(ctx)
				reservation := lease.(*protector.QueryReservation)
				peak, limit := reservation.Peak(), reservation.Limit()
				release()
				if errors.Is(err, protector.ErrQueryResourceExhausted) {
					continue
				}
				if err == nil && traces != 4320 {
					err = fmt.Errorf("got %d traces", traces)
				}
				if err == nil && peak > limit {
					err = fmt.Errorf("held %d bytes of %d", peak, limit)
				}
				errs <- err
				return
			}
		})
	}
	for range queries {
		require.NoError(t, <-errs)
		require.LessOrEqual(t, budget.Reserved(), budget.Limit())
	}
	group.Wait()
	require.Zero(t, budget.Reserved())
}

func countOrdered(ctx context.Context, fixture *orderedFixture, timeRange timestamp.TimeRange) (int, error) {
	result, err := fixture.query(ctx, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange})
	if err != nil {
		return 0, err
	}
	defer result.Release()
	traces := 0
	for r := result.Pull(); r != nil; r = result.Pull() {
		if r.Error != nil {
			return traces, r.Error
		}
		r.Charge.Release()
		traces++
	}
	return traces, nil
}

// A trace of many small spans takes far more than its content. A public stream is refused when that does not fit. The scan of a
// cluster may be for a query that collects its result, which is not charged for it.
func TestOrderedQueryChargesTheObjectsOfATrace(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	const spanCount = 20000
	var spans []orderedSpan
	for i := range spanCount {
		spans = append(spans, orderedSpan{
			traceID: "many", spanID: fmt.Sprintf("%d", i), body: "x", at: fixture.boundary.Add(time.Hour + time.Duration(i)*time.Millisecond), series: 1,
		})
	}
	fixture.write(t, spans)
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(2*time.Hour))
	q := orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}
	lease := &countingLease{limit: 2 << 20}
	ctx := query.WithBudgetLease(query.WithIncrementalResults(context.Background()), lease)
	result, err := fixture.query(ctx, q)
	require.NoError(t, err)
	trace := result.Pull()
	require.NoError(t, trace.Error)
	require.Len(t, trace.SpanIDs, spanCount)
	require.Greater(t, lease.Used(), lease.Limit()/2)
	require.Less(t, lease.Used(), lease.Limit())
	trace.Charge.Release()
	result.Release()
	require.Zero(t, lease.Used())

	_, err = fixture.query(query.WithPublicStream(ctx), q)
	require.ErrorContains(t, err, "trace many does not fit the query: over the limit")
	require.Zero(t, lease.Used())
	lease.limit = 8 << 20
	result, err = fixture.query(query.WithPublicStream(ctx), q)
	require.NoError(t, err)
	require.Len(t, collectResults(t, result), 1)
	result.Release()
	require.Zero(t, lease.Used())
}
