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
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/pkg/iter"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/logical"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// streamingPlan is the streaming capability under test. The tests reach it through an
// assertion, so a plan without it fails them instead of breaking their build.
type streamingPlan interface {
	ExecuteStream(ctx context.Context, emit func(model.TraceResult) error) error
}

func stageTrace(tid string, key int64, spanID, tagName string) model.TraceResult {
	return model.TraceResult{
		TID:     tid,
		Key:     key,
		Spans:   [][]byte{[]byte("span-" + spanID)},
		SpanIDs: []string{spanID},
		Tags:    []model.Tag{{Name: tagName, Values: []*modelv1.TagValue{strTagValueForDistributedTest(tagName + "-" + spanID)}}},
	}
}

// splitStages is a hot and a warm node that hold different spans of trace T under different keys.
func splitStages() *fakeDistributedContext {
	return &fakeDistributedContext{streams: []*fakeNodeStream{
		{name: "hot", chunks: oneTracePerChunk([]model.TraceResult{stageTrace("T", 10, "s1", "a"), stageTrace("U", 15, "u1", "a")})},
		{name: "warm", chunks: oneTracePerChunk([]model.TraceResult{stageTrace("T", 20, "s2", "b")})},
	}}
}

func limitedStreamPlan(sortByTraceID, desc bool, offset, limit uint32) *distributedTraceLimit {
	return &distributedTraceLimit{
		Parent: &Parent{Input: &distributedPlan{
			queryTemplate: &tracev1.QueryRequest{Name: "t"},
			sortByTraceID: sortByTraceID,
			desc:          desc,
		}},
		offset: offset,
		limit:  limit,
	}
}

func streamResults(ctx context.Context, t *testing.T, plan any, fake *fakeDistributedContext) ([]model.TraceResult, error) {
	t.Helper()
	streaming, ok := plan.(streamingPlan)
	require.True(t, ok, "%T must stream its merged traces", plan)
	var out []model.TraceResult
	err := streaming.ExecuteStream(executor.WithDistributedExecutionContext(ctx, fake), func(r model.TraceResult) error {
		out = append(out, r)
		return nil
	})
	for _, s := range fake.streams {
		assert.True(t, s.closed.Load(), "stream %s must be closed", s.name)
	}
	return out, err
}

func TestDistributedStreamSplitTraceAcrossStages(t *testing.T) {
	const (
		hotT    = `T key=10 spans=["span-s1"] ids=[s1] a=a-s1,`
		hotU    = `U key=15 spans=["span-u1"] ids=[u1] a=a-u1,`
		warmT   = `T key=20 spans=["span-s2"] ids=[s2] b=b-s2,`
		mergedT = `T key=10 spans=["span-s1" "span-s2"] ids=[s1 s2] a=a-s1,, b=,b-s2,`
	)
	for _, tc := range []struct {
		name          string
		want          []string
		sortByTraceID bool
		offset        uint32
		limit         uint32
	}{
		{name: "key order keeps the stages apart", limit: 10, want: []string{hotT, hotU, warmT}},
		{name: "offset counts entries", offset: 1, limit: 1, want: []string{hotU}},
		{name: "offset does not skip the later run of the same trace", offset: 2, limit: 1, want: []string{warmT}},
		{name: "limit counts entries", limit: 2, want: []string{hotT, hotU}},
		{name: "offset past the end", offset: 3, limit: 1, want: []string{}},
		{name: "trace ID order merges the stages", sortByTraceID: true, limit: 10, want: []string{mergedT, hotU}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := streamResults(context.Background(), t, limitedStreamPlan(tc.sortByTraceID, false, tc.offset, tc.limit), splitStages())
			require.NoError(t, err)
			require.Equal(t, tc.want, describeResults(got))
		})
	}

	t.Run("trace ID order equals the unary query", func(t *testing.T) {
		unary, err := limitedStreamPlan(true, false, 0, 10).Execute(executor.WithDistributedExecutionContext(context.Background(), splitStages()))
		require.NoError(t, err)
		require.Equal(t, []string{mergedT, hotU}, describeResults(collect(t, unary)))
	})

	t.Run("copies with one key become one entry", func(t *testing.T) {
		fake := &fakeDistributedContext{streams: []*fakeNodeStream{
			{name: "hot", chunks: oneTracePerChunk([]model.TraceResult{stageTrace("T", 10, "s1", "a")})},
			{name: "warm", chunks: oneTracePerChunk([]model.TraceResult{stageTrace("T", 10, "s2", "b")})},
		}}
		got, err := streamResults(context.Background(), t, limitedStreamPlan(false, false, 0, 10), fake)
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.ElementsMatch(t, []string{"s1", "s2"}, got[0].SpanIDs)
		require.Len(t, got[0].Tags, 2)
		for i, spanID := range got[0].SpanIDs {
			require.Equal(t, "span-"+spanID, string(got[0].Spans[i]))
			for _, tag := range got[0].Tags {
				want := ""
				if (spanID == "s1") == (tag.Name == "a") {
					want = tag.Name + "-" + spanID
				}
				require.Equal(t, want, tag.Values[i].GetStr().GetValue(), "tag %s of span %s", tag.Name, spanID)
			}
		}
	})
}

func TestDistributedStreamDescendingKeyOrder(t *testing.T) {
	fake := &fakeDistributedContext{streams: []*fakeNodeStream{
		{name: "hot", chunks: oneTracePerChunk([]model.TraceResult{stageTrace("U", 15, "u1", "a"), stageTrace("T", 10, "s1", "a")})},
		{name: "warm", chunks: oneTracePerChunk([]model.TraceResult{stageTrace("T", 20, "s2", "b"), stageTrace("V", -5, "v1", "b")})},
	}}
	got, err := streamResults(context.Background(), t, limitedStreamPlan(false, true, 0, 10), fake)
	require.NoError(t, err)
	ids := make([]string, 0, len(got))
	for _, r := range got {
		ids = append(ids, r.SpanIDs...)
	}
	require.Equal(t, []string{"s2", "u1", "s1", "v1"}, ids)
}

func TestDistributedStreamEmitsBeforeNodesFinish(t *testing.T) {
	fake := &fakeDistributedContext{streams: []*fakeNodeStream{
		{name: "hot", chunks: oneTracePerChunk([]model.TraceResult{stageTrace("T", 10, "s1", "a"), stageTrace("U", 15, "u1", "a")}), block: true},
		{name: "warm", chunks: oneTracePerChunk([]model.TraceResult{stageTrace("V", 20, "v1", "b")}), block: true},
	}}
	streaming, ok := any(limitedStreamPlan(false, false, 0, 10)).(streamingPlan)
	require.True(t, ok, "the distributed limit must stream its merged traces")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var got []string
	err := streaming.ExecuteStream(executor.WithDistributedExecutionContext(ctx, fake), func(r model.TraceResult) error {
		got = append(got, r.TID)
		// Both nodes are still open here: only the merge of T's run is complete.
		cancel()
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, []string{"T"}, got)
	for _, s := range fake.streams {
		require.True(t, s.closed.Load())
	}
}

func TestDistributedStreamLimitStopsOpenNodes(t *testing.T) {
	fake := splitStages()
	for _, s := range fake.streams {
		s.block = true
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	got, err := streamResults(ctx, t, limitedStreamPlan(false, false, 0, 1), fake)
	require.NoError(t, err)
	require.Len(t, got, 1)
}

func TestDistributedStreamFailures(t *testing.T) {
	nodeErr := errors.New("scan on node broken failed: boom")
	good := stageTrace("A", 1, "a1", "a")
	for _, tc := range []struct {
		wantErr error
		broken  *fakeNodeStream
		name    string
		want    int
	}{
		{name: "head", broken: &fakeNodeStream{name: "broken", err: nodeErr}, wantErr: nodeErr},
		{
			name:   "after a chunk",
			broken: &fakeNodeStream{name: "broken", chunks: oneTracePerChunk([]model.TraceResult{stageTrace("B", 2, "b1", "a")}), err: nodeErr},
			want:   1, wantErr: nodeErr,
		},
		{name: "ended without a last chunk", broken: &fakeNodeStream{name: "broken", err: io.ErrUnexpectedEOF}, wantErr: io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeDistributedContext{streams: []*fakeNodeStream{
				{name: "good", chunks: oneTracePerChunk([]model.TraceResult{good, stageTrace("C", 3, "c1", "a")})}, tc.broken,
			}}
			got, err := streamResults(context.Background(), t, limitedStreamPlan(false, false, 0, 10), fake)
			require.ErrorIs(t, err, tc.wantErr)
			require.ErrorContains(t, err, "broken")
			require.Len(t, got, tc.want)
		})
	}

	t.Run("head failure does not wait for a silent node", func(t *testing.T) {
		fake := &fakeDistributedContext{streams: []*fakeNodeStream{{name: "silent", block: true}, {name: "broken", err: nodeErr}}}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := streamResults(ctx, t, limitedStreamPlan(false, false, 0, 10), fake)
		require.ErrorIs(t, err, nodeErr)
	})

	t.Run("canceled while waiting for a head", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(50*time.Millisecond, cancel)
		_, err := streamResults(ctx, t, limitedStreamPlan(false, false, 0, 10),
			&fakeDistributedContext{streams: []*fakeNodeStream{{name: "silent", block: true}}})
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("node out of order", func(t *testing.T) {
		fake := &fakeDistributedContext{streams: []*fakeNodeStream{
			{name: "broken", chunks: oneTracePerChunk([]model.TraceResult{stageTrace("B", 2, "b1", "a"), stageTrace("A", 1, "a1", "a")})},
		}}
		_, err := streamResults(context.Background(), t, limitedStreamPlan(false, false, 0, 10), fake)
		require.ErrorContains(t, err, "out of order")
	})

	t.Run("open", func(t *testing.T) {
		openErr := errors.New("no active nodes")
		_, err := streamResults(context.Background(), t, limitedStreamPlan(false, false, 0, 10), &fakeDistributedContext{openErr: openErr})
		require.ErrorIs(t, err, openErr)
	})
}

func TestDistributedStreamStopsWhenEmitFails(t *testing.T) {
	fake := splitStages()
	streaming, ok := any(limitedStreamPlan(false, false, 0, 10)).(streamingPlan)
	require.True(t, ok, "the distributed limit must stream its merged traces")
	emitErr := errors.New("client is gone")
	err := streaming.ExecuteStream(executor.WithDistributedExecutionContext(context.Background(), fake), func(model.TraceResult) error { return emitErr })
	require.ErrorIs(t, err, emitErr)
	for _, s := range fake.streams {
		require.True(t, s.closed.Load())
	}
}

type failingTraceIterator struct {
	err  error
	rows []model.TraceResult
}

func (f *failingTraceIterator) Next() (model.TraceResult, bool) {
	if len(f.rows) == 0 {
		return model.TraceResult{Error: f.err}, false
	}
	r := f.rows[0]
	f.rows = f.rows[1:]
	return r, true
}

func (f *failingTraceIterator) Execute(context.Context) (iter.Iterator[model.TraceResult], error) {
	return f, nil
}

func (f *failingTraceIterator) Close() {}

func (f *failingTraceIterator) String() string { return "failing" }

func (f *failingTraceIterator) Children() []logical.Plan { return nil }

func (f *failingTraceIterator) Schema() logical.Schema { return nil }

// A group whose scan fails must fail the multi-group query, not shorten its result.
func TestTraceMergePlanReturnsGroupFailure(t *testing.T) {
	scanErr := errors.New("block is corrupted")
	plan := &traceMergePlan{subPlans: []logical.Plan{
		&failingTraceIterator{rows: []model.TraceResult{stageTrace("A", 1, "a1", "a")}, err: scanErr},
		&failingTraceIterator{rows: []model.TraceResult{stageTrace("B", 2, "b1", "a"), stageTrace("C", 3, "c1", "a")}},
	}}
	merged, err := plan.Execute(context.Background())
	require.NoError(t, err)
	for range 4 {
		result, ok := merged.Next()
		if result.Error != nil {
			require.ErrorIs(t, result.Error, scanErr)
			return
		}
		require.True(t, ok, "the failed group ended the merge without an error")
	}
	t.Fatal("the merge hid the failed group")
}

type countingLease struct {
	query.BudgetLease
	limit, used, peak uint64
	mu                sync.Mutex
}

func (l *countingLease) Charge(n uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.used+n > l.limit {
		return errors.New("allowance exhausted")
	}
	l.used += n
	l.peak = max(l.peak, l.used)
	return nil
}

func (l *countingLease) Refund(n uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.used -= n
}

func TestDistributedStreamMemory(t *testing.T) {
	const traces = 200
	rows := make([]model.TraceResult, 0, traces)
	for i := range traces {
		rows = append(rows, stageTrace(fmt.Sprintf("T%03d", i), int64(i), "s", "a"))
	}
	run := func(t *testing.T, limit uint32, allowance uint64, input []model.TraceResult) (*countingLease, error) {
		lease := &countingLease{limit: allowance}
		_, err := streamResults(query.WithBudgetLease(context.Background(), lease), t, limitedStreamPlan(false, false, 0, limit),
			&fakeDistributedContext{streams: []*fakeNodeStream{{name: "n", chunks: oneTracePerChunk(input)}}})
		require.Zero(t, lease.used, "everything charged must be refunded")
		return lease, err
	}
	t.Run("only traces in flight are charged", func(t *testing.T) {
		lease, err := run(t, traces, 1<<20, rows)
		require.NoError(t, err)
		require.Positive(t, lease.peak)
		require.Less(t, lease.peak, uint64(2000), "%d traces went through", traces)
	})
	t.Run("an early stop releases the rest", func(t *testing.T) {
		_, err := run(t, 3, 1<<20, rows)
		require.NoError(t, err)
	})
	t.Run("a run over the allowance fails", func(t *testing.T) {
		sameKey := make([]model.TraceResult, 0, traces)
		for i := range traces {
			sameKey = append(sameKey, stageTrace(fmt.Sprintf("T%03d", i), 7, "s", "a"))
		}
		_, err := run(t, traces, 2000, sameKey)
		require.ErrorContains(t, err, "allowance exhausted")
	})
}

// A data node lets every scan run while it advances, so it is here that a query that collects its result keeps its total
// limit. A streamed query has none.
func TestDistributedScanTimeBoundsOnlyTheCollectedResult(t *testing.T) {
	slowNodes := func() *fakeDistributedContext {
		var chunks []model.TraceResult
		for i := range 10 {
			chunks = append(chunks, stageTrace(fmt.Sprintf("T%d", i), int64(i), "s", "a"))
		}
		return &fakeDistributedContext{streams: []*fakeNodeStream{
			{name: "slow", delay: 5 * time.Second, chunks: oneTracePerChunk(chunks)}, {name: "fast", chunks: oneTracePerChunk(chunks[:1])},
		}}
	}
	plan := &distributedPlan{queryTemplate: &tracev1.QueryRequest{Name: "t"}}
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		_, err := plan.Execute(executor.WithDistributedExecutionContext(t.Context(), slowNodes()))
		require.ErrorContains(t, err, "trace scan timed out: context deadline exceeded")
		require.Equal(t, query.ScanTimeout, time.Since(start))
	})
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := plan.Execute(executor.WithDistributedExecutionContext(ctx, slowNodes()))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NotContains(t, err.Error(), "trace scan timed out", "the caller ran out of time, not the scan")
	})
	synctest.Test(t, func(t *testing.T) {
		results, err := streamResults(t.Context(), t, plan, slowNodes())
		require.NoError(t, err)
		require.Len(t, results, 10)
	})
}

// A filter over a failed read reports the failure. It would otherwise look like the end of the traces.
func TestTagFilterReportsTheFailureOfItsSource(t *testing.T) {
	readErr := errors.New("disk read failed")
	filtered := &traceTagFilterIterator{
		sourceIterator: &failingTraceIterator{err: readErr, rows: []model.TraceResult{stageTrace("T", 1, "s1", "a")}},
		tagFilter:      logical.DummyFilter,
	}
	result, ok := filtered.Next()
	require.True(t, ok)
	require.Equal(t, "T", result.TID)
	for range 2 {
		result, ok = filtered.Next()
		require.False(t, ok)
		require.ErrorIs(t, result.Error, readErr)
	}
}

type chargedPlan struct {
	logical.Plan
	scan failingTraceIterator
}

func (p *chargedPlan) Execute(ctx context.Context) (iter.Iterator[model.TraceResult], error) {
	return p.scan.Execute(ctx)
}

func (p *chargedPlan) Close() {}

func (p *chargedPlan) String() string { return "charged" }

// The merge of several groups reads ahead of what it returns. A query that stops early gives that back too.
func TestTraceMergeReleasesWhatItReadAhead(t *testing.T) {
	lease := &mergeLease{}
	ctx := query.WithBudgetLease(context.Background(), lease)
	plan := &traceMergePlan{}
	for group := range 3 {
		var rows []model.TraceResult
		for i := range 3 {
			row := stageTrace(fmt.Sprintf("T%d-%d", group, i), int64(10*i+group), "s", "a")
			require.NoError(t, query.Charge(ctx, 100))
			row.Charge = query.HoldCharge(ctx, 100)
			rows = append(rows, row)
		}
		plan.subPlans = append(plan.subPlans, &chargedPlan{scan: failingTraceIterator{rows: rows}})
	}
	results, err := plan.Execute(ctx)
	require.NoError(t, err)
	first, ok := results.Next()
	require.True(t, ok)
	require.EqualValues(t, 900, lease.used)
	first.Charge.Release()
	plan.Close()
	// Nobody has read the other traces, in a query their scan gives them back.
	var unread uint64
	for _, sub := range plan.subPlans {
		unread += 100 * uint64(len(sub.(*chargedPlan).scan.rows))
	}
	require.Equal(t, unread, lease.used)
}

// A group that fails before its first trace fails the merge before it takes a trace of another group, which would be lost
// with its charge.
func TestTraceMergeReleasesAllWhenAGroupFailsFirst(t *testing.T) {
	lease := &mergeLease{}
	ctx := query.WithBudgetLease(context.Background(), lease)
	scanErr := errors.New("block is corrupted")
	var rows []model.TraceResult
	for i := range 2 {
		row := stageTrace(fmt.Sprintf("T%d", i), int64(i), "s", "a")
		require.NoError(t, query.Charge(ctx, 100))
		row.Charge = query.HoldCharge(ctx, 100)
		rows = append(rows, row)
	}
	plan := &traceMergePlan{subPlans: []logical.Plan{
		&chargedPlan{scan: failingTraceIterator{err: scanErr}},
		&chargedPlan{scan: failingTraceIterator{rows: rows}},
	}}
	results, err := plan.Execute(ctx)
	require.NoError(t, err)
	result, ok := results.Next()
	require.False(t, ok)
	require.ErrorIs(t, result.Error, scanErr)
	plan.Close()
	require.EqualValues(t, 100*len(plan.subPlans[1].(*chargedPlan).scan.rows), lease.used, "only the traces nobody read are held")
}

type mergeLease struct{ used uint64 }

func (l *mergeLease) Charge(n uint64) error { l.used += n; return nil }
func (l *mergeLease) Refund(n uint64)       { l.used -= n }
func (l *mergeLease) Limit() uint64         { return 1 << 40 }
func (l *mergeLease) Used() uint64          { return l.used }
func (l *mergeLease) Owner() any            { return l }
