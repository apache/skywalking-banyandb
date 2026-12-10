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
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	vtrace "github.com/apache/skywalking-banyandb/pkg/query/vectorized/trace"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// collectResults drains a TraceQueryResult into a slice, asserting no per-result error.
func collectResults(t *testing.T, result model.TraceQueryResult) []*model.TraceResult {
	t.Helper()
	var got []*model.TraceResult
	for {
		r := result.Pull()
		if r == nil {
			break
		}
		require.NoError(t, r.Error)
		got = append(got, r)
	}
	return got
}

// traceIDsOf projects the trace IDs out of a result slice, in result order.
func traceIDsOf(results []*model.TraceResult) []string {
	ids := make([]string, 0, len(results))
	for _, r := range results {
		ids = append(ids, r.TID)
	}
	return ids
}

// newParityTSTable sets up an in-memory tsTable populated with the given trace sets.
func newParityTSTable(tb testing.TB, traceSets ...*traces) (*tsTable, func()) {
	tb.Helper()
	tmpPath, defFn := test.Space(require.New(tb))
	tst, tsErr := newTSTable(
		fs.NewLocalFileSystem(), tmpPath, common.Position{},
		logger.GetLogger("test"), timestamp.TimeRange{},
		option{flushTimeout: 0, mergePolicy: newDefaultMergePolicyForTesting(), protector: protector.Nop{}},
		nil,
	)
	require.NoError(tb, tsErr)
	for _, ts := range traceSets {
		tst.mustAddTraces(ts, nil)
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	return tst, func() { tst.Close(); defFn() }
}

func newParityTrace() *trace {
	return &trace{
		pm:         protector.Nop{},
		vectorized: vtrace.VectorizedConfig{BatchSize: 10, QueryMemoryMiB: 100},
	}
}

func pullLookupResult(
	ctx context.Context,
	tr *trace,
	tables []*tsTable,
	qo queryOptions,
	traceIDs []string,
	maxTraceSize int,
) (*vectorizedTraceQueryResult, error) {
	qo.traceIDs = traceIDs
	qo.maxTraces = maxTraceSize // what Query sets from the request's offset plus limit
	batch, batchErr := tr.buildVectorizedPhase1TraceBatch(ctx, qo, nil, sidx.QueryRequest{}, false, maxTraceSize)
	if batchErr != nil {
		return nil, batchErr
	}
	sb, sbErr := tr.buildVectorizedScanBatch(ctx, tables, qo, batch)
	if sbErr != nil {
		return nil, sbErr
	}
	return newVectorizedTraceQueryResult(ctx, sb, qo, nil, nil, nil, nil)
}

func pullOrderResult(
	ctx context.Context,
	tr *trace,
	tables []*tsTable,
	qo queryOptions,
	fakeSIDXInst *fakeSIDXWithSync,
	req sidx.QueryRequest,
	maxTraceSize int,
) (*vectorizedTraceQueryResult, error) {
	batch, batchErr := tr.buildVectorizedPhase1TraceBatch(ctx, qo, []sidx.SIDX{fakeSIDXInst}, req, true, maxTraceSize)
	if batchErr != nil {
		return nil, batchErr
	}
	sb, sbErr := tr.buildVectorizedScanBatch(ctx, tables, qo, batch)
	if sbErr != nil {
		return nil, sbErr
	}
	return newVectorizedTraceQueryResult(ctx, sb, qo, nil, nil, nil, nil)
}

// TestVectorizedLookup pins the vectorized traceID-lookup result: the traces the
// requested IDs resolve to, the MaxTraceSize cap, and the AC8 contract that an
// identity-only projection (nil or empty after omitIdentityTagProjection) yields
// r.Tags == nil.
func TestVectorizedLookup(t *testing.T) {
	tst, cleanup := newParityTSTable(t, tsTS1, tsTS2)
	defer cleanup()

	tr := newParityTrace()
	tables := []*tsTable{tst}

	tests := []struct {
		tagProjection *model.TagProjection
		name          string
		traceIDs      []string
		maxTraceSize  int
		wantCount     int
		wantNilTags   bool
	}{
		{name: "single trace", traceIDs: []string{"trace1"}, tagProjection: allTagProjections, wantCount: 1},
		{name: "all traces", traceIDs: []string{"trace1", "trace2", "trace3"}, tagProjection: allTagProjections, wantCount: 3},
		{name: "maxTraceSize=2", traceIDs: []string{"trace1", "trace2", "trace3"}, maxTraceSize: 2, tagProjection: allTagProjections, wantCount: 2},
		{name: "missing trace", traceIDs: []string{"trace-not-exist"}, tagProjection: allTagProjections, wantCount: 0},
		// The cap counts the traces that exist: an ID that is missing or repeated inside the window must not take the
		// place of a trace the limit allows.
		{
			name: "a missing ID before the others does not use up the cap", maxTraceSize: 2, tagProjection: allTagProjections,
			traceIDs: []string{"a-trace-that-does-not-exist", "trace1", "trace2", "trace3"}, wantCount: 2,
		},
		{
			name: "a missing ID among the others does not use up the cap", maxTraceSize: 2, tagProjection: allTagProjections,
			traceIDs: []string{"trace1", "not-here", "trace2", "trace3"}, wantCount: 2,
		},
		{
			name: "a repeated ID does not use up the cap", maxTraceSize: 2, tagProjection: allTagProjections,
			traceIDs: []string{"trace1", "trace1", "trace2", "trace3"}, wantCount: 2,
		},
		{
			name: "the cap is not reached when too few of the IDs exist", maxTraceSize: 3, tagProjection: allTagProjections,
			traceIDs: []string{"gone-1", "trace1", "gone-2", "trace2"}, wantCount: 2,
		},
		{
			name: "no cap returns every trace that exists", tagProjection: allTagProjections,
			traceIDs: []string{"gone", "trace1", "trace1", "trace2", "trace3"}, wantCount: 3,
		},
		// AC8: identity-only projection → after omitIdentityTagProjection strips identity tags the
		// storage-level projection is nil or empty; both push and pull must produce r.Tags == nil.
		{name: "nil projection (identity-stripped)", traceIDs: []string{"trace1"}, tagProjection: nil, wantCount: 1, wantNilTags: true},
		{name: "empty projection (identity-stripped)", traceIDs: []string{"trace1"}, tagProjection: &model.TagProjection{Names: []string{}}, wantCount: 1, wantNilTags: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			qo := queryOptions{
				TraceQueryOptions: model.TraceQueryOptions{TagProjection: tt.tagProjection},
				schemaTagTypes:    testSchemaTagTypes,
			}

			pullRes, pullErr := pullLookupResult(ctx, tr, tables, qo, tt.traceIDs, tt.maxTraceSize)
			require.NoError(t, pullErr)
			defer pullRes.Release()
			pullGot := collectResults(t, pullRes)

			require.Len(t, pullGot, tt.wantCount, "result count")
			require.Subset(t, tt.traceIDs, traceIDsOf(pullGot), "resolved a trace that was not requested")

			if tt.wantNilTags {
				for _, r := range pullGot {
					require.Nil(t, r.Tags, "must produce nil Tags for empty projection")
				}
			}
		})
	}
}

// TestVectorizedOrderMode pins the vectorized order-mode result: the traces come
// back in the SIDX key order (ASC and DESC), and MaxTraceSize caps the
// materialized set to the sorted top-N rather than truncating arbitrarily.
func TestVectorizedOrderMode(t *testing.T) {
	tst, cleanup := newParityTSTable(t, tsTS1)
	defer cleanup()

	tr := newParityTrace()
	tables := []*tsTable{tst}
	qo := queryOptions{
		TraceQueryOptions: model.TraceQueryOptions{TagProjection: allTagProjections},
		schemaTagTypes:    testSchemaTagTypes,
	}

	tests := []struct {
		name          string
		keys          []int64
		traceIDs      []string
		maxTraceSize  int
		wantCount     int
		wantPullCount int
		sortDir       modelv1.Sort
	}{
		{
			name:      "ASC order all traces",
			sortDir:   modelv1.Sort_SORT_ASC,
			keys:      []int64{1, 2, 3},
			traceIDs:  []string{"trace1", "trace2", "trace3"},
			wantCount: 3,
		},
		{
			name:      "DESC order all traces",
			sortDir:   modelv1.Sort_SORT_DESC,
			keys:      []int64{3, 2, 1},
			traceIDs:  []string{"trace3", "trace2", "trace1"},
			wantCount: 3,
		},
		{
			// MaxTraceSize (= offset+limit) caps the pull path's materialized trace set to
			// the sorted top-N. The push path streams lazily and emits all matches, relying
			// on the outer traceLimit to cap; so pull is the MaxTraceSize-prefix of push.
			name:          "ASC order MaxTraceSize=2 caps pull to top 2 (push streams all 3)",
			sortDir:       modelv1.Sort_SORT_ASC,
			keys:          []int64{1, 2, 3},
			traceIDs:      []string{"trace1", "trace2", "trace3"},
			maxTraceSize:  2,
			wantCount:     3,
			wantPullCount: 2,
		},
		{
			name:          "DESC order MaxTraceSize=2 caps pull to top 2 (push streams all 3)",
			sortDir:       modelv1.Sort_SORT_DESC,
			keys:          []int64{3, 2, 1},
			traceIDs:      []string{"trace3", "trace2", "trace1"},
			maxTraceSize:  2,
			wantCount:     3,
			wantPullCount: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			req := sidx.QueryRequest{
				Order: &index.OrderBy{Sort: tt.sortDir},
			}

			// Build response data — PartIDs=0 so bloom-filter fallback picks up the parts.
			respData := make([][]byte, len(tt.traceIDs))
			for dataIdx, tid := range tt.traceIDs {
				respData[dataIdx] = encodeTraceIDForTest(tid)
			}
			sids := make([]common.SeriesID, len(tt.traceIDs))
			partIDs := make([]uint64, len(tt.traceIDs))

			sharedResp := []*sidx.QueryResponse{
				{Keys: tt.keys, Data: respData, SIDs: sids, PartIDs: partIDs},
			}
			fakeSIDXInst := &fakeSIDXWithSync{
				fakeSIDX:      &fakeSIDX{responses: sharedResp},
				syncResponses: sharedResp,
			}

			pullRes, pullErr := pullOrderResult(ctx, tr, tables, qo, fakeSIDXInst, req, tt.maxTraceSize)
			require.NoError(t, pullErr)
			defer pullRes.Release()
			pullGot := collectResults(t, pullRes)

			// MaxTraceSize (= offset+limit) caps the materialized trace set to the sorted
			// top-N; tt.traceIDs is already listed in the sort direction under test, so the
			// expectation is its MaxTraceSize-prefix.
			wantPull := tt.wantCount
			if tt.wantPullCount > 0 {
				wantPull = tt.wantPullCount
			}
			require.Len(t, pullGot, wantPull, "result count")
			require.Equal(t, tt.traceIDs[:wantPull], traceIDsOf(pullGot), "traces not returned in sort-key order")
		})
	}
}

// TestVectorizedOverScanBound verifies AC3: with a MaxTraceSize cap, the pull path
// scans the IDs in windows and stops once it has found MaxTraceSize traces, so the
// phase-2 cursor count is strictly less than the uncapped cursor count on the same
// dataset.
func TestVectorizedOverScanBound(t *testing.T) {
	tst, cleanup := newParityTSTable(t, tsTS1, tsTS2)
	defer cleanup()

	tr := newParityTrace()
	ctx := context.Background()
	tables := []*tsTable{tst}
	qo := queryOptions{
		TraceQueryOptions: model.TraceQueryOptions{TagProjection: allTagProjections},
		schemaTagTypes:    testSchemaTagTypes,
	}

	buildCursorCount := func(traceIDs []string, maxSize int) int {
		localQO := qo
		localQO.traceIDs = traceIDs
		localQO.maxTraces = maxSize // what Query sets from the request's offset plus limit
		batch, batchErr := tr.buildVectorizedPhase1TraceBatch(ctx, localQO, nil, sidx.QueryRequest{}, false, maxSize)
		require.NoError(t, batchErr)
		sb, sbErr := tr.buildVectorizedScanBatch(ctx, tables, localQO, batch)
		require.NoError(t, sbErr)
		count := len(sb.cursors)
		releaseVectorizedScanBatch(sb)
		return count
	}

	allIDs := []string{"trace1", "trace2", "trace3"}
	uncappedCursors := buildCursorCount(allIDs, 0) // no cap → all 3 traces
	cappedCursors := buildCursorCount(allIDs, 2)   // capped → at most 2 traces

	require.Greater(t, uncappedCursors, 0, "uncapped query must scan at least one cursor")
	require.LessOrEqual(t, cappedCursors, uncappedCursors,
		"AC3: pull path with maxTraceSize=2 must scan ≤ cursors of uncapped query")
	require.Less(t, cappedCursors, uncappedCursors,
		"AC3: pull path with maxTraceSize=2 must scan fewer cursors than uncapped (early termination)")
}

// zeroQuotaProtector implements protector.Memory with zero available bytes,
// simulating a fully-exhausted memory quota.
type zeroQuotaProtector struct{ protector.Nop }

func (zeroQuotaProtector) AvailableBytes() int64 { return 0 }

func (zeroQuotaProtector) AcquireResource(_ context.Context, _ uint64) error {
	return fmt.Errorf("quota exhausted")
}

// TestVectorizedMemoryQuotaAC5 verifies AC5: the pull path respects the memory
// quota via t.pm.AvailableBytes() — quota=0 on a non-empty table returns an error
// (no cursors accumulated), matching the push path's scanPartsInline quota semantics.
func TestVectorizedMemoryQuotaAC5(t *testing.T) {
	tst, cleanup := newParityTSTable(t, tsTS1)
	defer cleanup()

	ctx := context.Background()
	tables := []*tsTable{tst}
	qo := queryOptions{
		TraceQueryOptions: model.TraceQueryOptions{TagProjection: allTagProjections},
		schemaTagTypes:    testSchemaTagTypes,
	}

	// Pull path with unlimited quota succeeds.
	unlimitedTrace := &trace{
		pm:         protector.Nop{},
		vectorized: vtrace.VectorizedConfig{BatchSize: 10, QueryMemoryMiB: 100},
	}
	qo.traceIDs = []string{"trace1"}
	unlimitedBatch, unlimitedBatchErr := unlimitedTrace.buildVectorizedPhase1TraceBatch(ctx, qo, nil, sidx.QueryRequest{}, false, 0)
	require.NoError(t, unlimitedBatchErr)
	unlimitedSB, unlimitedSBErr := unlimitedTrace.buildVectorizedScanBatch(ctx, tables, qo, unlimitedBatch)
	require.NoError(t, unlimitedSBErr, "unlimited quota must succeed on non-empty table")
	require.NotEmpty(t, unlimitedSB.cursors, "unlimited quota must yield cursors")
	releaseVectorizedScanBatch(unlimitedSB)

	// Pull path with zero quota (fully exhausted) returns a scan error when no cursors
	// have been accumulated yet, matching push path's "quota exceeded" early-exit.
	zeroQuotaTrace := &trace{
		pm:         zeroQuotaProtector{},
		vectorized: vtrace.VectorizedConfig{BatchSize: 10, QueryMemoryMiB: 100},
	}
	qo.traceIDs = []string{"trace1"}
	zeroBatch, zeroBatchErr := zeroQuotaTrace.buildVectorizedPhase1TraceBatch(ctx, qo, nil, sidx.QueryRequest{}, false, 0)
	require.NoError(t, zeroBatchErr)
	zeroSB, zeroSBErr := zeroQuotaTrace.buildVectorizedScanBatch(ctx, tables, qo, zeroBatch)
	require.Error(t, zeroSBErr, "AC5: zero-quota pull path must return error when no cursors were accumulated")
	require.Nil(t, zeroSB, "AC5: zero-quota scan batch must be nil on error")
}

// collectAllSpanMessages recursively collects span Message fields from a span tree.
func collectAllSpanMessages(spans []*commonv1.Span) []string {
	var msgs []string
	for _, s := range spans {
		if s == nil {
			continue
		}
		msgs = append(msgs, s.Message)
		msgs = append(msgs, collectAllSpanMessages(s.Children)...)
	}
	return msgs
}

// TestVectorizedTracingSpansAC7 verifies AC7: the pull path emits the same key
// spans as the push path — "part-selection" and "scan-blocks" — when a tracer
// is present in the context.
func TestVectorizedTracingSpansAC7(t *testing.T) {
	tst, cleanup := newParityTSTable(t, tsTS1)
	defer cleanup()

	tr := newParityTrace()
	tables := []*tsTable{tst}
	qo := queryOptions{
		TraceQueryOptions: model.TraceQueryOptions{TagProjection: allTagProjections},
		schemaTagTypes:    testSchemaTagTypes,
	}
	qo.traceIDs = []string{"trace1"}

	tracer, tracingCtx := query.NewTracer(context.Background(), "ac7-test")

	batch, batchErr := tr.buildVectorizedPhase1TraceBatch(tracingCtx, qo, nil, sidx.QueryRequest{}, false, 0)
	require.NoError(t, batchErr)
	sb, sbErr := tr.buildVectorizedScanBatch(tracingCtx, tables, qo, batch)
	require.NoError(t, sbErr)
	releaseVectorizedScanBatch(sb)

	allMsgs := collectAllSpanMessages(tracer.ToProto().Spans)
	require.Contains(t, allMsgs, "part-selection", "AC7: pull path must emit part-selection span")
	require.Contains(t, allMsgs, "scan-blocks", "AC7: pull path must emit scan-blocks span")
}

// TestVectorizedTTLExpired verifies AC9: when TTL-expired segment filtering
// produces an empty tables slice (as SelectSegments returns nothing for expired
// data), the vectorized path returns zero results rather than erroring.
func TestVectorizedTTLExpired(t *testing.T) {
	tr := newParityTrace()
	ctx := context.Background()
	qo := queryOptions{
		TraceQueryOptions: model.TraceQueryOptions{TagProjection: allTagProjections},
		schemaTagTypes:    testSchemaTagTypes,
	}
	traceIDs := []string{"trace1", "trace2"}

	// Empty tables simulates all segments being TTL-expired (SelectSegments returned nothing).
	emptyTables := []*tsTable{}

	pullRes, pullErr := pullLookupResult(ctx, tr, emptyTables, qo, traceIDs, 0)
	require.NoError(t, pullErr)
	defer pullRes.Release()

	require.Empty(t, collectResults(t, pullRes), "must return no results for TTL-expired (empty) tables")
}

// setExcludeSpan sets the ExcludeSpan query option. It goes through reflection so that the
// test reports a missing option as an assertion failure instead of a build failure.
func setExcludeSpan(t *testing.T, qo *queryOptions, exclude bool) {
	t.Helper()
	field := reflect.ValueOf(&qo.TraceQueryOptions).Elem().FieldByName("ExcludeSpan")
	require.True(t, field.IsValid(), "model.TraceQueryOptions must have an ExcludeSpan option")
	field.SetBool(exclude)
}

// TestVectorizedExcludeSpan verifies that a span-excluded read returns the same traces,
// span IDs and projected tag values as the full read, with one nil span per span ID.
func TestVectorizedExcludeSpan(t *testing.T) {
	tst, cleanup := newParityTSTable(t, tsTS1, tsTS2)
	defer cleanup()

	tr := newParityTrace()
	ctx := context.Background()
	tables := []*tsTable{tst}
	traceIDs := []string{"trace1", "trace2", "trace3"}
	qo := queryOptions{
		TraceQueryOptions: model.TraceQueryOptions{TagProjection: allTagProjections},
		schemaTagTypes:    testSchemaTagTypes,
	}

	fullRes, fullErr := pullLookupResult(ctx, tr, tables, qo, traceIDs, 0)
	require.NoError(t, fullErr)
	defer fullRes.Release()
	want := collectResults(t, fullRes)
	require.Len(t, want, len(traceIDs))
	for _, r := range want {
		require.NotEmpty(t, r.SpanIDs)
		for _, span := range r.Spans {
			require.NotEmpty(t, span, "the full read must return the span bytes")
		}
	}

	excludedQO := qo
	setExcludeSpan(t, &excludedQO, true)
	excludedRes, excludedErr := pullLookupResult(ctx, tr, tables, excludedQO, traceIDs, 0)
	require.NoError(t, excludedErr)
	defer excludedRes.Release()
	got := collectResults(t, excludedRes)

	require.Len(t, got, len(want))
	for i := range want {
		require.Equal(t, want[i].TID, got[i].TID)
		require.Equal(t, want[i].Key, got[i].Key)
		require.Equal(t, want[i].SpanIDs, got[i].SpanIDs, "trace %s span IDs", want[i].TID)
		require.Equal(t, want[i].Tags, got[i].Tags, "trace %s tag values", want[i].TID)
		require.Len(t, got[i].Spans, len(got[i].SpanIDs), "trace %s must keep one span slot per span ID", want[i].TID)
		for spanIdx, span := range got[i].Spans {
			require.Nil(t, span, "trace %s span %d must be excluded", want[i].TID, spanIdx)
		}
	}
}

// TestVectorizedExcludeSpanMemoryBudget verifies that a query whose span bodies exceed the
// memory budget succeeds when spans are excluded, because only the span IDs and the projected
// tags are charged.
func TestVectorizedExcludeSpanMemoryBudget(t *testing.T) {
	// Each span is larger than a merged block may grow, so the two spans stay in separate blocks even when
	// their parts merge, and together they exceed the 1 MiB budget below.
	const spanSize = maxUncompressedSpanSize + 1024
	bigTraces := func(spanID, strValue string) *traces {
		return &traces{
			traceIDs:   []string{"big-trace"},
			timestamps: []int64{1},
			tags: [][]*tagValue{{
				{tag: "strTag", valueType: pbv1.ValueTypeStr, value: []byte(strValue)},
			}},
			spans:   [][]byte{bytes.Repeat([]byte{'x'}, spanSize)},
			spanIDs: []string{spanID},
		}
	}
	// A merge would join the two spans into one block, which the budget lets through as the first block.
	tmpPath, defFn := test.Space(require.New(t))
	defer defFn()
	tst, tsErr := newTSTable(
		fs.NewLocalFileSystem(), tmpPath, common.Position{},
		logger.GetLogger("test"), timestamp.TimeRange{},
		option{flushTimeout: 0, mergePolicy: newMergePolicy(3, 1, run.Bytes(1)), protector: protector.Nop{}},
		nil,
	)
	require.NoError(t, tsErr)
	defer tst.Close()
	tst.mustAddTraces(bigTraces("big-span-1", "v1"), nil)
	time.Sleep(100 * time.Millisecond)
	tst.mustAddTraces(bigTraces("big-span-2", "v2"), nil)
	time.Sleep(100 * time.Millisecond)

	tr := newParityTrace()
	ctx := context.Background()
	tables := []*tsTable{tst}
	traceIDs := []string{"big-trace"}
	qo := queryOptions{
		TraceQueryOptions: model.TraceQueryOptions{TagProjection: &model.TagProjection{Names: []string{"strTag"}}},
		schemaTagTypes:    testSchemaTagTypes,
		QueryMemoryMiB:    1,
	}

	_, fullErr := pullLookupResult(ctx, tr, tables, qo, traceIDs, 0)
	require.ErrorIs(t, fullErr, errVectorizedTraceQueryMemoryBudgetExceeded, "the span bodies must exceed the budget")

	setExcludeSpan(t, &qo, true)
	res, err := pullLookupResult(ctx, tr, tables, qo, traceIDs, 0)
	require.NoError(t, err, "span IDs and projected tags fit the budget")
	defer res.Release()
	got := collectResults(t, res)
	require.Len(t, got, 1)
	require.Equal(t, "big-trace", got[0].TID)
	require.ElementsMatch(t, []string{"big-span-1", "big-span-2"}, got[0].SpanIDs)
	require.Len(t, got[0].Spans, 2)
	for _, span := range got[0].Spans {
		require.Nil(t, span)
	}
	require.Len(t, got[0].Tags, 1)
	require.Equal(t, "strTag", got[0].Tags[0].Name)
	require.Len(t, got[0].Tags[0].Values, 2)
}
