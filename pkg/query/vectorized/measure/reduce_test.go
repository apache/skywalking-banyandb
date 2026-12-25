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

package measure

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

// bucketPartialSchema is "shard_id, timestamp (bucket), tag.default.g,
// field out (sum partial)" — the AggModeMap partial shape for a bucketed
// tag GroupBy + Agg (design §7.2's leading-timestamp-key layout).
func bucketPartialSchema() *vectorized.BatchSchema {
	return vectorized.NewBatchSchema([]vectorized.ColumnDef{
		{Role: vectorized.RoleShardID, Name: shardIDOutputName, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleTimestamp, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleTag, TagFamily: "default", Name: "g", Type: vectorized.ColumnTypeString},
		{Role: vectorized.RoleField, Name: "out", Type: vectorized.ColumnTypeInt64},
	})
}

// bucketPartialRow is one input row for bucketPartialBatch.
type bucketPartialRow struct {
	g     string
	shard int64
	ts    int64
	v     int64
}

func bucketPartialBatch(rows ...bucketPartialRow) *vectorized.RecordBatch {
	s := bucketPartialSchema()
	b := vectorized.NewRecordBatch(s, len(rows))
	shardCol := b.Columns[0].(*vectorized.TypedColumn[int64])
	tsCol := b.Columns[1].(*vectorized.TypedColumn[int64])
	gCol := b.Columns[2].(*vectorized.TypedColumn[string])
	vCol := b.Columns[3].(*vectorized.TypedColumn[int64])
	for _, r := range rows {
		shardCol.Append(r.shard)
		tsCol.Append(r.ts)
		gCol.Append(r.g)
		vCol.Append(r.v)
	}
	b.Len = len(rows)
	return b
}

// TestResolveKeyIndices_Bucketed_ResolvesTimestampAsLeadingKey pins design
// §7.2's distributed seam: bucketed=true resolves the RoleTimestamp column
// index ahead of any tag key indices.
func TestResolveKeyIndices_Bucketed_ResolvesTimestampAsLeadingKey(t *testing.T) {
	s := bucketPartialSchema()
	idx, err := resolveKeyIndices(s, "default", []string{"g"}, true)
	if err != nil {
		t.Fatalf("resolveKeyIndices: %v", err)
	}
	if len(idx) != 2 || idx[0] != 1 || idx[1] != 2 {
		t.Fatalf("keyIndices = %v, want [1 2] (timestamp then tag g)", idx)
	}
}

// TestResolveKeyIndices_BucketOnly_NoTagKeys pins the bucket-only GroupBy
// case: bucketed=true with no keyTagNames still resolves a non-nil
// keyIndices (grouping by bucket alone), not the scalar-reduce nil.
func TestResolveKeyIndices_BucketOnly_NoTagKeys(t *testing.T) {
	s := bucketPartialSchema()
	idx, err := resolveKeyIndices(s, "default", nil, true)
	if err != nil {
		t.Fatalf("resolveKeyIndices: %v", err)
	}
	if len(idx) != 1 || idx[0] != 1 {
		t.Fatalf("keyIndices = %v, want [1] (timestamp only)", idx)
	}
}

// TestResolveKeyIndices_Bucketed_MissingTimestampColumn_Errors pins design
// §10's mixed-version guard: a bucketed reduce whose schema carries no
// RoleTimestamp column — an older data node ignored time_bucket — hard-errors
// rather than silently collapsing the series to one row per tag group.
func TestResolveKeyIndices_Bucketed_MissingTimestampColumn_Errors(t *testing.T) {
	s := vectorized.NewBatchSchema([]vectorized.ColumnDef{
		{Role: vectorized.RoleShardID, Name: shardIDOutputName, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleTag, TagFamily: "default", Name: "g", Type: vectorized.ColumnTypeString},
		{Role: vectorized.RoleField, Name: "out", Type: vectorized.ColumnTypeInt64},
	})
	if _, err := resolveKeyIndices(s, "default", []string{"g"}, true); err == nil {
		t.Fatal("a bucketed reduce over a schema with no RoleTimestamp column must error")
	}
}

// TestResolveKeyIndices_DuplicateNameAcrossFamilies_ResolvesRequestedFamily
// pins the PR review finding that motivated adding keyTagFamily:
// tag-family validation does not reject the same tag name in two families
// (design doc §5.1), so a valid schema can have "g" in both "fam1" and
// "fam2". Matching by name alone would silently bind to whichever family
// happens to come first in schema.Columns, corrupting a distributed
// bucketed reduce whose GroupBy actually targets the other family. The fix
// must resolve the column belonging to the REQUESTED family regardless of
// column order.
func TestResolveKeyIndices_DuplicateNameAcrossFamilies_ResolvesRequestedFamily(t *testing.T) {
	s := vectorized.NewBatchSchema([]vectorized.ColumnDef{
		{Role: vectorized.RoleShardID, Name: shardIDOutputName, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleTag, TagFamily: "fam1", Name: "g", Type: vectorized.ColumnTypeString},
		{Role: vectorized.RoleTag, TagFamily: "fam2", Name: "g", Type: vectorized.ColumnTypeString},
		{Role: vectorized.RoleField, Name: "out", Type: vectorized.ColumnTypeInt64},
	})
	idx, err := resolveKeyIndices(s, "fam2", []string{"g"}, false)
	if err != nil {
		t.Fatalf("resolveKeyIndices: %v", err)
	}
	if len(idx) != 1 || idx[0] != 2 {
		t.Fatalf("keyIndices = %v, want [2] (fam2's g column, not fam1's at index 1)", idx)
	}
}

// TestResolveKeyIndices_NotBucketed_Unaffected pins that bucketed=false
// preserves the pre-existing behavior exactly (no timestamp resolution).
func TestResolveKeyIndices_NotBucketed_Unaffected(t *testing.T) {
	idx, err := resolveKeyIndices(bucketPartialSchema(), "default", nil, false)
	if err != nil {
		t.Fatalf("resolveKeyIndices: %v", err)
	}
	if idx != nil {
		t.Fatalf("keyIndices = %v, want nil (scalar reduce, unaffected by an unrelated timestamp column)", idx)
	}
}

// TestReducePartialBatches_Bucketed_CombinesAcrossShards pins the
// distributed reduce end to end: two shards' partials for the same
// (bucket, tag) combine into one summed row, and a different bucket stays
// separate.
func TestReducePartialBatches_Bucketed_CombinesAcrossShards(t *testing.T) {
	p1 := bucketPartialBatch(
		bucketPartialRow{shard: 1, ts: 0, g: "a", v: 3},
		bucketPartialRow{shard: 1, ts: 1000, g: "a", v: 7},
	)
	p2 := bucketPartialBatch(
		bucketPartialRow{shard: 2, ts: 0, g: "a", v: 4},
	)
	batches, _, err := ReducePartialBatches(
		[]*vectorized.RecordBatch{p1, p2},
		"default", []string{"g"}, true,
		[]AggReduceSpec{{OutputName: "out", Func: AggSum}},
		64, vectorized.NewMemoryTracker(1<<30),
	)
	if err != nil {
		t.Fatalf("ReducePartialBatches: %v", err)
	}
	got := map[string]int64{}
	for _, b := range batches {
		tsCol := b.Columns[0].(*vectorized.TypedColumn[int64])
		gCol := b.Columns[1].(*vectorized.TypedColumn[string])
		vCol := b.Columns[2].(*vectorized.TypedColumn[int64])
		for i := 0; i < b.Len; i++ {
			got[formatBucketKey(tsCol.Data()[i], gCol.Data()[i])] = vCol.Data()[i]
		}
	}
	want := map[string]int64{"a|0": 7, "a|1000": 7}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("sum[%s] = %d, want %d (full result: %v)", k, got[k], v, got)
		}
	}
	if len(got) != len(want) {
		t.Fatalf("result set size = %d, want %d: %v", len(got), len(want), got)
	}
}

// TestReducePartialBatches_Bucketed_GloballySortsAcrossNodePartials pins the
// review finding that motivated BatchAggregation.SortInsertionByBucket:
// each node partial arrives already bucket-ascending (design §7.2 streams
// per node), but consuming them frame by frame only yields piecewise
// ascending insertion order — node A's [2000, 3000] followed by node B's
// [1000, 2000] would insert as [2000, 3000, 1000] without a final sort.
// iteratorFromBatches's offset/limit pagination (design §7.5) requires the
// reduced result to be globally bucket-ascending, not just per-partial.
func TestReducePartialBatches_Bucketed_GloballySortsAcrossNodePartials(t *testing.T) {
	nodeA := bucketPartialBatch(
		bucketPartialRow{shard: 1, ts: 2000, g: "a", v: 2},
		bucketPartialRow{shard: 1, ts: 3000, g: "a", v: 3},
	)
	nodeB := bucketPartialBatch(
		bucketPartialRow{shard: 2, ts: 1000, g: "a", v: 1},
		bucketPartialRow{shard: 2, ts: 2000, g: "a", v: 20},
	)
	batches, _, err := ReducePartialBatches(
		[]*vectorized.RecordBatch{nodeA, nodeB},
		"default", []string{"g"}, true,
		[]AggReduceSpec{{OutputName: "out", Func: AggSum}},
		64, vectorized.NewMemoryTracker(1<<30),
	)
	if err != nil {
		t.Fatalf("ReducePartialBatches: %v", err)
	}
	var gotTS []int64
	for _, b := range batches {
		tsCol := b.Columns[0].(*vectorized.TypedColumn[int64])
		for i := 0; i < b.Len; i++ {
			gotTS = append(gotTS, tsCol.Data()[i])
		}
	}
	wantTS := []int64{1000, 2000, 3000}
	if len(gotTS) != len(wantTS) {
		t.Fatalf("bucket timestamps = %v, want %v", gotTS, wantTS)
	}
	for i, want := range wantTS {
		if gotTS[i] != want {
			t.Fatalf("bucket timestamps = %v, want globally ascending %v", gotTS, wantTS)
		}
	}
}

// TestReducePartialBatches_Bucketed_MixedVersionOldNodeFirst_Errors pins
// design §10: when the first non-empty partial lacks a RoleTimestamp
// column (an old node that ignored time_bucket), the reduce hard-errors
// immediately rather than silently reducing on tags alone.
func TestReducePartialBatches_Bucketed_MixedVersionOldNodeFirst_Errors(t *testing.T) {
	oldNodeSchema := vectorized.NewBatchSchema([]vectorized.ColumnDef{
		{Role: vectorized.RoleShardID, Name: shardIDOutputName, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleTag, TagFamily: "default", Name: "g", Type: vectorized.ColumnTypeString},
		{Role: vectorized.RoleField, Name: "out", Type: vectorized.ColumnTypeInt64},
	})
	oldPartial := vectorized.NewRecordBatch(oldNodeSchema, 1)
	oldPartial.Columns[0].(*vectorized.TypedColumn[int64]).Append(1)
	oldPartial.Columns[1].(*vectorized.TypedColumn[string]).Append("a")
	oldPartial.Columns[2].(*vectorized.TypedColumn[int64]).Append(5)
	oldPartial.Len = 1

	_, _, err := ReducePartialBatches(
		[]*vectorized.RecordBatch{oldPartial},
		"default", []string{"g"}, true,
		[]AggReduceSpec{{OutputName: "out", Func: AggSum}},
		64, vectorized.NewMemoryTracker(1<<30),
	)
	if err == nil {
		t.Fatal("a bucketed reduce whose first partial has no RoleTimestamp column must error")
	}
}

// TestReducePartialBatches_Bucketed_MixedVersionOldNodeSecond_Errors is the
// other ordering of the same mixed-version scenario: a new node's partial
// (with RoleTimestamp) defines the schema, and an old node's partial (without
// it) arrives later — caught by the existing schemaCompatible structural
// check rather than resolveKeyIndices.
func TestReducePartialBatches_Bucketed_MixedVersionOldNodeSecond_Errors(t *testing.T) {
	newPartial := bucketPartialBatch(bucketPartialRow{shard: 1, ts: 0, g: "a", v: 1})

	oldNodeSchema := vectorized.NewBatchSchema([]vectorized.ColumnDef{
		{Role: vectorized.RoleShardID, Name: shardIDOutputName, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleTag, TagFamily: "default", Name: "g", Type: vectorized.ColumnTypeString},
		{Role: vectorized.RoleField, Name: "out", Type: vectorized.ColumnTypeInt64},
	})
	oldPartial := vectorized.NewRecordBatch(oldNodeSchema, 1)
	oldPartial.Columns[0].(*vectorized.TypedColumn[int64]).Append(2)
	oldPartial.Columns[1].(*vectorized.TypedColumn[string]).Append("a")
	oldPartial.Columns[2].(*vectorized.TypedColumn[int64]).Append(5)
	oldPartial.Len = 1

	_, _, err := ReducePartialBatches(
		[]*vectorized.RecordBatch{newPartial, oldPartial},
		"default", []string{"g"}, true,
		[]AggReduceSpec{{OutputName: "out", Func: AggSum}},
		64, vectorized.NewMemoryTracker(1<<30),
	)
	if err == nil {
		t.Fatal("a schema-mismatched later partial must error")
	}
}

// scalarPartialSchema is "shard_id, tag.default.g, field out (sum partial)"
// — the AggModeMap partial shape for a scalar (non-bucketed) tag GroupBy +
// Agg.
func scalarPartialSchema() *vectorized.BatchSchema {
	return vectorized.NewBatchSchema([]vectorized.ColumnDef{
		{Role: vectorized.RoleShardID, Name: shardIDOutputName, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleTag, TagFamily: "default", Name: "g", Type: vectorized.ColumnTypeString},
		{Role: vectorized.RoleField, Name: "out", Type: vectorized.ColumnTypeInt64},
	})
}

// scalarPartialRow is one input row for scalarPartialBatch. shard is unique
// per row so AggModeReduce's replica dedup (keyed on shard_id + group_key,
// see markDedupSeen) never collapses two of these rows into one.
type scalarPartialRow struct {
	g     string
	shard int64
	v     int64
}

func scalarPartialBatch(rows []scalarPartialRow) *vectorized.RecordBatch {
	s := scalarPartialSchema()
	b := vectorized.NewRecordBatch(s, len(rows))
	shardCol := b.Columns[0].(*vectorized.TypedColumn[int64])
	gCol := b.Columns[1].(*vectorized.TypedColumn[string])
	vCol := b.Columns[2].(*vectorized.TypedColumn[int64])
	for _, r := range rows {
		shardCol.Append(r.shard)
		gCol.Append(r.g)
		vCol.Append(r.v)
	}
	b.Len = len(rows)
	return b
}

// sumReducedByGroup sums the "out" field of every reduced batch, keyed by
// the "g" tag — the scalar-reduce output layout is [tag g, field out] (no
// shard column; AggModeReduce never emits one).
func sumReducedByGroup(t *testing.T, batches []*vectorized.RecordBatch) map[string]int64 {
	t.Helper()
	got := map[string]int64{}
	for _, b := range batches {
		gCol := b.Columns[0].(*vectorized.TypedColumn[string])
		vCol := b.Columns[1].(*vectorized.TypedColumn[int64])
		for i := 0; i < b.Len; i++ {
			got[gCol.Data()[i]] += vCol.Data()[i]
		}
	}
	return got
}

// TestReducePartialBatches_OverUint16Boundary_SumsCorrectly is design §5's
// gate (§9 case (f)): a single partial spanning more than math.MaxUint16
// rows must reduce to the same per-group sums as the same data split across
// several smaller partials.
//
// Before the chunking fix, BatchAggregation.Consume drives its per-row loop
// from activeIndices, which materializes a nil Selection as []uint16 across
// [0, b.Len). A uint16 fully covers indices [0, maxSafeLen) — 65,536 values,
// 0..65535 — so a batch of exactly maxSafeLen rows is still safe; totalRows
// here is one past that (maxSafeLen+1 = 65,537 rows), which is the smallest
// batch that actually wraps: index 65536 (the last row) overflows to 0, so
// activeIndices visits physical row 0 twice and physical row 65536 not at
// all. Row values are distinct per row (v = i+1) specifically so this
// cannot cancel out even where row 0 and row 65536 land in the same group:
// the duplicated contribution (1) and the dropped one (65537) are far
// apart, so the affected group's sum comes out wrong by a large amount
// rather than merely "off by one". The reduce does not error on this — it
// must be checked on value.
func TestReducePartialBatches_OverUint16Boundary_SumsCorrectly(t *testing.T) {
	const maxSafeLen = math.MaxUint16 + 1 // 65536: largest nil-Selection batch length that does not wrap.
	const totalRows = maxSafeLen + 1      // one past the boundary.
	const numGroups = 3

	rows := make([]scalarPartialRow, totalRows)
	want := map[string]int64{}
	for i := range rows {
		g := fmt.Sprintf("g%d", i%numGroups)
		v := int64(i) + 1
		rows[i] = scalarPartialRow{shard: int64(i), g: g, v: v}
		want[g] += v
	}

	t.Run("single_oversized_partial", func(t *testing.T) {
		batches, _, err := ReducePartialBatches(
			[]*vectorized.RecordBatch{scalarPartialBatch(rows)},
			"default", []string{"g"}, false,
			[]AggReduceSpec{{OutputName: "out", Func: AggSum}},
			1024, vectorized.NewMemoryTracker(1<<30),
		)
		if err != nil {
			t.Fatalf("ReducePartialBatches: %v", err)
		}
		got := sumReducedByGroup(t, batches)
		for g, wantSum := range want {
			if got[g] != wantSum {
				t.Errorf("sum[%s] = %d, want %d (full result: %v)", g, got[g], wantSum, got)
			}
		}
		if len(got) != len(want) {
			t.Fatalf("result set size = %d, want %d: %v", len(got), len(want), got)
		}
	})

	t.Run("same_data_split_across_smaller_partials", func(t *testing.T) {
		const chunk = 8000 // several partials, each well under batchSize's own bound.
		var partials []*vectorized.RecordBatch
		for start := 0; start < len(rows); start += chunk {
			end := min(start+chunk, len(rows))
			partials = append(partials, scalarPartialBatch(rows[start:end]))
		}
		batches, _, err := ReducePartialBatches(
			partials,
			"default", []string{"g"}, false,
			[]AggReduceSpec{{OutputName: "out", Func: AggSum}},
			1024, vectorized.NewMemoryTracker(1<<30),
		)
		if err != nil {
			t.Fatalf("ReducePartialBatches: %v", err)
		}
		got := sumReducedByGroup(t, batches)
		for g, wantSum := range want {
			if got[g] != wantSum {
				t.Errorf("sum[%s] = %d, want %d (full result: %v)", g, got[g], wantSum, got)
			}
		}
		if len(got) != len(want) {
			t.Fatalf("result set size = %d, want %d: %v", len(got), len(want), got)
		}
	})
}

// reducedTestSchema is the AggModeReduce output shape ApplyTopToReduce
// consumes: one tag key column plus a field value column, no shard column
// (AggModeReduce never emits one).
func reducedTestSchema() *vectorized.BatchSchema {
	return vectorized.NewBatchSchema([]vectorized.ColumnDef{
		{Role: vectorized.RoleTag, TagFamily: "default", Name: "g", Type: vectorized.ColumnTypeString},
		{Role: vectorized.RoleField, Name: "out", Type: vectorized.ColumnTypeInt64},
	})
}

func reducedTestBatch(groups []string, values []int64) *vectorized.RecordBatch {
	s := reducedTestSchema()
	b := vectorized.NewRecordBatch(s, len(groups))
	gCol := b.Columns[0].(*vectorized.TypedColumn[string])
	vCol := b.Columns[1].(*vectorized.TypedColumn[int64])
	for i := range groups {
		gCol.Append(groups[i])
		vCol.Append(values[i])
	}
	b.Len = len(groups)
	return b
}

func collectReducedValues(batches []*vectorized.RecordBatch) []int64 {
	var out []int64
	for _, b := range batches {
		vCol := b.Columns[1].(*vectorized.TypedColumn[int64])
		for i := 0; i < b.Len; i++ {
			out = append(out, vCol.Data()[i])
		}
	}
	return out
}

// TestApplyTopToReduce_OverUint16Boundary_SelectsCorrectTopN is this
// follow-up's §9(f)-equivalent gate for ApplyTopToReduce. reduced here is
// normally ReduceRawFrames/ReducePartialBatches's own NextBatch-paginated
// output, so this builds the oversized batch directly rather than through
// a reduce, to prove ApplyTopToReduce is safe on its own terms rather than
// only because its current callers happen to always pre-page their input.
//
// Before this function chunked its own input, BatchTop.Consume drove its
// per-row loop from activeIndices directly on the whole oversized batch.
// Design §5's guard in activeIndices turns that into a hard error rather
// than a silently wrong top-N (verified: reverting this function's
// chunking reproduces exactly that error on this test). After chunking,
// the correct top-3 by value is selected regardless.
func TestApplyTopToReduce_OverUint16Boundary_SelectsCorrectTopN(t *testing.T) {
	const totalRows = math.MaxUint16 + 2 // one past the []uint16 selection boundary.
	groups := make([]string, totalRows)
	values := make([]int64, totalRows)
	for i := range groups {
		groups[i] = fmt.Sprintf("g%d", i)
		values[i] = int64(i)
	}
	batch := reducedTestBatch(groups, values)

	topped, topErr := ApplyTopToReduce(
		[]*vectorized.RecordBatch{batch},
		ReduceTopSpec{FieldName: "out", N: 3, Asc: false},
		1024,
	)
	if topErr != nil {
		t.Fatalf("ApplyTopToReduce: %v", topErr)
	}
	got := collectReducedValues(topped)
	want := []int64{totalRows - 1, totalRows - 2, totalRows - 3}
	if len(got) != len(want) {
		t.Fatalf("top-3: got %d rows, want %d: %v", len(got), len(want), got)
	}
	for i, wantVal := range want {
		if got[i] != wantVal {
			t.Fatalf("top-3 row %d: got value=%d, want %d (all: %v)", i, got[i], wantVal, got)
		}
	}
}

func TestRankedReducerChargesEveryCopyOfAKey(t *testing.T) {
	tracker := vectorized.NewMemoryTracker(1 << 30)
	reducer := NewPartialReducer(nil, "default", []string{"g"}, true, []AggReduceSpec{{OutputName: "out", Func: AggSum}}, 4, tracker)
	reducer.RankForTop()
	const mib = int64(1 << 20)
	// A key is kept in the group's key, its tag and the dedup set, and the longest one also in the two key buffers.
	for _, tc := range []struct {
		name     string
		size     int64
		wantHeld int64
	}{{"first", mib, 5 * mib}, {"short", 8, 5 * mib}, {"longer", 2 * mib, 13 * mib}} {
		batch := bucketPartialBatch(bucketPartialRow{g: strings.Repeat("x", int(tc.size)), ts: 1000, v: 1})
		require.NoError(t, reducer.Consume(batch))
		require.InDelta(t, tc.wantHeld+4096, tracker.Used(), 4096, tc.name)
	}
	reducer.Close()
	require.Zero(t, tracker.Used())
}

func TestRankedReducerChargesItsBatches(t *testing.T) {
	const batchSize = 2
	held := func(size int) (*PartialReducer, *vectorized.MemoryTracker) {
		tracker := vectorized.NewMemoryTracker(1 << 30)
		reducer := NewPartialReducer(nil, "default", []string{"g"}, true, []AggReduceSpec{{OutputName: "out", Func: AggSum}}, size, tracker)
		reducer.RankForTop()
		require.NoError(t, reducer.Consume(bucketPartialBatch(
			bucketPartialRow{g: "a", ts: 1000}, bucketPartialRow{g: "b", ts: 1000}, bucketPartialRow{g: "c", ts: 1000})))
		return reducer, tracker
	}
	whole, wholeTracker := held(3)
	defer whole.Close()
	reducer, tracker := held(batchSize)
	require.Equal(t, wholeTracker.Used()+emptyBatchBytes(bucketPartialSchema(), batchSize), tracker.Used(), "a partial over the batch size is copied in chunks")

	before := tracker.Used()
	top, err := NewReduceTop(reducer.OutputSchema(), ReduceTopSpec{FieldName: "out", N: 1}, batchSize, nil)
	require.NoError(t, err)
	require.NoError(t, top.Init(t.Context()))
	require.NoError(t, reducer.FinishIntoTop(t.Context(), top))
	require.Equal(t, before+emptyBatchBytes(reducer.OutputSchema(), batchSize), tracker.Peak(), "one batch of finished rows")
	require.Equal(t, before, tracker.Used())
	require.NoError(t, top.Close())
	reducer.Close()
	require.Zero(t, tracker.Used())
}

func TestRankedReducerChargesTagsApartFromTheKey(t *testing.T) {
	const tags, mib = 30, int64(1 << 20)
	defs := bucketPartialSchema().Columns
	for i := range tags {
		defs = append(defs, vectorized.ColumnDef{Role: vectorized.RoleTag, TagFamily: "default", Name: fmt.Sprintf("t%d", i), Type: vectorized.ColumnTypeString})
	}
	charge := func(tag string) int64 {
		batch := vectorized.NewRecordBatch(vectorized.NewBatchSchema(defs), 1)
		batch.Columns[0].(*vectorized.TypedColumn[int64]).Append(0)
		batch.Columns[1].(*vectorized.TypedColumn[int64]).Append(1000)
		batch.Columns[2].(*vectorized.TypedColumn[string]).Append("k")
		batch.Columns[3].(*vectorized.TypedColumn[int64]).Append(1)
		for i := range tags {
			batch.Columns[4+i].(*vectorized.TypedColumn[string]).Append(tag)
		}
		batch.Len = 1
		tracker := vectorized.NewMemoryTracker(1 << 30)
		reducer := NewPartialReducer(nil, "default", []string{"g"}, true, []AggReduceSpec{{OutputName: "out", Func: AggSum}}, 4, tracker)
		defer reducer.Close()
		reducer.RankForTop()
		require.NoError(t, reducer.Consume(batch))
		return tracker.Used()
	}
	short := charge("x")
	require.Greater(t, short, int64(tags*columnStructBytes), "each tag has a column of its own")
	require.InDelta(t, tags*mib, charge(strings.Repeat("x", int(mib)))-short, 4096, "a tag that is not a key is held once")
}

// rankedReducer holds groups in one bucket, to be finished in batches of two.
func rankedReducer(t *testing.T, tracker *vectorized.MemoryTracker, groups int) *PartialReducer {
	t.Helper()
	reducer := NewPartialReducer(nil, "default", []string{"g"}, true, []AggReduceSpec{{OutputName: "out", Func: AggSum}}, 2, tracker)
	t.Cleanup(reducer.Close)
	reducer.RankForTop()
	for g := range groups {
		require.NoError(t, reducer.Consume(bucketPartialBatch(bucketPartialRow{g: fmt.Sprintf("g%d", g), ts: 1000, v: int64(g)})))
	}
	return reducer
}

func TestFinishIntoTopRejectsAnotherLayout(t *testing.T) {
	tracker := vectorized.NewMemoryTracker(1 << 30)
	defs := bucketPartialSchema().Columns
	defs = append(defs[:3:3], vectorized.ColumnDef{Role: vectorized.RoleField, Name: "out", Type: vectorized.ColumnTypeFloat64})
	aggregated := vectorized.NewBatchSchema(defs[1:])
	top, err := NewReduceTop(aggregated, ReduceTopSpec{FieldName: "out", N: 2}, 2, tracker)
	require.NoError(t, err)
	require.NoError(t, top.Init(t.Context()))
	defer top.Close()
	require.ErrorContains(t, rankedReducer(t, tracker, 3).FinishIntoTop(t.Context(), top), "schema mismatch")
}

func TestFinishIntoTopStopsWhenCanceled(t *testing.T) {
	tracker := vectorized.NewMemoryTracker(1 << 30)
	reducer := rankedReducer(t, tracker, 3)
	top, err := NewReduceTop(reducer.OutputSchema(), ReduceTopSpec{FieldName: "out", N: 2}, 2, tracker)
	require.NoError(t, err)
	require.NoError(t, top.Init(t.Context()))
	defer top.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, reducer.FinishIntoTop(ctx, top), context.Canceled)
}

// The groups are already held, so each budget below what the Top needs is refused by one of its own reservations: the batch
// of finished rows, a row that enters, a row that replaces another, or the output batch.
func TestReduceTopReturnsItsMemoryWhereverTheBudgetEnds(t *testing.T) {
	refusedAt := map[string]int{}
	run := func(spare int64) bool {
		sizing := vectorized.NewMemoryTracker(1 << 30)
		rankedReducer(t, sizing, 6)
		tracker := vectorized.NewMemoryTracker(sizing.Peak() + spare)
		reducer := rankedReducer(t, tracker, 6)
		held := tracker.Used()
		// A wide output batch makes Finalize need more than the rows did.
		top, err := NewReduceTop(reducer.OutputSchema(), ReduceTopSpec{FieldName: "out", N: 2}, 64, tracker)
		require.NoError(t, err)
		require.NoError(t, top.Init(t.Context()))
		step := "finish"
		err = reducer.FinishIntoTop(t.Context(), top)
		if err != nil && top.inputCount > 0 {
			step = "enter"
			if top.inputCount > 2 {
				step = "replace"
			}
		}
		if err == nil {
			step = "output"
			err = top.Finalize(t.Context())
		}
		require.NoError(t, top.Close())
		require.Equal(t, held, tracker.Used())
		if err == nil {
			return true
		}
		require.ErrorIs(t, err, vectorized.ErrMemoryBudgetExceeded)
		refusedAt[step]++
		return false
	}
	for spare := int64(0); !run(spare); spare += 16 {
		require.Less(t, spare, int64(1<<20))
	}
	require.Len(t, refusedAt, 4, "every reservation must have been refused: %v", refusedAt)
}
