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
	"cmp"
	"encoding/binary"
	"math"
	"slices"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/aggregation"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

// buildAggInputCountIdx returns, per agg in aggs, the input-schema column
// index of the agg's PartialCount sidecar. The sidecar is the next column
// after the agg's value column whose name equals "<value>__agg_count"
// (mirroring the AggModeMap output convention in
// buildAggOutputLayout / meanCountSuffix). The slot is -1 when no sidecar
// exists — i.e. non-MEAN aggs in any mode, or any agg under
// AggModeAll/AggModeMap (those modes never consume Partial state). The
// slot lookup is keyed on column NAME rather than positional offset so
// that a producer reordering the count sidecar (or omitting it for
// non-MEAN) does not silently mis-bind here.
func buildAggInputCountIdx(input *vectorized.BatchSchema, aggs []AggSpec, mode AggMode) []int {
	idx := make([]int, len(aggs))
	for i := range aggs {
		idx[i] = -1
	}
	if mode != AggModeReduce {
		return idx
	}
	for i, agg := range aggs {
		if agg.Func != AggMean {
			continue
		}
		valueDef := input.Columns[agg.InputCol]
		countName := valueDef.Name + meanCountSuffix
		// Walk forward from the value column — count sidecar must follow
		// its value column in the AggModeMap output, so a sequential scan
		// finds it in O(1) without rebuilding a name-to-index map.
		for j := agg.InputCol + 1; j < len(input.Columns); j++ {
			if input.Columns[j].Name == countName {
				idx[i] = j
				break
			}
		}
	}
	return idx
}

// markDedupSeen records (dedupScope, shardID, groupKey) in the replica-dedup
// map and reports whether it was already present. Returns true when the row
// is a replica duplicate that the caller must skip; false when the row is
// new and has just been recorded. AggModeReduce only — the caller guards
// the invocation on mode so this helper does not re-check.
//
// dedupSeen keys on a length-prefixed (dedupScope || shardID || groupKey)
// byte string, matching the row path's hashWithShard semantics in
// measure_plan_distributed.go: same shard + same group ⇒ duplicate;
// different shards with the same group are preserved (their keys differ
// in the shardID prefix and Combine into the same group bucket without
// being dedup'd). The scope (SetDedupScope) keeps apart storage groups
// and their stages, which number their shards from 0, and the nodes of a group without replicas.
//
// When the input schema has no RoleShardID column (shardIDIdx == -1 — a
// degenerate fixture that pre-dates the storage bridge), dedup falls back
// to the group key alone. This is the safest behavior: we cannot
// distinguish replicas without a shard id, so we treat every (group_key)
// pair as the single contribution.
func (a *BatchAggregation) markDedupSeen(b *vectorized.RecordBatch, rowIdx int, groupKey []byte) (bool, error) {
	var shardID int64
	if a.shardIDIdx >= 0 {
		if shardCol, ok := b.Columns[a.shardIDIdx].(*vectorized.TypedColumn[int64]); ok {
			data := shardCol.Data()
			if rowIdx >= 0 && rowIdx < len(data) {
				shardID = data[rowIdx]
			}
		}
	}
	dedupKey := binary.LittleEndian.AppendUint64(a.dedupScratch[:0], uint64(a.dedupScope))
	dedupKey = binary.LittleEndian.AppendUint64(dedupKey, uint64(shardID))
	dedupKey = append(dedupKey, groupKey...)
	a.dedupScratch = dedupKey
	// The map-index conversion does not allocate; own the key only on insert.
	if _, seen := a.dedupSeen[string(dedupKey)]; seen {
		return true, nil
	}
	if a.ranked {
		if reserveErr := a.reserve(int64(len(dedupKey)) + distinctEntryOverhead); reserveErr != nil {
			return false, reserveErr
		}
	}
	a.dedupSeen[string(dedupKey)] = struct{}{}
	return false, nil
}

// rowKey encodes the group key of a row. replica reports that another replica of the same shard already sent
// this (shard, group_key) pair, which AggModeReduce drops.
func (a *BatchAggregation) rowKey(b *vectorized.RecordBatch, keyCols []vectorized.Column, rowIdx int) (key []byte, replica bool, err error) {
	if a.ranked {
		a.scanRow++
		if err = a.growKeyBuffers(cellBytes(b, keyCols, rowIdx)); err != nil {
			return nil, false, err
		}
	}
	key = a.computeKey(b, rowIdx)
	if a.mode != AggModeReduce {
		return key, false, nil
	}
	replica, err = a.markDedupSeen(b, rowIdx, key)
	if replica && a.ranked {
		// The group is in this scan too, maybe earlier than in the one its row was taken from.
		a.claimRank(a.groups[string(key)])
	}
	return key, replica, err
}

// growKeyBuffers makes both key buffers hold a key of the given size.
func (a *BatchAggregation) growKeyBuffers(size int64) error {
	if size <= a.scratchCharged {
		return nil
	}
	// The old buffers live until the new ones replace them.
	if reserveErr := a.reserve(2 * size); reserveErr != nil {
		return reserveErr
	}
	a.keyScratch, a.dedupScratch = make([]byte, 0, size), make([]byte, 0, size)
	old := 2 * a.scratchCharged
	a.scratchCharged = size
	a.tracker.Release(old)
	a.reserved -= old
	return nil
}

// claimRank gives group the place of the current row, unless an earlier row or scan has it. Only ranked groups
// have a place.
func (a *BatchAggregation) claimRank(group *aggGroup) {
	if !a.ranked {
		return
	}
	if group.rank.row == 0 || a.scan < group.rank.scan {
		group.rank = groupRank{scan: a.scan, row: a.scanRow}
	}
}

// RankByTime makes the aggregation emit its groups in the order a time-ordered scan creates them. The scan must then
// give the rows of each series in time order, but may give the series in any order.
func (a *BatchAggregation) RankByTime() { a.timeRanked = true }

// claimTimeRank gives group the place of row rowIdx, unless it has an earlier one.
func (a *BatchAggregation) claimTimeRank(group *aggGroup, b *vectorized.RecordBatch, rowIdx int, created bool) {
	if !a.timeRanked {
		return
	}
	ts := b.Columns[b.Schema.TimestampIndex()].(*vectorized.TypedColumn[int64]).Data()[rowIdx]
	if !created && ts > group.rank.scan {
		return
	}
	sid := b.Columns[b.Schema.SeriesIDIndex()].(*vectorized.TypedColumn[int64]).Data()[rowIdx]
	// Series ids are unsigned: flipping the sign bit keeps their order in an int64.
	rank := groupRank{scan: ts, row: sid ^ math.MinInt64}
	if !created && rank.compare(group.rank) >= 0 {
		return
	}
	group.rank = rank
	for i, tIdx := range a.tagIndices {
		// Null shares its key with the zero value; the group shows the one of its first row.
		if col := b.Columns[tIdx]; !created && group.tagCols[i].IsNull(0) != col.IsNull(rowIdx) {
			group.tagCols[i] = vectorized.NewColumnForType(a.inputSchema.Columns[tIdx].Type, 1)
			cloneOneValue(group.tagCols[i], col, rowIdx)
		}
	}
}

func (r groupRank) compare(o groupRank) int {
	return cmp.Or(cmp.Compare(r.scan, o.scan), cmp.Compare(r.row, o.row))
}

// sortByRank puts the groups in the order a reduction of one scan after the other creates them.
func (a *BatchAggregation) sortByRank() {
	slices.SortFunc(a.insertion, func(x, y *aggGroup) int { return x.rank.compare(y.rank) })
}

// combinePartial reads one input row's Partial state into the slot's
// aggregation.Reduce accumulator. The value column is spec.InputCol; the
// count sidecar (MEAN only) lives at countIdx (-1 if absent). Null value
// rows are skipped (consistent with Map-side fold, which also skips nulls
// when accumulating — see fold above).
//
// For non-MEAN aggregations Partial.Count is left zero; aggregation.Reduce's
// Combine ignores it and only inspects Value. For MEAN, Partial.Count is
// the per-shard rowcount and Combine.Val divides total Sum by total Count.
//
// The Reduce accumulator's numeric type matches the slot (intReduce or
// floatReduce). The input column type must agree with the slot's
// inputIsFloat — a mismatch is a producer/planner bug, not a data error,
// so this code asserts the type via the cast and panics on a mismatch
// (the planner builds Map and Reduce in matched pairs, so a divergence
// is unrecoverable).
func (a *BatchAggregation) combinePartial(b *vectorized.RecordBatch, rowIdx int, slot *aggSlot, spec AggSpec, countIdx int) {
	col := b.Columns[spec.InputCol]
	if col.IsNull(rowIdx) {
		return
	}
	if slot.inputIsFloat {
		p := aggregation.Partial[float64]{Value: partialFloatValue(col, rowIdx)}
		if countIdx >= 0 {
			p.Count = partialFloatValue(b.Columns[countIdx], rowIdx)
		}
		slot.floatReduce.Combine(p)
		return
	}
	p := aggregation.Partial[int64]{Value: partialIntValue(col, rowIdx)}
	if countIdx >= 0 {
		p.Count = partialIntValue(b.Columns[countIdx], rowIdx)
	}
	slot.intReduce.Combine(p)
}

func partialIntValue(col vectorized.Column, rowIdx int) int64 {
	switch c := col.(type) {
	case *vectorized.TypedColumn[int64]:
		return c.Data()[rowIdx]
	case *vectorized.TypedColumn[float64]:
		return int64(c.Data()[rowIdx])
	case *vectorized.TypedColumn[*modelv1.FieldValue]:
		fv := c.Data()[rowIdx]
		if fv == nil {
			return 0
		}
		switch value := fv.GetValue().(type) {
		case *modelv1.FieldValue_Int:
			return value.Int.GetValue()
		case *modelv1.FieldValue_Float:
			return int64(value.Float.GetValue())
		}
		return 0
	default:
		valueCol := col.(*vectorized.TypedColumn[int64])
		return valueCol.Data()[rowIdx]
	}
}

func partialFloatValue(col vectorized.Column, rowIdx int) float64 {
	switch c := col.(type) {
	case *vectorized.TypedColumn[float64]:
		return c.Data()[rowIdx]
	case *vectorized.TypedColumn[int64]:
		return float64(c.Data()[rowIdx])
	case *vectorized.TypedColumn[*modelv1.FieldValue]:
		fv := c.Data()[rowIdx]
		if fv == nil {
			return 0
		}
		switch value := fv.GetValue().(type) {
		case *modelv1.FieldValue_Float:
			return value.Float.GetValue()
		case *modelv1.FieldValue_Int:
			return float64(value.Int.GetValue())
		}
		return 0
	default:
		valueCol := col.(*vectorized.TypedColumn[float64])
		return valueCol.Data()[rowIdx]
	}
}

// writeReduce emits the slot's reduced final value to the typed output
// column. Mirrors aggSlot.write but reads from the Reduce accumulator
// (whose Val() handles MEAN finalization by dividing Sum by Count).
func (s *aggSlot) writeReduce(col vectorized.Column) {
	if s.intReduce != nil {
		col.(*vectorized.TypedColumn[int64]).Append(s.intReduce.Val())
		return
	}
	col.(*vectorized.TypedColumn[float64]).Append(s.floatReduce.Val())
}
