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

package stream

import (
	"container/heap"
	"context"
	"errors"
	"fmt"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
)

// timestampRowWindow pins only the ordering columns and selected row positions.
// Projected payload is decoded one contributing block at a time.
type timestampRowWindow struct {
	rows    []timestampSelectedRow
	retired []orderedHeldCursor
	charged uint64
	limit   int
}

type timestampSelectedRow struct {
	cursor orderedHeldCursor
	row    int
}

func (v *orderedTSVecScan) releaseTimestampPayload() {
	if v.payloadHead != nil {
		releaseHeldBlock(v.payload, v.lease, v.mem)
		v.payload = heldCursor{}
		v.payloadHead = nil
	}
}

func releaseTimestampCursor(cursor orderedHeldCursor, v *orderedTSVecScan) {
	if v.payloadHead == cursor.held.bc {
		v.releaseTimestampPayload()
	}
	if !cursor.headOnly {
		releaseHeldBlock(cursor.held, v.lease, v.mem)
		return
	}
	// Heads are not pooled with payload cursors: doing so would let the head pool
	// retain previously decoded payload buffers without a query owner.
	if cursor.held.leaseBytes > 0 && v.lease != nil {
		v.lease.Refund(cursor.held.leaseBytes)
	}
	if cursor.held.memBytes > 0 && v.mem != nil {
		v.mem.Release(cursor.held.memBytes)
	}
}

func (w *timestampRowWindow) release(v *orderedTSVecScan) {
	for _, cursor := range w.retired {
		releaseTimestampCursor(cursor, v)
	}
	if w.charged > 0 && v.lease != nil {
		v.lease.Refund(w.charged)
	}
	w.rows = nil
	w.retired = nil
	w.charged = 0
}

func (w *timestampRowWindow) consume(v *orderedTSVecScan, n int) {
	clear(w.rows[:n])
	w.rows = w.rows[n:]
	remaining := w.retired[:0]
	for _, cursor := range w.retired {
		needed := false
		for _, row := range w.rows {
			if row.cursor.held.bc == cursor.held.bc {
				needed = true
				break
			}
		}
		if needed {
			remaining = append(remaining, cursor)
		} else {
			releaseTimestampCursor(cursor, v)
		}
	}
	clear(w.retired[len(remaining):])
	w.retired = remaining
}

func (v *orderedTSVecScan) loadTimestampHead(ctx context.Context, bs *blockScanResult) (heldCursor, error) {
	// New heads take precedence over the optional one-block payload cache.
	v.releaseTimestampPayload()
	if err := ctx.Err(); err != nil {
		return heldCursor{}, err
	}
	projected := false
	for _, projection := range bs.qo.TagProjection {
		if _, ok := bs.bm.tagFamilies[projection.Family]; ok {
			projected = true
			break
		}
	}
	if !projected {
		return heldCursor{}, nil
	}
	// Reserve decoded columns, metadata, and the temporary compressed read before
	// allocating. The compressed buffer is released after the read.
	retained := roundUpSlab(bs.bm.count*16 + blockMetadataBytes(&bs.bm) + 512)
	scratch := bs.bm.timestamps.size
	if v.lease != nil {
		if err := v.lease.Charge(retained + scratch); err != nil {
			return heldCursor{}, err
		}
	}
	held := heldCursor{leaseBytes: retained}
	if v.lease == nil {
		held.leaseBytes = 0
	}
	if v.mem != nil {
		if err := v.mem.Reserve(int64(retained + scratch)); err != nil {
			if v.lease != nil {
				v.lease.Refund(retained + scratch)
			}
			return heldCursor{}, fmt.Errorf("%w: %w", ErrQueryMemoryBudgetExceeded, err)
		}
		held.memBytes = int64(retained)
	}
	bc := &blockCursor{}
	bc.init(bs.p, &bs.bm, bs.qo)
	bc.timestamps, bc.elementIDs = mustReadTimestampsFrom(
		make([]int64, 0, bc.bm.count), make([]uint64, 0, bc.bm.count), &bc.bm.timestamps, int(bc.bm.count), bc.p.timestamps)
	if v.lease != nil {
		v.lease.Refund(scratch)
	}
	if v.mem != nil {
		v.mem.Release(int64(scratch))
	}
	// Compact the same time/filter selection as loadData, retaining physical
	// occurrence order even when IDs and timestamps repeat.
	count := 0
	for i, ts := range bc.timestamps {
		selected := ts >= bc.minTimestamp && ts <= bc.maxTimestamp
		if bc.elementFilter != nil {
			selected = bc.elementFilter.Contains(bc.elementIDs[i])
		}
		if selected {
			bc.timestamps[count] = ts
			bc.elementIDs[count] = bc.elementIDs[i]
			count++
		}
	}
	bc.timestamps = bc.timestamps[:count]
	bc.elementIDs = bc.elementIDs[:count]
	held.bc = bc
	if count == 0 {
		releaseTimestampCursor(orderedHeldCursor{held: held, headOnly: true}, v)
		return heldCursor{}, nil
	}
	if !v.asc {
		bc.idx = count - 1
	}
	return held, nil
}

func (v *orderedTSVecScan) NextBatch(ctx context.Context) (*vectorized.RecordBatch, error) {
	if v.closed {
		return nil, nil
	}
	if v.failErr != nil {
		return nil, v.failErr
	}
	if err := ctx.Err(); err != nil {
		v.failErr = err
		return nil, err
	}
	if v.window == nil {
		if err := v.collectTimestampWindow(ctx); err != nil {
			v.failErr = err
			return nil, err
		}
		if v.window == nil {
			return nil, nil
		}
	}
	count := len(v.window.rows)
	if v.window.limit > 0 {
		count = min(count, v.window.limit)
	}
	for {
		batch, err := v.materializeTimestampWindow(ctx, count)
		if errors.Is(err, errIndexWindowTooLarge) && count > 1 {
			count = max(1, count/2)
			continue
		}
		if err != nil {
			v.failErr = err
			return nil, err
		}
		v.window.limit = count
		v.window.consume(v, count)
		if len(v.window.rows) == 0 {
			v.window.release(v)
			v.window = nil
		}
		v.growOutputBatchTarget()
		return batch, nil
	}
}

func (v *orderedTSVecScan) collectTimestampWindow(ctx context.Context) error {
	target := v.outputBatchTarget()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(v.active.cursors) == 0 && len(v.pendingBlocks.blocks) == 0 && v.pbmIdx >= len(v.pendingPBMs) {
			if v.window != nil && len(v.window.rows) > 0 {
				return nil
			}
			more, err := v.advancePartGroup(ctx)
			if err != nil || !more {
				return err
			}
		}
		if err := v.admitPending(ctx); err != nil {
			return err
		}
		if len(v.active.cursors) == 0 {
			continue
		}
		if v.window == nil {
			top := v.active.cursors[0].held.bc
			estimate := max(v.rowBytesHint, top.bm.uncompressedSizeBytes/uint64(max(len(top.timestamps), 1))+uint64(len(v.schema.Columns))*192)
			if maxBytes := query.BatchBytes(ctx, query.ScanChunkRowBytes); maxBytes > 0 {
				target = min(target, max(1, int(maxBytes/max(estimate, 1))))
			}
			// Keep selection metadata proportional to one output window, not scan size.
			charge := roundUpSlab(uint64(target)*192 + 128)
			if v.lease != nil {
				if err := v.lease.Charge(charge); err != nil {
					return err
				}
			} else {
				charge = 0
			}
			v.window = &timestampRowWindow{rows: make([]timestampSelectedRow, 0, target), charged: charge}
		}
		top := v.active.cursors[0]
		v.window.rows = append(v.window.rows, timestampSelectedRow{cursor: top, row: top.held.bc.idx})
		if v.asc {
			top.held.bc.idx++
		} else {
			top.held.bc.idx--
		}
		if top.held.bc.idx < 0 || top.held.bc.idx >= len(top.held.bc.timestamps) {
			retired := heap.Pop(&v.active).(orderedHeldCursor)
			v.window.retired = append(v.window.retired, retired)
		} else {
			heap.Fix(&v.active, 0)
		}
		if len(v.window.rows) >= target {
			return nil
		}
	}
}

func newTimestampOutput(schema *vectorized.BatchSchema, count int) *vectorized.RecordBatch {
	batch := vectorized.NewRecordBatch(schema, count)
	for _, column := range batch.Columns {
		tags, isTag := column.(*vectorized.TypedColumn[*modelv1.TagValue])
		for range count {
			if isTag {
				tags.Append(pbv1.NullTagValue)
			} else {
				column.AppendNull()
			}
		}
	}
	batch.Len = count
	return batch
}

func setTimestampOutputRow(batch *vectorized.RecordBatch, destination int, bc *blockCursor, row int) {
	schema := batch.Schema
	batch.Columns[schema.TimestampIndex()].(*vectorized.TypedColumn[int64]).SetAt(destination, bc.timestamps[row])
	batch.Columns[schema.ElementIDIndex()].(*vectorized.TypedColumn[int64]).SetAt(destination, vstream.ElementIDToColumn(bc.elementIDs[row]))
	batch.Columns[schema.SeriesIDIndex()].(*vectorized.TypedColumn[int64]).SetAt(destination, vstream.SeriesIDToColumn(uint64(bc.bm.seriesID)))
	for _, family := range bc.tagFamilies {
		for _, tag := range family.tags {
			column, ok := schema.TagIndex(family.name, tag.name)
			if !ok {
				continue
			}
			value := pbv1.NullTagValue
			schemaType, known := bc.schemaTagTypes[tag.name]
			if len(tag.values) > row && known && schemaType == tag.valueType {
				value = mustDecodeTagValue(tag.valueType, tag.values[row])
			}
			batch.Columns[column].(*vectorized.TypedColumn[*modelv1.TagValue]).SetAt(destination, value)
		}
	}
}

func (v *orderedTSVecScan) materializeTimestampWindow(ctx context.Context, count int) (result *vectorized.RecordBatch, err error) {
	owner := &leaseChargeOwner{lease: v.lease}
	bytes := orderedBatchCapBytes(v.schema, count)
	if err = chargeTimestampOutput(owner, bytes); err != nil {
		if count > 1 && errors.Is(err, protector.ErrQueryResourceExhausted) {
			return nil, errIndexWindowTooLarge
		}
		return nil, err
	}
	batch := newTimestampOutput(v.schema, count)
	if owner.bytes > 0 {
		batch.Owners.Pin(owner)
	}
	defer func() {
		if result == nil {
			v.releaseTimestampPayload()
			batch.ReleaseOwners()
		}
	}()
	maxBytes := query.BatchBytes(ctx, query.ScanChunkRowBytes)
	payloadBytes := uint64(0)
	visited := make(map[*blockCursor]bool)
	// Consume the cached block before another source evicts it, while destination
	// positions keep the externally visible timestamp order unchanged.
	first := 0
	for i, selected := range v.window.rows[:count] {
		if selected.cursor.held.bc == v.payloadHead {
			first = i
			break
		}
	}
	for offset := range count {
		selected := v.window.rows[(first+offset)%count]
		source := selected.cursor.held.bc
		if visited[source] {
			continue
		}
		visited[source] = true
		loaded := selected.cursor.held
		if selected.cursor.headOnly && source == v.payloadHead {
			loaded = v.payload
		} else if selected.cursor.headOnly {
			v.releaseTimestampPayload()
			var bs blockScanResult
			bs.p = source.p
			bs.bm = source.bm
			bs.qo = v.ts.qo
			bs.qo.elementFilter = source.elementFilter
			loaded, err = loadHeldBlock(ctx, &bs, v.sm.indexSchema.Load().(indexSchema), v.tmpBlock, v.lease, v.mem, &v.budgetEngaged, true)
			if err != nil {
				if count > 1 && (errors.Is(err, protector.ErrQueryResourceExhausted) || errors.Is(err, vectorized.ErrMemoryBudgetExceeded)) {
					return nil, errIndexWindowTooLarge
				}
				return nil, err
			}
			if loaded.bc != nil {
				v.payloadHead, v.payload = source, loaded
			}
		}
		if loaded.bc == nil {
			return nil, errors.New("stream timestamp head lost its projected block")
		}
		err = func() error {
			for destination, pick := range v.window.rows[:count] {
				if pick.cursor.held.bc != source {
					continue
				}
				if cancelErr := ctx.Err(); cancelErr != nil {
					return cancelErr
				}
				rowBytes := timestampOutputRowBytes(loaded.bc, v.schema, pick.row)
				v.rowBytesHint = max(v.rowBytesHint, rowBytes)
				payloadBytes += rowBytes
				if maxBytes > 0 && payloadBytes > maxBytes && count > 1 {
					return errIndexWindowTooLarge
				}
				if chargeErr := chargeTimestampOutput(owner, bytes+rowBytes); chargeErr != nil {
					if selected.cursor.headOnly && count > 1 && errors.Is(chargeErr, protector.ErrQueryResourceExhausted) {
						return errIndexWindowTooLarge
					}
					return chargeErr
				}
				bytes += rowBytes
				setTimestampOutputRow(batch, destination, loaded.bc, pick.row)
			}
			return nil
		}()
		if err != nil {
			return nil, err
		}
	}
	return batch, nil
}
