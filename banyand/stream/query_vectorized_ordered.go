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
	stdbytes "bytes"
	"container/heap"
	"context"
	"errors"
	"fmt"
	"sort"
	"sync/atomic"

	"github.com/apache/skywalking-banyandb/api/common"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/bytes"
	"github.com/apache/skywalking-banyandb/pkg/compress/zstd"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	"github.com/apache/skywalking-banyandb/pkg/index/nativeadapter"
	"github.com/apache/skywalking-banyandb/pkg/index/posting"
	"github.com/apache/skywalking-banyandb/pkg/index/posting/roaring"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	logicalstream "github.com/apache/skywalking-banyandb/pkg/query/logical/stream"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
)

const (
	// firstIndexWindow bounds the initial index-sort page so a small LIMIT or
	// progressive consumer emits its first chunk before pulling later index pages.
	firstIndexWindow = 256
	// orderedBlockCheckInterval bounds how often block metadata scans poll ctx.Done().
	orderedBlockCheckInterval = 64
	// orderedChargeSlab keeps every refundable ordered-scan charge strictly above
	// lookupChargeMax (1024 B) so accounting distinguishes them from permanent
	// series-lookup charges.
	orderedChargeSlab = 4096
	// orderedPendingPBMBytes estimates one retained orderedPendingPBM entry.
	orderedPendingPBMBytes = 24
	// orderedIndexHitBytes estimates one retained orderedIndexHit entry.
	orderedIndexHitBytes = 32
	// orderedRowIndexEntryBytes estimates one rowIndex map entry (key + slice header).
	orderedRowIndexEntryBytes = 64
	// orderedOrderKeyBytes estimates one marshaled order-key entry.
	orderedOrderKeyBytes = 32
)

var errIndexWindowTooLarge = errors.New("stream: ordered index window exceeds budget")

func roundUpSlab(size uint64) uint64 {
	if size == 0 {
		return 0
	}
	return ((size + orderedChargeSlab - 1) / orderedChargeSlab) * orderedChargeSlab
}

func blockMetadataBytes(bm *blockMetadata) uint64 {
	// Struct baseline plus tagFamilies and tagType map overheads.
	total := uint64(160)
	if len(bm.tagFamilies) > 0 {
		total += 64
		for k := range bm.tagFamilies {
			total += 48 + uint64(len(k)) + 16
		}
	}
	if len(bm.tagType) > 0 {
		total += 64 + uint64(len(bm.tagType))*40
	}
	return total
}

func orderedBatchCapBytes(schema *vectorized.BatchSchema, capacity int) uint64 {
	if schema == nil || capacity <= 0 {
		return 0
	}
	var perRow uint64
	for _, def := range schema.Columns {
		switch def.Type {
		case vectorized.ColumnTypeInt64, vectorized.ColumnTypeFloat64, vectorized.ColumnTypeTagValue, vectorized.ColumnTypeFieldValue:
			perRow += 8
		case vectorized.ColumnTypeString, vectorized.ColumnTypeDecimal:
			perRow += 16
		case vectorized.ColumnTypeBytes, vectorized.ColumnTypeStrArray, vectorized.ColumnTypeInt64Array:
			perRow += 24
		default:
			perRow += 16
		}
	}
	return uint64(len(schema.Columns))*64 + uint64(capacity)*perRow
}

func estimateBlockCursorRowBytes(bc *blockCursor, schema *vectorized.BatchSchema, row int) uint64 {
	// timestamp (8) + elemID (8) + seriesID (8) + rowIndex slice entry (16).
	total := uint64(40)
	for _, cf := range bc.tagFamilies {
		for _, c := range cf.tags {
			if _, ok := schema.TagIndex(cf.name, c.name); !ok {
				continue
			}
			total += 64
			if len(c.values) > row {
				total += uint64(len(c.values[row]))
			}
		}
	}
	return total
}

type leaseChargeOwner struct {
	lease query.BudgetLease
	bytes uint64
	refs  atomic.Int32
}

func (o *leaseChargeOwner) Retain() { o.refs.Add(1) }

func (o *leaseChargeOwner) Release() {
	if o.refs.Add(-1) == 0 && o.bytes > 0 && o.lease != nil {
		o.lease.Refund(o.bytes)
		o.bytes = 0
	}
}

// Ordered reports that emptyVecScan satisfies any global sort order.
func (emptyVecScan) Ordered() bool { return true }

type orderedPendingPBM struct {
	p   *part
	pbm *primaryBlockMetadata
}

type orderedPendingBlock struct {
	p         *part
	bm        blockMetadata
	metaBytes uint64
}

type orderedPendingBlockHeap struct {
	blocks []orderedPendingBlock
	asc    bool
}

func (h *orderedPendingBlockHeap) Len() int { return len(h.blocks) }

func (h *orderedPendingBlockHeap) Less(i, j int) bool {
	a, b := &h.blocks[i].bm, &h.blocks[j].bm
	if h.asc {
		if a.timestamps.min != b.timestamps.min {
			return a.timestamps.min < b.timestamps.min
		}
	} else if a.timestamps.max != b.timestamps.max {
		return a.timestamps.max > b.timestamps.max
	}
	return a.seriesID < b.seriesID
}

func (h *orderedPendingBlockHeap) Swap(i, j int) {
	h.blocks[i], h.blocks[j] = h.blocks[j], h.blocks[i]
}

func (h *orderedPendingBlockHeap) Push(x any) {
	h.blocks = append(h.blocks, x.(orderedPendingBlock))
}

func (h *orderedPendingBlockHeap) Pop() any {
	n := len(h.blocks) - 1
	item := h.blocks[n]
	h.blocks[n] = orderedPendingBlock{}
	h.blocks = h.blocks[:n]
	return item
}

// orderedTSVecScan yields rows in global timestamp order (ASC or DESC) without a
// full-scan sort breaker. Segments and disjoint part groups are visited strictly
// in timestamp order, and within each overlapping part group primary blocks and
// block headers are decoded lazily via a two-level watermark only when their
// [min, max] timestamp boundary can precede the active heap top.
type orderedTSVecScan struct {
	sm                   *stream
	schema               *vectorized.BatchSchema
	tr                   *index.RangeOpts
	ts                   *blockScanner
	tmpBlock             *block
	mem                  *vectorized.MemoryTracker
	lease                query.BudgetLease
	failErr              error
	segments             []storage.Segment[*tsTable, option]
	series               []*pbv1.Series
	pendingPBMs          []orderedPendingPBM
	pbmBlocks            []blockMetadata
	compressedPrimaryBuf []byte
	primaryBuf           []byte
	pendingBlocks        orderedPendingBlockHeap
	active               orderedTSCursorHeap
	qo                   queryOptions
	seq                  uint64
	metaBytes            uint64
	metaCharged          uint64
	pbmIdx               int
	batchSize            int
	nextBatchSize        int
	asc                  bool
	budgetEngaged        bool
	closed               bool
}

func (v *orderedTSVecScan) Schema() *vectorized.BatchSchema { return v.schema }

func (v *orderedTSVecScan) Ordered() bool { return true }

// chargeTimestampOutput reserves copied output independently of its source block.
// The batch owns this charge until its consumer releases it, even after scan Release.
func chargeTimestampOutput(owner *leaseChargeOwner, target uint64) error {
	if owner.lease == nil {
		return nil
	}
	target = roundUpSlab(target)
	if target <= owner.bytes {
		return nil
	}
	if err := owner.lease.Charge(target - owner.bytes); err != nil {
		return err
	}
	owner.bytes = target
	return nil
}

// timestampOutputRowBytes includes the actual projected payload, protobuf wrappers,
// and array backing storage. A block average would undercount an unusually large row.
func timestampOutputRowBytes(bc *blockCursor, schema *vectorized.BatchSchema, row int) uint64 {
	total := uint64(24)
	for _, family := range bc.tagFamilies {
		for _, tag := range family.tags {
			if _, projected := schema.TagIndex(family.name, tag.name); !projected {
				continue
			}
			schemaType, known := bc.schemaTagTypes[tag.name]
			if len(tag.values) <= row || !known || schemaType != tag.valueType || tag.values[row] == nil {
				continue
			}
			// Includes TagValue, oneof wrapper, and the nested scalar/array message.
			total += 192
			size := uint64(len(tag.values[row]))
			switch tag.valueType {
			case pbv1.ValueTypeInt64Arr:
				// append-grown decoded arrays may retain up to twice their logical size.
				total += 2 * size
			case pbv1.ValueTypeStrArr:
				// Count escaped, delimiter-terminated elements without decoding or
				// allocating. Include string headers and append-grown array capacity.
				var elements uint64
				encoded := tag.values[row]
				for i := 0; i < len(encoded); i++ {
					if encoded[i] == escape {
						i++
						continue
					}
					if encoded[i] == entityDelimiter {
						elements++
					}
				}
				total += size + 32*elements
			default:
				total += size
			}
		}
	}
	return total
}

func (v *orderedTSVecScan) initOutputBatch(
	ctx context.Context, batchTarget int, owner *leaseChargeOwner,
) (*vectorized.RecordBatch, int, uint64, error) {
	maxBytes := query.BatchBytes(ctx, query.ScanChunkRowBytes)
	initCap := batchTarget
	if maxBytes > 0 {
		top := &v.active.cursors[0]
		perRowSlot := orderedBatchCapBytes(v.schema, 1)
		if ncols := uint64(len(v.schema.Columns)); perRowSlot > ncols*64 {
			perRowSlot -= ncols * 64
		}
		estRowBytes := max(top.held.bc.bm.uncompressedSizeBytes/uint64(max(len(top.held.bc.timestamps), 1)), perRowSlot, 64)
		if byteCap := int(maxBytes / estRowBytes); byteCap < initCap {
			initCap = max(byteCap, 1)
		}
	}
	if err := chargeTimestampOutput(owner, orderedBatchCapBytes(v.schema, initCap)); err != nil {
		return nil, 0, 0, err
	}
	batch := vectorized.NewRecordBatch(v.schema, initCap)
	if owner.bytes > 0 {
		batch.Owners.Pin(owner)
	}
	return batch, initCap, maxBytes, nil
}

func (v *orderedTSVecScan) popTopCursorRow(batch *vectorized.RecordBatch) {
	top := &v.active.cursors[0]
	appendBlockCursorRow(batch, v.schema, top.held.bc, top.held.bc.idx)
	if v.asc {
		top.held.bc.idx++
	} else {
		top.held.bc.idx--
	}
	if top.held.bc.idx < 0 || top.held.bc.idx >= len(top.held.bc.timestamps) {
		popped := heap.Pop(&v.active).(orderedHeldCursor)
		releaseHeldBlock(popped.held, v.lease, v.mem)
	} else {
		heap.Fix(&v.active, 0)
	}
}

func (v *orderedTSVecScan) outputBatchTarget() int {
	if v.nextBatchSize > 0 {
		return v.nextBatchSize
	}
	if v.qo.MaxElementSize > 0 && v.qo.MaxElementSize < v.batchSize {
		v.nextBatchSize = v.qo.MaxElementSize
		return v.nextBatchSize
	}
	return v.batchSize
}

func (v *orderedTSVecScan) growOutputBatchTarget() {
	if v.nextBatchSize > 0 && v.nextBatchSize < v.batchSize {
		v.nextBatchSize = min(v.nextBatchSize*2, v.batchSize)
	}
}

func (v *orderedTSVecScan) NextBatch(ctx context.Context) (result *vectorized.RecordBatch, err error) {
	if v.closed {
		return nil, nil
	}
	if v.failErr != nil {
		return nil, v.failErr
	}
	batchTarget := v.outputBatchTarget()
	var (
		batch      *vectorized.RecordBatch
		batchBytes uint64
		maxBytes   uint64
	)
	owner := &leaseChargeOwner{lease: v.lease}
	var outputBytes uint64
	defer func() {
		if batch != nil && result == nil {
			batch.ReleaseOwners()
		}
	}()
	for batch == nil || batch.Len < batchTarget {
		if ctxErr := ctx.Err(); ctxErr != nil {
			v.failErr = ctxErr
			return nil, ctxErr
		}
		if len(v.active.cursors) == 0 && len(v.pendingBlocks.blocks) == 0 && v.pbmIdx >= len(v.pendingPBMs) {
			// Emit whatever this disjoint part group or segment already produced
			// before opening the next segment or part group, so consumers receive
			// the first chunk without touching later storage input.
			if batch != nil && batch.Len > 0 {
				v.growOutputBatchTarget()
				return batch, nil
			}
			ok, advErr := v.advancePartGroup(ctx)
			if advErr != nil {
				v.failErr = advErr
				return nil, advErr
			}
			if !ok {
				return nil, nil
			}
			continue
		}
		if batch != nil && batch.Len > 0 && maxBytes > 0 && batchBytes >= maxBytes {
			v.growOutputBatchTarget()
			return batch, nil
		}
		if admitErr := v.admitPending(ctx); admitErr != nil {
			v.failErr = admitErr
			return nil, admitErr
		}
		if len(v.active.cursors) == 0 {
			continue
		}
		if batch == nil {
			var initErr error
			batch, batchTarget, maxBytes, initErr = v.initOutputBatch(ctx, batchTarget, owner)
			if initErr != nil {
				v.failErr = initErr
				return nil, initErr
			}
			outputBytes = orderedBatchCapBytes(v.schema, batchTarget)
		}
		top := &v.active.cursors[0]
		rowBytes := timestampOutputRowBytes(top.held.bc, v.schema, top.held.bc.idx)
		if batch.Len > 0 && maxBytes > 0 && batchBytes+rowBytes > maxBytes {
			v.growOutputBatchTarget()
			return batch, nil
		}
		if chargeErr := chargeTimestampOutput(owner, outputBytes+rowBytes); chargeErr != nil {
			v.failErr = chargeErr
			return nil, chargeErr
		}
		outputBytes += rowBytes
		batchBytes += rowBytes
		v.popTopCursorRow(batch)
		if maxBytes > 0 && batchBytes >= maxBytes {
			v.growOutputBatchTarget()
			return batch, nil
		}
	}
	v.growOutputBatchTarget()
	return batch, nil
}

func (v *orderedTSVecScan) advancePartGroup(ctx context.Context) (bool, error) {
	for {
		if v.ts != nil {
			if len(v.ts.parts) == 0 {
				v.ts.close()
				v.ts = nil
				continue
			}
			parts := v.ts.parts[0]
			v.ts.parts = v.ts.parts[1:]
			if err := v.loadPendingPBMs(ctx, parts); err != nil {
				return false, err
			}
			if v.pbmIdx < len(v.pendingPBMs) {
				return true, nil
			}
			continue
		}
		if len(v.segments) == 0 {
			return false, nil
		}
		var segment storage.Segment[*tsTable, option]
		if v.asc {
			segment = v.segments[len(v.segments)-1]
			v.segments = v.segments[:len(v.segments)-1]
		} else {
			segment = v.segments[0]
			v.segments = v.segments[1:]
		}
		qo, err := searchSeries(ctx, v.qo, segment, v.series)
		if err != nil {
			segment.DecRef()
			return false, err
		}
		ts, err := getBlockScanner(ctx, segment, qo, v.sm.l, v.sm.pm, v.tr)
		if err != nil {
			return false, err
		}
		if ts == nil {
			continue
		}
		v.ts = ts
	}
}

func (v *orderedTSVecScan) adjustMetaCharge(ctx context.Context, targetBytes uint64) error {
	if v.lease == nil {
		return nil
	}
	want := roundUpSlab(targetBytes)
	if want > v.metaCharged {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := v.lease.Charge(want - v.metaCharged); err != nil {
			return err
		}
		v.metaCharged = want
		return nil
	}
	if want < v.metaCharged {
		v.lease.Refund(v.metaCharged - want)
		v.metaCharged = want
	}
	return nil
}

func (v *orderedTSVecScan) refundMetaExcess(targetBytes uint64) {
	if v.lease == nil {
		return
	}
	want := roundUpSlab(targetBytes)
	if want < v.metaCharged {
		v.lease.Refund(v.metaCharged - want)
		v.metaCharged = want
	}
}

func (v *orderedTSVecScan) releasePendingBlockMeta(bmBytes uint64) {
	if bmBytes >= v.metaBytes {
		v.metaBytes = 0
	} else {
		v.metaBytes -= bmBytes
	}
	v.refundMetaExcess(v.metaBytes)
}

func (v *orderedTSVecScan) clearPendingMetadata() {
	for i := range v.pendingPBMs {
		v.pendingPBMs[i] = orderedPendingPBM{}
	}
	v.pendingPBMs = v.pendingPBMs[:0]
	v.pbmIdx = 0
	for i := range v.pendingBlocks.blocks {
		v.pendingBlocks.blocks[i].p = nil
		v.pendingBlocks.blocks[i].bm.reset()
		v.pendingBlocks.blocks[i].metaBytes = 0
	}
	v.pendingBlocks.blocks = v.pendingBlocks.blocks[:0]
	v.metaBytes = 0
	v.refundMetaExcess(0)
}

func (v *orderedTSVecScan) loadPendingPBMs(ctx context.Context, parts []*part) error {
	v.clearPendingMetadata()
	v.pendingBlocks.asc = v.asc
	sids := v.ts.qo.sortedSids
	if len(sids) == 0 {
		return nil
	}
	var scanned int
	for _, p := range parts {
		pbmIndex := p.primaryBlockMetadata
		if len(pbmIndex) == 0 {
			continue
		}
		sidIdx := 1
		curSid := sids[0]
		for len(pbmIndex) > 0 {
			if scanned%orderedBlockCheckInterval == 0 {
				if err := ctx.Err(); err != nil {
					v.clearPendingMetadata()
					return err
				}
			}
			scanned++
			target := pbmIndex[0].seriesID
			if curSid < target {
				if sidIdx >= len(sids) {
					break
				}
				curSid = sids[sidIdx]
				sidIdx++
				if curSid < target {
					rest := sids[sidIdx:]
					sidIdx += sort.Search(len(rest), func(i int) bool {
						return target <= rest[i]
					})
					if sidIdx >= len(sids) {
						break
					}
					curSid = sids[sidIdx]
					sidIdx++
				}
			}
			// Match partIter.loadNextBlockMetadata: a PBM starting at an earlier
			// seriesID may still end with blocks for curSid.
			pbmIndex = searchPBM(pbmIndex, curSid)
			pbm := &pbmIndex[0]
			pbmIndex = pbmIndex[1:]
			if pbm.maxTimestamp < v.ts.qo.minTimestamp || pbm.minTimestamp > v.ts.qo.maxTimestamp {
				continue
			}
			nextBytes := v.metaBytes + orderedPendingPBMBytes
			if err := v.adjustMetaCharge(ctx, nextBytes); err != nil {
				v.clearPendingMetadata()
				return err
			}
			v.metaBytes = nextBytes
			v.pendingPBMs = append(v.pendingPBMs, orderedPendingPBM{p: p, pbm: pbm})
		}
	}
	sort.SliceStable(v.pendingPBMs, func(i, j int) bool {
		a, b := v.pendingPBMs[i].pbm, v.pendingPBMs[j].pbm
		if v.asc {
			if a.minTimestamp != b.minTimestamp {
				return a.minTimestamp < b.minTimestamp
			}
		} else if a.maxTimestamp != b.maxTimestamp {
			return a.maxTimestamp > b.maxTimestamp
		}
		if a.seriesID != b.seriesID {
			return a.seriesID < b.seriesID
		}
		return a.offset < b.offset
	})
	return nil
}

func (v *orderedTSVecScan) expandNextPBM(ctx context.Context) error {
	entry := v.pendingPBMs[v.pbmIdx]
	v.pendingPBMs[v.pbmIdx] = orderedPendingPBM{}
	v.pbmIdx++
	if v.metaBytes >= orderedPendingPBMBytes {
		v.metaBytes -= orderedPendingPBMBytes
	} else {
		v.metaBytes = 0
	}
	defer func() {
		for i := range v.pbmBlocks {
			v.pbmBlocks[i].reset()
		}
		v.pbmBlocks = v.pbmBlocks[:0]
		v.refundMetaExcess(v.metaBytes)
	}()

	v.compressedPrimaryBuf = bytes.ResizeOver(v.compressedPrimaryBuf, int(entry.pbm.size))
	fs.MustReadData(entry.p.primary, int64(entry.pbm.offset), v.compressedPrimaryBuf)
	var err error
	v.primaryBuf, err = zstd.Decompress(v.primaryBuf[:0], v.compressedPrimaryBuf)
	if err != nil {
		return fmt.Errorf("cannot decompress primary block for part %q at offset %d with size %d: %w",
			&entry.p.partMetadata, entry.pbm.offset, entry.pbm.size, err)
	}
	// Keep decoded block headers private to this scan instead of mutating a pooled
	// blockMetadataArray, whose backing slice tstIter shares across partIters.
	v.pbmBlocks, err = unmarshalBlockMetadataFiltered(v.pbmBlocks[:0], v.primaryBuf, v.ts.qo.sortedSids)
	if err != nil {
		return fmt.Errorf("cannot unmarshal primary block for part %q at offset %d with size %d: %w",
			&entry.p.partMetadata, entry.pbm.offset, entry.pbm.size, err)
	}
	for i := range v.pbmBlocks {
		if i%orderedBlockCheckInterval == 0 {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
		}
		bm := &v.pbmBlocks[i]
		if bm.timestamps.max < v.ts.qo.minTimestamp || bm.timestamps.min > v.ts.qo.maxTimestamp {
			continue
		}
		if v.ts.qo.SkippingFilter != nil && v.ts.qo.SkippingFilter != logicalstream.ENode {
			shouldSkip, skipErr := func() (bool, error) {
				tfs := generateTagFamilyFilters()
				defer releaseTagFamilyFilters(tfs)
				tfs.unmarshal(bm.tagFamilies, entry.p.tagFamilyMetadata, entry.p.tagFamilyFilter, entry.p.tagFamilies)
				return v.ts.qo.SkippingFilter.ShouldSkip(tfs)
			}()
			if skipErr != nil {
				return skipErr
			}
			if shouldSkip {
				continue
			}
		}
		bmBytes := blockMetadataBytes(bm)
		if chargeErr := v.adjustMetaCharge(ctx, v.metaBytes+bmBytes); chargeErr != nil {
			return chargeErr
		}
		v.metaBytes += bmBytes
		pb := orderedPendingBlock{p: entry.p, metaBytes: bmBytes}
		pb.bm.copyFrom(bm)
		heap.Push(&v.pendingBlocks, pb)
	}
	return nil
}

// admitPending decompresses primary blocks and decodes pending data blocks only
// when their timestamp range can precede or tie the current watermark, leaving
// later primary blocks and data blocks unread until needed.
func (v *orderedTSVecScan) admitPending(ctx context.Context) error {
	is := v.sm.indexSchema.Load().(indexSchema)
	for {
		for v.pbmIdx < len(v.pendingPBMs) {
			hasActive := len(v.active.cursors) > 0
			hasPendingBlock := len(v.pendingBlocks.blocks) > 0
			if hasActive || hasPendingBlock {
				var watermark int64
				switch {
				case hasActive && hasPendingBlock:
					if v.asc {
						watermark = min(v.active.cursors[0].curTS(), v.pendingBlocks.blocks[0].bm.timestamps.min)
					} else {
						watermark = max(v.active.cursors[0].curTS(), v.pendingBlocks.blocks[0].bm.timestamps.max)
					}
				case hasActive:
					watermark = v.active.cursors[0].curTS()
				case v.asc:
					watermark = v.pendingBlocks.blocks[0].bm.timestamps.min
				default:
					watermark = v.pendingBlocks.blocks[0].bm.timestamps.max
				}
				pbm := v.pendingPBMs[v.pbmIdx].pbm
				if v.asc {
					if pbm.minTimestamp > watermark {
						break
					}
				} else if pbm.maxTimestamp < watermark {
					break
				}
			}
			if err := v.expandNextPBM(ctx); err != nil {
				return err
			}
		}
		if len(v.pendingBlocks.blocks) == 0 {
			return nil
		}
		if len(v.active.cursors) > 0 {
			topTS := v.active.cursors[0].curTS()
			if v.asc {
				if v.pendingBlocks.blocks[0].bm.timestamps.min > topTS {
					return nil
				}
			} else if v.pendingBlocks.blocks[0].bm.timestamps.max < topTS {
				return nil
			}
		}
		pb := heap.Pop(&v.pendingBlocks).(orderedPendingBlock)
		var bs blockScanResult
		bs.p = pb.p
		bs.qo = v.ts.qo
		bs.qo.elementFilter = v.ts.filterIndex[pb.p]
		bs.bm = pb.bm
		if quotaErr := checkProtectorQuota(ctx, v.sm.pm, bs.bm.uncompressedSizeBytes); quotaErr != nil {
			pb.p = nil
			pb.bm.reset()
			v.releasePendingBlockMeta(pb.metaBytes)
			return quotaErr
		}
		held, err := loadHeldBlock(ctx, &bs, is, v.tmpBlock, v.lease, v.mem, &v.budgetEngaged, v.asc)
		pb.p = nil
		pb.bm.reset()
		v.releasePendingBlockMeta(pb.metaBytes)
		if err != nil {
			return err
		}
		if held.bc != nil {
			v.seq++
			heap.Push(&v.active, orderedHeldCursor{held: held, seq: v.seq})
		}
	}
}

func (v *orderedTSVecScan) Release() {
	if v.closed {
		return
	}
	v.closed = true
	for i := range v.active.cursors {
		releaseHeldBlock(v.active.cursors[i].held, v.lease, v.mem)
	}
	v.active.cursors = nil
	v.clearPendingMetadata()
	v.pendingPBMs = nil
	v.pbmBlocks = nil
	v.pendingBlocks.blocks = nil
	v.compressedPrimaryBuf = nil
	v.primaryBuf = nil
	if v.ts != nil {
		v.ts.close()
		v.ts = nil
	}
	if v.tmpBlock != nil {
		releaseBlock(v.tmpBlock)
		v.tmpBlock = nil
	}
	for i := range v.segments {
		v.segments[i].DecRef()
	}
	v.segments = nil
}

type orderedHeldCursor struct {
	held heldCursor
	seq  uint64
}

func (c orderedHeldCursor) curTS() int64 {
	return c.held.bc.timestamps[c.held.bc.idx]
}

type orderedTSCursorHeap struct {
	cursors []orderedHeldCursor
	asc     bool
}

func (h *orderedTSCursorHeap) Len() int { return len(h.cursors) }

func (h *orderedTSCursorHeap) Less(i, j int) bool {
	a, b := h.cursors[i], h.cursors[j]
	ats, bts := a.curTS(), b.curTS()
	if ats != bts {
		if h.asc {
			return ats < bts
		}
		return ats > bts
	}
	if a.held.bc.bm.seriesID != b.held.bc.bm.seriesID {
		return a.held.bc.bm.seriesID < b.held.bc.bm.seriesID
	}
	return a.seq < b.seq
}

func (h *orderedTSCursorHeap) Swap(i, j int) {
	h.cursors[i], h.cursors[j] = h.cursors[j], h.cursors[i]
}

func (h *orderedTSCursorHeap) Push(x any) {
	h.cursors = append(h.cursors, x.(orderedHeldCursor))
}

func (h *orderedTSCursorHeap) Pop() any {
	n := len(h.cursors) - 1
	item := h.cursors[n]
	h.cursors[n] = orderedHeldCursor{}
	h.cursors = h.cursors[:n]
	return item
}

// orderedIndexVecScan streams index-backed queries using elementIndex.SortFiltered
// cursors merged with a lazy-advance heap. It pulls small windows of sorted hits
// and decodes only the data blocks covering each byte-bounded sub-window, keeping
// live index, staged, and output memory charged on the query lease until released.
//
// In timestampMode, segments are opened one at a time in timestamp order so later
// segments are neither pinned nor searched until earlier segments drain.
type orderedIndexVecScan struct {
	sm                *stream
	schema            *vectorized.BatchSchema
	tmpBlock          *block
	mem               *vectorized.MemoryTracker
	lease             query.BudgetLease
	failErr           error
	activeSegment     storage.Segment[*tsTable, option]
	tr                *index.RangeOpts
	pendingAdvance    *filteredIndexDocIter
	orderTagFamily    string
	orderTagName      string
	segments          []storage.Segment[*tsTable, option]
	remainingSegments []storage.Segment[*tsTable, option]
	series            []*pbv1.Series
	tables            []orderedIndexTable
	docIters          []*filteredIndexDocIter
	pendingHits       []orderedIndexHit
	docHeap           lazyDocHeap
	baseQO            queryOptions
	hitsCharged       uint64
	indexCharged      uint64
	pendingOffset     int
	batchSize         int
	pageSize          int
	window            int
	subWindow         int
	order             modelv1.Sort
	asc               bool
	ordered           bool
	timestampMode     bool
	segmentOpen       bool
	heapPrimed        bool
	budgetEngaged     bool
	closed            bool
}

type orderedIndexTable struct {
	snp   *snapshot
	parts []*part
	qo    queryOptions
}

type taggedDocResult struct {
	doc      *index.DocumentResult
	tableIdx int
}

func (r *taggedDocResult) SortedField() []byte {
	return r.doc.SortedValue
}

type filteredIndexDocIter struct {
	iter     index.FieldIterator[*index.DocumentResult]
	filter   posting.List
	cur      *taggedDocResult
	minTS    int64
	maxTS    int64
	tableIdx int
	closed   bool
}

func (f *filteredIndexDocIter) nextContext(ctx context.Context) bool {
	if f.closed {
		return false
	}
	for {
		var ok bool
		if nc, hasCtx := f.iter.(interface{ NextContext(context.Context) bool }); hasCtx {
			ok = nc.NextContext(ctx)
		} else {
			ok = f.iter.Next()
		}
		if !ok {
			f.cur = nil
			return false
		}
		doc := f.iter.Val()
		if f.filter != nil && !f.filter.Contains(doc.DocID) {
			continue
		}
		if doc.Timestamp < f.minTS || doc.Timestamp > f.maxTS {
			continue
		}
		f.cur = &taggedDocResult{doc: doc, tableIdx: f.tableIdx}
		return true
	}
}

func (f *filteredIndexDocIter) retainedBytes() uint64 {
	if f == nil || f.closed {
		return 0
	}
	if rb, ok := f.iter.(interface{ RetainedBytes() uint64 }); ok {
		return rb.RetainedBytes()
	}
	return 0
}

func (f *filteredIndexDocIter) Val() *taggedDocResult { return f.cur }

func (f *filteredIndexDocIter) Close() error {
	if f == nil || f.closed {
		return nil
	}
	f.closed = true
	f.cur = nil
	return f.iter.Close()
}

type lazyDocHeap struct {
	iters         []*filteredIndexDocIter
	asc           bool
	timestampMode bool
}

func (h lazyDocHeap) Len() int { return len(h.iters) }

func (h lazyDocHeap) Less(i, j int) bool {
	if h.timestampMode {
		a, b := h.iters[i].Val().doc.Timestamp, h.iters[j].Val().doc.Timestamp
		if a != b {
			if h.asc {
				return a < b
			}
			return a > b
		}
		return h.iters[i].tableIdx < h.iters[j].tableIdx
	}
	cmp := stdbytes.Compare(h.iters[i].Val().SortedField(), h.iters[j].Val().SortedField())
	if cmp != 0 {
		if h.asc {
			return cmp < 0
		}
		return cmp > 0
	}
	return h.iters[i].tableIdx < h.iters[j].tableIdx
}

func (h lazyDocHeap) Swap(i, j int) { h.iters[i], h.iters[j] = h.iters[j], h.iters[i] }

func (h *lazyDocHeap) Push(x any) { h.iters = append(h.iters, x.(*filteredIndexDocIter)) }

func (h *lazyDocHeap) Pop() any {
	n := len(h.iters) - 1
	it := h.iters[n]
	h.iters[n] = nil
	h.iters = h.iters[:n]
	return it
}

type orderedIndexHit struct {
	tableIdx int
	seriesID common.SeriesID
	ts       int64
	docID    uint64
}

type orderedIndexTableWindow struct {
	elementFilter posting.List
	sidSet        map[common.SeriesID]struct{}
	sids          []common.SeriesID
	minTS         int64
	maxTS         int64
	hasRows       bool
}

func newTimestampFilteredVecScan(
	s *stream,
	segments []storage.Segment[*tsTable, option],
	series []*pbv1.Series,
	qo queryOptions,
	tr *index.RangeOpts,
	schema *vectorized.BatchSchema,
	mem *vectorized.MemoryTracker,
	lease query.BudgetLease,
	batchSize int,
	asc bool,
	ordered bool,
	orderTagFamily, orderTagName string,
) *orderedIndexVecScan {
	initWindow := max(min(firstIndexWindow, batchSize), 1)
	if ordered && qo.MaxElementSize > 0 && qo.MaxElementSize < initWindow {
		initWindow = qo.MaxElementSize
	}
	pageSize := initWindow
	order := modelv1.Sort_SORT_ASC
	if !asc {
		order = modelv1.Sort_SORT_DESC
	}
	return &orderedIndexVecScan{
		sm:                s,
		schema:            schema,
		remainingSegments: segments,
		series:            series,
		tr:                tr,
		baseQO:            qo,
		tmpBlock:          generateBlock(),
		mem:               mem,
		lease:             lease,
		orderTagFamily:    orderTagFamily,
		orderTagName:      orderTagName,
		batchSize:         batchSize,
		pageSize:          pageSize,
		window:            initWindow,
		subWindow:         initWindow,
		order:             order,
		asc:               asc,
		ordered:           ordered,
		timestampMode:     true,
	}
}

func newOrderedIndexVecScan(
	ctx context.Context,
	s *stream,
	segments []storage.Segment[*tsTable, option],
	series []*pbv1.Series,
	qo queryOptions,
	tr *index.RangeOpts,
	schema *vectorized.BatchSchema,
	mem *vectorized.MemoryTracker,
	lease query.BudgetLease,
	batchSize int,
	asc bool,
	useNativeFilter bool,
	orderTagFamily, orderTagName string,
) (vecScanSource, error) {
	initWindow := max(min(firstIndexWindow, batchSize), 1)
	if qo.MaxElementSize > 0 && qo.MaxElementSize < initWindow {
		initWindow = qo.MaxElementSize
	}
	pageSize := initWindow
	fieldKey := index.FieldKey{
		IndexRuleID: qo.Order.Index.GetMetadata().GetId(),
		Analyzer:    qo.Order.Index.GetAnalyzer(),
		NumericSort: qo.schemaTagTypes[orderTagName] == pbv1.ValueTypeInt64 || qo.schemaTagTypes[orderTagName] == pbv1.ValueTypeInt64Arr,
	}
	scan := &orderedIndexVecScan{
		sm:             s,
		schema:         schema,
		segments:       segments,
		tmpBlock:       generateBlock(),
		mem:            mem,
		lease:          lease,
		orderTagFamily: orderTagFamily,
		orderTagName:   orderTagName,
		batchSize:      batchSize,
		pageSize:       pageSize,
		window:         initWindow,
		subWindow:      initWindow,
		asc:            asc,
		ordered:        true,
		segmentOpen:    true,
	}
	succeeded := false
	defer func() {
		if !succeeded {
			// Ownership of segments remains with the caller on init error.
			scan.segments = nil
			scan.Release()
		}
	}()

	for _, segment := range segments {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		segQO, err := searchSeries(ctx, qo, segment, series)
		if err != nil {
			return nil, err
		}
		if len(segQO.sortedSids) == 0 {
			continue
		}
		tabs, _ := segment.Tables()
		for _, tab := range tabs {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			var (
				filter        posting.List
				postingFilter *native.PostingFilter
				minTS         = segQO.minTimestamp
				maxTS         = segQO.maxTimestamp
			)
			if segQO.InvertedFilter != nil && segQO.InvertedFilter != logicalstream.ENode {
				if useNativeFilter {
					// Build a fresh PostingFilter per table because its leaf memo
					// is scoped to one native ReadView.
					var buildErr error
					postingFilter, _, _, buildErr = logicalstream.BuildPostingFilter(segQO.InvertedFilter, nativeadapter.DefaultMaxTerms)
					if buildErr != nil {
						return nil, buildErr
					}
				} else {
					var filterTS posting.List
					var searchErr error
					filter, filterTS, searchErr = search(ctx, segQO, segQO.sortedSids, tab, tr)
					if searchErr != nil {
						return nil, searchErr
					}
					if filter != nil && filter.IsEmpty() {
						continue
					}
					minTS, maxTS = updateTimeRange(filterTS, segQO.minTimestamp, segQO.maxTimestamp)
				}
			}
			snp := tab.currentSnapshot()
			if snp == nil {
				continue
			}
			parts, size := snp.getParts(nil, minTS, maxTS)
			if size == 0 {
				snp.decRef()
				continue
			}
			tabIdx := len(scan.tables)
			tabQO := segQO
			tabQO.minTimestamp = minTS
			tabQO.maxTimestamp = maxTS
			tabQO.elementFilter = filter
			scan.tables = append(scan.tables, orderedIndexTable{
				snp:   snp,
				parts: parts,
				qo:    tabQO,
			})
			sortIter, sortErr := tab.Index().SortFiltered(ctx, segQO.sortedSids, fieldKey, qo.Order.Sort, qo.TimeRange, pageSize, postingFilter)
			if sortErr != nil {
				return nil, sortErr
			}
			scan.docIters = append(scan.docIters, &filteredIndexDocIter{
				iter:     sortIter,
				filter:   filter,
				minTS:    minTS,
				maxTS:    maxTS,
				tableIdx: tabIdx,
			})
		}
	}
	if len(scan.docIters) == 0 {
		// Release pinned resources; caller still releases segments if we return emptyVecScan.
		for i := range segments {
			segments[i].DecRef()
		}
		scan.segments = nil
		scan.Release()
		succeeded = true
		return emptyVecScan{schema: schema}, nil
	}
	succeeded = true
	return scan, nil
}

func (v *orderedIndexVecScan) Schema() *vectorized.BatchSchema { return v.schema }

func (v *orderedIndexVecScan) Ordered() bool { return v.ordered }

func (v *orderedIndexVecScan) closeActiveSegment() {
	_ = v.closeIterError()
	for i := range v.tables {
		if v.tables[i].snp != nil {
			v.tables[i].snp.decRef()
			v.tables[i].snp = nil
		}
	}
	v.tables = nil
	if v.activeSegment != nil {
		v.activeSegment.DecRef()
		v.activeSegment = nil
	}
}

func (v *orderedIndexVecScan) advanceTimestampSegment(ctx context.Context) (bool, error) {
	v.closeActiveSegment()
	fieldKey := index.FieldKey{
		TagName:   nativeadapter.TimestampSortField,
		TimeRange: v.tr,
	}
	for len(v.remainingSegments) > 0 {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		var seg storage.Segment[*tsTable, option]
		if v.asc {
			seg = v.remainingSegments[len(v.remainingSegments)-1]
			v.remainingSegments = v.remainingSegments[:len(v.remainingSegments)-1]
		} else {
			seg = v.remainingSegments[0]
			v.remainingSegments = v.remainingSegments[1:]
		}
		v.activeSegment = seg
		segQO, err := searchSeries(ctx, v.baseQO, seg, v.series)
		if err != nil {
			v.closeActiveSegment()
			return false, err
		}
		if len(segQO.sortedSids) == 0 {
			v.closeActiveSegment()
			continue
		}
		tabs, _ := seg.Tables()
		for _, tab := range tabs {
			if err := ctx.Err(); err != nil {
				v.closeActiveSegment()
				return false, err
			}
			snp := tab.currentSnapshot()
			if snp == nil {
				continue
			}
			parts, size := snp.getParts(nil, segQO.minTimestamp, segQO.maxTimestamp)
			if size == 0 {
				snp.decRef()
				continue
			}
			// Build a fresh PostingFilter per table so its leaf memo stays scoped
			// to one native ReadView.
			postingFilter, _, _, buildErr := logicalstream.BuildPostingFilter(segQO.InvertedFilter, nativeadapter.DefaultMaxTerms)
			if buildErr != nil {
				snp.decRef()
				v.closeActiveSegment()
				return false, buildErr
			}
			tabIdx := len(v.tables)
			v.tables = append(v.tables, orderedIndexTable{
				snp:   snp,
				parts: parts,
				qo:    segQO,
			})
			sortIter, sortErr := tab.Index().SortFiltered(ctx, segQO.sortedSids, fieldKey, v.order, nil, v.pageSize, postingFilter)
			if sortErr != nil {
				v.closeActiveSegment()
				return false, sortErr
			}
			v.docIters = append(v.docIters, &filteredIndexDocIter{
				iter:     sortIter,
				minTS:    segQO.minTimestamp,
				maxTS:    segQO.maxTimestamp,
				tableIdx: tabIdx,
			})
		}
		if len(v.docIters) == 0 {
			v.closeActiveSegment()
			continue
		}
		v.segmentOpen = true
		return true, nil
	}
	return false, nil
}

func (v *orderedIndexVecScan) NextBatch(ctx context.Context) (*vectorized.RecordBatch, error) {
	if v.closed {
		return nil, nil
	}
	if v.failErr != nil {
		return nil, v.failErr
	}
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			v.failErr = ctxErr
			return nil, ctxErr
		}
		if v.pendingOffset >= len(v.pendingHits) {
			if !v.segmentOpen {
				if !v.timestampMode {
					return nil, nil
				}
				ok, err := v.advanceTimestampSegment(ctx)
				if err != nil {
					v.failErr = err
					return nil, err
				}
				if !ok {
					return nil, nil
				}
			}
			if err := v.pullHits(ctx); err != nil {
				v.failErr = err
				return nil, err
			}
			if len(v.pendingHits) == 0 {
				if err := v.closeIterError(); err != nil {
					v.failErr = err
					return nil, err
				}
				if v.timestampMode {
					v.closeActiveSegment()
					continue
				}
				return nil, nil
			}
		}
		avail := v.pendingHits[v.pendingOffset:]
		take := min(len(avail), max(v.subWindow, 1))
		windowMaxBytes := query.BatchBytes(ctx, query.ScanChunkRowBytes)
		shrank := false
		for {
			batch, err := v.materializeSubWindow(ctx, avail[:take], windowMaxBytes)
			if err != nil {
				if errors.Is(err, errIndexWindowTooLarge) && take > 1 {
					take = max(take/2, 1)
					v.subWindow = take
					shrank = true
					continue
				}
				v.failErr = err
				return nil, err
			}
			v.pendingOffset += take
			if v.pendingOffset >= len(v.pendingHits) {
				v.pendingHits = v.pendingHits[:0]
				v.pendingOffset = 0
				refundSlabExcess(v.lease, &v.hitsCharged, 0)
				if !shrank && v.window < min(firstIndexWindow, v.batchSize) {
					v.window = min(v.window*2, min(firstIndexWindow, v.batchSize))
				}
			}
			if !shrank && v.subWindow < v.window {
				v.subWindow = min(v.subWindow*2, v.window)
			}
			if batch != nil && batch.Len > 0 {
				return batch, nil
			}
			break
		}
	}
}

func adjustSlabCharge(ctx context.Context, lease query.BudgetLease, charged *uint64, targetBytes uint64) error {
	if lease == nil {
		return nil
	}
	want := roundUpSlab(targetBytes)
	if want > *charged {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := lease.Charge(want - *charged); err != nil {
			return err
		}
		*charged = want
		return nil
	}
	if want < *charged {
		lease.Refund(*charged - want)
		*charged = want
	}
	return nil
}

func refundSlabExcess(lease query.BudgetLease, charged *uint64, targetBytes uint64) {
	if lease == nil {
		return
	}
	want := roundUpSlab(targetBytes)
	if want < *charged {
		lease.Refund(*charged - want)
		*charged = want
	}
}

// retainedIndexBytes reports the total live index state held by active cursors.
func (v *orderedIndexVecScan) retainedIndexBytes() uint64 {
	var total uint64
	for _, it := range v.docIters {
		if it != nil {
			total += it.retainedBytes()
		}
	}
	return total
}

// withIndexPullScope attaches a per-pull AllocationScope backed by v.mem when
// no outer scope is present. Native index ReserveAllocation accounts cumulative
// transient scratch per posting/doc visit (so it belongs on the soft query
// memory tracker like measure dispatch), while live retained index state is
// charged to v.lease via adjustSlabCharge.
func (v *orderedIndexVecScan) withIndexPullScope(ctx context.Context) (context.Context, func()) {
	if v.mem == nil {
		return ctx, func() {}
	}
	if _, hasScope := query.AllocationScopeFromContext(ctx); hasScope {
		return ctx, func() {}
	}
	scoped, scope := query.WithAllocationScope(ctx, v.mem.Reserve, v.mem.Release)
	return scoped, func() { _ = scope.Close() }
}

func (v *orderedIndexVecScan) pullHits(ctx context.Context) error {
	v.pendingHits = v.pendingHits[:0]
	v.pendingOffset = 0
	pullCtx, endScope := v.withIndexPullScope(ctx)
	var pullErr error
	func() {
		defer endScope()
		if !v.heapPrimed {
			v.heapPrimed = true
			v.docHeap = lazyDocHeap{asc: v.asc, timestampMode: v.timestampMode}
			for i, it := range v.docIters {
				if it == nil {
					continue
				}
				if it.nextContext(pullCtx) {
					heap.Push(&v.docHeap, it)
					continue
				}
				closeErr := it.Close()
				v.docIters[i] = nil
				if closeErr != nil {
					pullErr = closeErr
					return
				}
			}
		}
		for len(v.pendingHits) < v.window {
			if len(v.pendingHits)%orderedBlockCheckInterval == 0 {
				if err := ctx.Err(); err != nil {
					pullErr = err
					return
				}
			}
			// Advance the previous heap winner lazily so filling the window or
			// hitting LIMIT never pulls the next page from the winning table.
			if v.pendingAdvance != nil {
				adv := v.pendingAdvance
				v.pendingAdvance = nil
				if adv.nextContext(pullCtx) {
					heap.Push(&v.docHeap, adv)
				} else {
					closeErr := adv.Close()
					for i, it := range v.docIters {
						if it == adv {
							v.docIters[i] = nil
							break
						}
					}
					if closeErr != nil {
						pullErr = closeErr
						return
					}
				}
			}
			if v.docHeap.Len() == 0 {
				break
			}
			top := heap.Pop(&v.docHeap).(*filteredIndexDocIter)
			item := top.Val()
			doc := item.doc
			nextBytes := uint64(len(v.pendingHits)+1) * orderedIndexHitBytes
			if err := adjustSlabCharge(ctx, v.lease, &v.hitsCharged, nextBytes); err != nil {
				// Keep top for cleanup on Release; do not leak it.
				v.pendingAdvance = top
				pullErr = err
				return
			}
			v.pendingHits = append(v.pendingHits, orderedIndexHit{
				tableIdx: item.tableIdx,
				seriesID: doc.SeriesID,
				ts:       doc.Timestamp,
				docID:    doc.DocID,
			})
			v.pendingAdvance = top
		}
	}()
	if pullErr != nil {
		v.pendingHits = v.pendingHits[:0]
		refundSlabExcess(v.lease, &v.hitsCharged, 0)
		refundSlabExcess(v.lease, &v.indexCharged, v.retainedIndexBytes())
		return pullErr
	}
	refundSlabExcess(v.lease, &v.hitsCharged, uint64(len(v.pendingHits))*orderedIndexHitBytes)
	if err := adjustSlabCharge(ctx, v.lease, &v.indexCharged, v.retainedIndexBytes()); err != nil {
		v.pendingHits = v.pendingHits[:0]
		refundSlabExcess(v.lease, &v.hitsCharged, 0)
		return err
	}
	return nil
}

func buildIndexTableWindows(hits []orderedIndexHit) map[int]*orderedIndexTableWindow {
	tableWindows := make(map[int]*orderedIndexTableWindow)
	for _, hit := range hits {
		tw := tableWindows[hit.tableIdx]
		if tw == nil {
			tw = &orderedIndexTableWindow{
				elementFilter: roaring.NewPostingList(),
				sidSet:        make(map[common.SeriesID]struct{}),
			}
			tableWindows[hit.tableIdx] = tw
		}
		tw.elementFilter.Insert(hit.docID)
		if _, exists := tw.sidSet[hit.seriesID]; !exists {
			tw.sidSet[hit.seriesID] = struct{}{}
			tw.sids = append(tw.sids, hit.seriesID)
		}
		if !tw.hasRows {
			tw.minTS = hit.ts
			tw.maxTS = hit.ts
			tw.hasRows = true
		} else {
			tw.minTS = min(tw.minTS, hit.ts)
			tw.maxTS = max(tw.maxTS, hit.ts)
		}
	}
	return tableWindows
}

type indexStagingState struct {
	hits          []orderedIndexHit
	staged        *vectorized.RecordBatch
	rowIndex      map[orderedIndexHit][]int
	chargeStaged  func(targetBytes uint64) error
	rowBytes      []uint64
	colCapBytes   uint64
	rowIndexBytes uint64
	stagedBytes   uint64
	stagedCap     int
}

func (v *orderedIndexVecScan) stageIndexTable(
	ctx context.Context,
	tabIdx int,
	tw *orderedIndexTableWindow,
	is indexSchema,
	st *indexStagingState,
) error {
	tab := &v.tables[tabIdx]
	sort.Slice(tw.sids, func(i, j int) bool { return tw.sids[i] < tw.sids[j] })
	minTS := max(tab.qo.minTimestamp, tw.minTS)
	maxTS := min(tab.qo.maxTimestamp, tw.maxTS)
	if minTS > maxTS {
		return nil
	}
	qo := tab.qo
	qo.sortedSids = tw.sids
	qo.minTimestamp = minTS
	qo.maxTimestamp = maxTS
	qo.elementFilter = tw.elementFilter

	bma := generateBlockMetadataArray()
	ti := generateTstIter()
	// releaseTstIter zeroes ti.parts in place, so pass a fresh slice header/backing
	// array to preserve tab.parts across subsequent index windows.
	partsCopy := append([]*part(nil), tab.parts...)
	ti.init(bma, partsCopy, qo.sortedSids, qo.minTimestamp, qo.maxTimestamp, qo.SkippingFilter)
	if ti.Error() != nil {
		err := fmt.Errorf("cannot init tstIter: %w", ti.Error())
		releaseTstIter(ti)
		releaseBlockMetadataArray(bma)
		return err
	}
	var iterErr error
	for ti.nextBlock() {
		if err := ctx.Err(); err != nil {
			iterErr = err
			break
		}
		p := ti.piHeap[0]
		// The table window spans all hit timestamps, but each series may need
		// only a few of its blocks. Check the already-retained hits before decode.
		wanted := false
		for _, hit := range st.hits {
			if hit.tableIdx == tabIdx && hit.seriesID == p.curBlock.seriesID &&
				hit.ts >= p.curBlock.timestamps.min && hit.ts <= p.curBlock.timestamps.max {
				wanted = true
				break
			}
		}
		if !wanted {
			continue
		}
		var bs blockScanResult
		bs.p = p.p
		bs.qo.copyFrom(&qo)
		bs.bm.copyFrom(p.curBlock)
		if quotaErr := checkProtectorQuota(ctx, v.sm.pm, bs.bm.uncompressedSizeBytes); quotaErr != nil {
			iterErr = quotaErr
			break
		}
		held, loadErr := loadHeldBlock(ctx, &bs, is, v.tmpBlock, v.lease, v.mem, &v.budgetEngaged, true)
		if loadErr != nil {
			isBudget := errors.Is(loadErr, protector.ErrQueryResourceExhausted) ||
				errors.Is(loadErr, ErrQueryMemoryBudgetExceeded) ||
				errors.Is(loadErr, vectorized.ErrMemoryBudgetExceeded)
			blockFits := v.lease == nil || v.lease.Limit() == 0 || bs.bm.uncompressedSizeBytes <= v.lease.Limit()
			if len(st.hits) > 1 && isBudget && blockFits {
				iterErr = errIndexWindowTooLarge
			} else {
				iterErr = loadErr
			}
			break
		}
		if held.bc == nil {
			continue
		}
		iterErr = v.appendBlockToStage(tabIdx, held.bc, st)
		releaseHeldBlock(held, v.lease, v.mem)
		if iterErr != nil {
			break
		}
	}
	if iterErr == nil && ti.Error() != nil {
		iterErr = fmt.Errorf("cannot iterate tstIter: %w", ti.Error())
	}
	releaseTstIter(ti)
	releaseBlockMetadataArray(bma)
	return iterErr
}

func (v *orderedIndexVecScan) appendBlockToStage(tabIdx int, bc *blockCursor, st *indexStagingState) error {
	for row := range bc.timestamps {
		key := orderedIndexHit{
			tableIdx: tabIdx,
			seriesID: bc.bm.seriesID,
			ts:       bc.timestamps[row],
			docID:    bc.elementIDs[row],
		}
		if _, wanted := st.rowIndex[key]; !wanted {
			continue
		}
		rowBytes := estimateBlockCursorRowBytes(bc, v.schema, row)
		nextCap := st.stagedCap
		var growth uint64
		if st.staged.Len >= st.stagedCap {
			nextCap = max(st.stagedCap*2, st.staged.Len+1)
			growth = orderedBatchCapBytes(v.schema, nextCap) - st.colCapBytes
		}
		if chargeErr := st.chargeStaged(st.colCapBytes + growth + st.rowIndexBytes + st.stagedBytes + rowBytes); chargeErr != nil {
			return chargeErr
		}
		if nextCap != st.stagedCap {
			st.stagedCap = nextCap
			st.colCapBytes += growth
		}
		stagedRow := st.staged.Len
		appendBlockCursorRow(st.staged, v.schema, bc, row)
		st.rowIndex[key] = append(st.rowIndex[key], stagedRow)
		st.stagedBytes += rowBytes
		st.rowBytes = append(st.rowBytes, rowBytes)
	}
	return nil
}

func (v *orderedIndexVecScan) buildIndexOutputBatch(
	ctx context.Context,
	hits []orderedIndexHit,
	st *indexStagingState,
) (*vectorized.RecordBatch, error) {
	var (
		outRows         int
		outPayloadBytes uint64
	)
	for _, rows := range st.rowIndex {
		if len(rows) == 0 {
			continue
		}
		outRows += len(rows)
		for _, stagedRow := range rows {
			outPayloadBytes += st.rowBytes[stagedRow]
		}
	}
	if outRows == 0 {
		return nil, nil
	}
	if v.schema.OrderKeyIndex() >= 0 {
		outPayloadBytes += uint64(outRows) * orderedOrderKeyBytes
	}
	outBytes := orderedBatchCapBytes(v.schema, outRows) + outPayloadBytes
	var outCharged uint64
	if v.lease != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		outCharged = roundUpSlab(outBytes)
		if outCharged > 0 {
			if err := v.lease.Charge(outCharged); err != nil {
				if len(hits) > 1 {
					return nil, errIndexWindowTooLarge
				}
				return nil, err
			}
		}
	}
	outSucceeded := false
	defer func() {
		if !outSucceeded && outCharged > 0 && v.lease != nil {
			v.lease.Refund(outCharged)
		}
	}()

	out := vectorized.NewRecordBatch(v.schema, outRows)
	for _, hit := range hits {
		rows := st.rowIndex[hit]
		if len(rows) == 0 {
			continue
		}
		delete(st.rowIndex, hit)
		for _, stagedRow := range rows {
			for colIdx := range st.staged.Columns {
				if err := vectorized.AppendColumnRange(out.Columns[colIdx], st.staged.Columns[colIdx], stagedRow, 1); err != nil {
					return nil, err
				}
			}
			out.Len++
		}
	}
	if err := fillOrderKeyColumn(out, v.schema, v.orderTagFamily, v.orderTagName); err != nil {
		return nil, err
	}
	if v.lease != nil && outCharged > 0 {
		out.Owners.Pin(&leaseChargeOwner{lease: v.lease, bytes: outCharged})
	}
	outSucceeded = true
	return out, nil
}

func (v *orderedIndexVecScan) materializeSubWindow(
	ctx context.Context,
	hits []orderedIndexHit,
	windowMaxBytes uint64,
) (*vectorized.RecordBatch, error) {
	tableWindows := buildIndexTableWindows(hits)
	var stagedCharged uint64
	defer func() {
		if stagedCharged > 0 && v.lease != nil {
			v.lease.Refund(stagedCharged)
		}
	}()
	chargeStaged := func(targetBytes uint64) error {
		if len(hits) > 1 && windowMaxBytes > 0 && targetBytes > windowMaxBytes {
			return errIndexWindowTooLarge
		}
		if v.lease == nil {
			return nil
		}
		want := roundUpSlab(targetBytes)
		if want > stagedCharged {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := v.lease.Charge(want - stagedCharged); err != nil {
				if len(hits) > 1 {
					return errIndexWindowTooLarge
				}
				return err
			}
			stagedCharged = want
		}
		return nil
	}

	// Charge staged batch columns and rowIndex map before allocating them so live
	// staging memory stays accounted after decoded blocks are released.
	stagedCap := len(hits)
	st := &indexStagingState{
		hits:          hits,
		chargeStaged:  chargeStaged,
		colCapBytes:   orderedBatchCapBytes(v.schema, stagedCap),
		rowIndexBytes: uint64(len(hits)) * orderedRowIndexEntryBytes,
		stagedCap:     stagedCap,
	}
	if err := chargeStaged(st.colCapBytes + st.rowIndexBytes); err != nil {
		return nil, err
	}
	st.staged = vectorized.NewRecordBatch(v.schema, stagedCap)
	st.rowIndex = make(map[orderedIndexHit][]int, len(hits))
	for _, hit := range hits {
		st.rowIndex[hit] = nil
	}
	st.rowBytes = make([]uint64, 0, stagedCap)
	is := v.sm.indexSchema.Load().(indexSchema)

	for tabIdx, tw := range tableWindows {
		if err := v.stageIndexTable(ctx, tabIdx, tw, is, st); err != nil {
			return nil, err
		}
	}
	return v.buildIndexOutputBatch(ctx, hits, st)
}

func (v *orderedIndexVecScan) closeIterError() error {
	var err error
	for i, it := range v.docIters {
		if it != nil {
			err = errors.Join(err, it.Close())
			v.docIters[i] = nil
		}
	}
	v.docIters = nil
	v.docHeap.iters = nil
	v.pendingAdvance = nil
	v.heapPrimed = false
	v.segmentOpen = false
	refundSlabExcess(v.lease, &v.indexCharged, 0)
	return err
}

func (v *orderedIndexVecScan) Release() {
	if v.closed {
		return
	}
	v.closed = true
	v.closeActiveSegment()
	v.pendingHits = nil
	v.pendingOffset = 0
	refundSlabExcess(v.lease, &v.hitsCharged, 0)
	for i := range v.remainingSegments {
		v.remainingSegments[i].DecRef()
	}
	v.remainingSegments = nil
	if v.tmpBlock != nil {
		releaseBlock(v.tmpBlock)
		v.tmpBlock = nil
	}
	for i := range v.segments {
		v.segments[i].DecRef()
	}
	v.segments = nil
}

func checkProtectorQuota(ctx context.Context, pm protector.Memory, bytes uint64) error {
	if pm == nil || bytes == 0 {
		return nil
	}
	quota := pm.AvailableBytes()
	if quota >= 0 && bytes > uint64(quota) {
		return fmt.Errorf("block scan quota exceeded: used %d bytes, quota is %d bytes", bytes, quota)
	}
	if err := pm.AcquireResource(ctx, bytes); err != nil {
		return fmt.Errorf("cannot acquire resource: %w", err)
	}
	return nil
}

func releaseHeldBlock(held heldCursor, lease query.BudgetLease, mem *vectorized.MemoryTracker) {
	if held.bc != nil {
		releaseBlockCursor(held.bc)
	}
	if held.memBytes > 0 && mem != nil {
		mem.Release(held.memBytes)
	}
	if held.leaseBytes > 0 && lease != nil {
		lease.Refund(held.leaseBytes)
	}
}

func loadHeldBlock(
	ctx context.Context,
	bs *blockScanResult,
	is indexSchema,
	tmpBlock *block,
	lease query.BudgetLease,
	mem *vectorized.MemoryTracker,
	budgetEngaged *bool,
	asc bool,
) (heldCursor, error) {
	held := heldCursor{leaseBytes: bs.bm.uncompressedSizeBytes}
	if lease != nil && held.leaseBytes > 0 {
		if err := ctx.Err(); err != nil {
			return heldCursor{}, err
		}
		if err := lease.Charge(held.leaseBytes); err != nil {
			return heldCursor{}, err
		}
	} else {
		held.leaseBytes = 0
	}
	if mem != nil {
		blockBytes := int64(bs.bm.uncompressedSizeBytes)
		if *budgetEngaged {
			if reserveErr := mem.Reserve(blockBytes); reserveErr != nil {
				releaseHeldBlock(held, lease, mem)
				return heldCursor{}, fmt.Errorf("%w: %w", ErrQueryMemoryBudgetExceeded, reserveErr)
			}
			held.memBytes = blockBytes
		} else {
			if mem.Reserve(blockBytes) == nil {
				held.memBytes = blockBytes
			}
			*budgetEngaged = true
		}
	}
	bc := generateBlockCursor()
	bc.init(bs.p, &bs.bm, bs.qo)
	if !loadBlockCursor(bc, tmpBlock, bs.qo, is) {
		releaseHeldBlock(held, lease, mem)
		return heldCursor{}, nil
	}
	if !asc {
		bc.idx = len(bc.timestamps) - 1
	} else {
		bc.idx = 0
	}
	held.bc = bc
	return held, nil
}

func appendBlockCursorRow(batch *vectorized.RecordBatch, schema *vectorized.BatchSchema, bc *blockCursor, row int) {
	tsCol := batch.Columns[schema.TimestampIndex()].(*vectorized.TypedColumn[int64])
	elemCol := batch.Columns[schema.ElementIDIndex()].(*vectorized.TypedColumn[int64])
	seriesCol := batch.Columns[schema.SeriesIDIndex()].(*vectorized.TypedColumn[int64])

	tsCol.Append(bc.timestamps[row])
	elemCol.Append(vstream.ElementIDToColumn(bc.elementIDs[row]))
	seriesCol.Append(vstream.SeriesIDToColumn(uint64(bc.bm.seriesID)))

	for _, cf := range bc.tagFamilies {
		for _, c := range cf.tags {
			colIdx, ok := schema.TagIndex(cf.name, c.name)
			if !ok {
				continue
			}
			tagCol := batch.Columns[colIdx].(*vectorized.TypedColumn[*modelv1.TagValue])
			schemaType, hasSchemaType := bc.schemaTagTypes[c.name]
			if len(c.values) > row && hasSchemaType && c.valueType == schemaType {
				tagCol.Append(mustDecodeTagValue(c.valueType, c.values[row]))
			} else {
				tagCol.Append(pbv1.NullTagValue)
			}
		}
	}

	targetLen := batch.Len + 1
	for _, def := range schema.Columns {
		if def.Role != vectorized.RoleTag {
			continue
		}
		colIdx, _ := schema.TagIndex(def.TagFamily, def.Name)
		col := batch.Columns[colIdx].(*vectorized.TypedColumn[*modelv1.TagValue])
		if col.Len() < targetLen {
			col.Append(pbv1.NullTagValue)
		}
	}
	if okIdx := schema.OrderKeyIndex(); okIdx >= 0 {
		orderCol := batch.Columns[okIdx].(*vectorized.TypedColumn[[]byte])
		if orderCol.Len() < targetLen {
			orderCol.Append(nil)
		}
	}
	batch.Len = targetLen
}

func fillOrderKeyColumn(batch *vectorized.RecordBatch, schema *vectorized.BatchSchema, orderTagFamily, orderTagName string) error {
	okIdx := schema.OrderKeyIndex()
	if okIdx < 0 || batch.Len == 0 {
		return nil
	}
	orderCol := batch.Columns[okIdx].(*vectorized.TypedColumn[[]byte])
	orderColIdx, hasOrderCol := schema.TagIndex(orderTagFamily, orderTagName)
	if !hasOrderCol {
		return nil
	}
	orderTagCol := batch.Columns[orderColIdx].(*vectorized.TypedColumn[*modelv1.TagValue])
	orderData := orderCol.Data()
	for row := range batch.Len {
		b, mErr := pbv1.MarshalTagValue(orderTagCol.Data()[row])
		if mErr != nil {
			return fmt.Errorf("stream vec scan: marshal order key for tag %s.%s: %w",
				orderTagFamily, orderTagName, mErr)
		}
		orderData[row] = b
	}
	return nil
}
