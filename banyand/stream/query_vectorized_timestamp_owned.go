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
	"context"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/pkg/encoding"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
)

// The stored size counts values, not decoded row headers or decoder capacity.
// Reserve both the shared decoder backing and independently decoded dictionary /
// numeric values, exact row arrays, metadata, and entity substitution payloads.
func (v *orderedTSVecScan) timestampPayloadRetainedBound(source *blockCursor) uint64 {
	count := source.bm.count
	raw := source.bm.uncompressedSizeBytes - min(source.bm.uncompressedSizeBytes, count*16)
	tags := 0
	for _, projection := range v.qo.TagProjection {
		tags += len(projection.Names)
	}
	entityBytes := uint64(0)
	for _, value := range v.ts.qo.seriesToEntity[source.bm.seriesID] {
		entityBytes += uint64(proto.Size(value))*8 + 64
	}
	return roundUpSlab(2*raw + count*(16+24*uint64(tags)) + blockMetadataBytes(&source.bm) + uint64(tags)*(256+8192) + entityBytes*uint64(max(tags, 1)) + 4096)
}

func (v *orderedTSVecScan) reserveTimestampDecode(bytes uint64) (heldCursor, error) {
	held := heldCursor{}
	if v.lease != nil {
		if err := v.lease.Charge(bytes); err != nil {
			return held, err
		}
		held.leaseBytes = bytes
	}
	if v.mem != nil {
		if err := v.mem.Reserve(int64(bytes)); err != nil {
			releaseHeldBlock(held, v.lease, v.mem)
			return heldCursor{}, fmt.Errorf("%w: %w", ErrQueryMemoryBudgetExceeded, err)
		}
		held.memBytes = int64(bytes)
	}
	return held, nil
}

func (v *orderedTSVecScan) refundTimestampDecode(held *heldCursor, bytes uint64) {
	if held.leaseBytes > 0 {
		v.lease.Refund(bytes)
		held.leaseBytes -= bytes
	}
	if held.memBytes > 0 {
		v.mem.Release(int64(bytes))
		held.memBytes -= int64(bytes)
	}
}

func timestampCompressedScratch(source *blockCursor) (uint64, bool, error) {
	usesPlain := false
	largest := 2 * max(source.bm.timestamps.size, 1024)
	for name, location := range source.bm.tagFamilies {
		data := make([]byte, location.size)
		fs.MustReadData(source.p.tagFamilyMetadata[name], int64(location.offset), data)
		var metadata tagFamilyMetadata
		if err := metadata.unmarshal(data); err != nil {
			return 0, false, err
		}
		for _, column := range metadata.tagMetadata {
			largest = max(largest, 2*max(column.size, 1024))
			if column.size == 0 || column.valueType == pbv1.ValueTypeUnknown {
				continue
			}
			var header [1]byte
			fs.MustReadData(source.p.tagFamilies[name], int64(column.offset), header[:])
			kind := encoding.EncodeType(header[0])
			if column.valueType == pbv1.ValueTypeInt64 || column.valueType == pbv1.ValueTypeFloat64 {
				usesPlain = usesPlain || kind == encoding.EncodeTypePlain
			} else {
				usesPlain = usesPlain || kind != encoding.EncodeTypeDictionary
			}
		}
	}
	return largest, usesPlain, nil
}

// The decoded block is private: its slices move into the cursor and are never
// copied into a second set of per-row tag headers or returned to a global pool.
func (v *orderedTSVecScan) loadOwnedTimestampPayload(ctx context.Context, source *blockCursor) (result heldCursor, err error) {
	if err = ctx.Err(); err != nil {
		return result, err
	}
	retained := v.timestampPayloadRetainedBound(source)
	metadataScratch := uint64(1024)
	for _, location := range source.bm.tagFamilies {
		metadataScratch += 4 * location.size
	}
	held, err := v.reserveTimestampDecode(metadataScratch)
	if err != nil {
		return result, err
	}
	defer func() {
		if result.bc == nil {
			releaseHeldBlock(held, v.lease, v.mem)
		}
	}()
	compressed, usesPlain, err := timestampCompressedScratch(source)
	if err != nil {
		return result, err
	}
	// Lengths, numeric temporary columns, dictionary indices and timestamp deltas
	// use bounded reusable vectors. Compressed reads coexist with those vectors.
	scratch := compressed + 32*max(source.bm.count, 1024)
	if !usesPlain {
		retained -= source.bm.uncompressedSizeBytes - min(source.bm.uncompressedSizeBytes, source.bm.count*16)
	}
	total := scratch + retained
	if total > metadataScratch {
		extra, reserveErr := v.reserveTimestampDecode(total - metadataScratch)
		if reserveErr != nil {
			return result, reserveErr
		}
		held.leaseBytes += extra.leaseBytes
		held.memBytes += extra.memBytes
	} else {
		v.refundTimestampDecode(&held, metadataScratch-total)
	}
	bc := &blockCursor{}
	bc.init(source.p, &source.bm, v.ts.qo)
	bc.elementFilter = source.elementFilter
	bc.privatePayload = true
	held.bc = bc
	count := int(source.bm.count)
	raw := source.bm.uncompressedSizeBytes - min(source.bm.uncompressedSizeBytes, source.bm.count*16)
	bc.tagValuesDecoder.PreallocateOnDecode(int(raw))
	decoded := block{timestamps: make([]int64, 0, count), elementIDs: make([]uint64, 0, count), tagFamilies: make([]tagFamily, len(bc.tagProjection))}
	for i, projection := range bc.tagProjection {
		decoded.tagFamilies[i].tags = make([]tag, len(projection.Names))
		for j := range decoded.tagFamilies[i].tags {
			decoded.tagFamilies[i].tags[j].values = make([][]byte, 0, count)
		}
	}
	bc.bm.tagProjection = bc.tagProjection
	decoded.mustReadFrom(&bc.tagValuesDecoder, bc.p, bc.bm, bc.schemaTagTypes)
	bc.timestamps, bc.elementIDs, bc.tagFamilies = decoded.timestamps, decoded.elementIDs, decoded.tagFamilies
	bc.compactTimestampPayload()
	if len(bc.timestamps) == 0 {
		return result, nil
	}
	populateBlockCursorEntities(bc, v.ts.qo, v.sm.indexSchema.Load().(indexSchema))
	// Plain values occupy the already reserved shared backing. Remove their
	// duplicate external-value allowance; dictionary/numeric capacity remains
	// conservatively covered, including per-column allocator rounding.
	v.refundTimestampDecode(&held, scratch+retained-v.timestampPayloadActualBound(source, bc))
	return held, nil
}

func (bc *blockCursor) compactTimestampPayload() {
	count := 0
	for row, ts := range bc.timestamps {
		selected := ts >= bc.minTimestamp && ts <= bc.maxTimestamp
		if bc.elementFilter != nil {
			selected = bc.elementFilter.Contains(bc.elementIDs[row])
		}
		if !selected {
			continue
		}
		bc.timestamps[count], bc.elementIDs[count] = ts, bc.elementIDs[row]
		for i := range bc.tagFamilies {
			for j := range bc.tagFamilies[i].tags {
				values := bc.tagFamilies[i].tags[j].values
				if len(values) > row {
					values[count] = values[row]
				}
			}
		}
		count++
	}
	bc.timestamps, bc.elementIDs = bc.timestamps[:count], bc.elementIDs[:count]
	for i := range bc.tagFamilies {
		for j := range bc.tagFamilies[i].tags {
			values := bc.tagFamilies[i].tags[j].values
			if len(values) >= count {
				clear(values[count:])
				bc.tagFamilies[i].tags[j].values = values[:count]
			}
		}
	}
}

func (v *orderedTSVecScan) timestampPayloadActualBound(source, payload *blockCursor) uint64 {
	raw := source.bm.uncompressedSizeBytes - min(source.bm.uncompressedSizeBytes, source.bm.count*16)
	unusedBacking := raw - min(raw, uint64(payload.tagValuesDecoder.BackingCap()))
	return v.timestampPayloadRetainedBound(source) - unusedBacking - uint64(payload.tagValuesDecoder.DecodedLen())
}
