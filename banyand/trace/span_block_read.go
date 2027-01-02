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

// This file is the charged block read of a span stream. Every byte a block decode holds is reserved from the query lease
// before it is allocated, and it borrows nothing from a pool whose size it did not choose.

package trace

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"unsafe"

	internalencoding "github.com/apache/skywalking-banyandb/banyand/internal/encoding"
	pkgbytes "github.com/apache/skywalking-banyandb/pkg/bytes"
	"github.com/apache/skywalking-banyandb/pkg/compress/zstd"
	"github.com/apache/skywalking-banyandb/pkg/encoding"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

const (
	// maxDeclaredRows and maxDeclaredBlockBytes are far above what a writer puts into one block. Block metadata that declares
	// more is malformed, and the sizes below them can be added and multiplied without overflowing.
	maxDeclaredRows       = math.MaxUint32
	maxDeclaredBlockBytes = 1 << 40
	// maxSharedValues is the number of distinct values up to which the rows of a column are recognized as sharing them, which
	// is what a dictionary holds.
	maxSharedValues = 256
)

// checkBlockSizes rejects block metadata that declares sizes no writer produces, before anything is computed from them.
func checkBlockSizes(bm *blockMetadata) error {
	if bm.count > maxDeclaredRows || bm.spans == nil || bm.spans.size > maxDeclaredBlockBytes ||
		bm.uncompressedSpanSizeBytes > maxDeclaredBlockBytes {
		return fmt.Errorf("malformed block metadata: %d rows, %d bytes of spans", bm.count, bm.uncompressedSpanSizeBytes)
	}
	return nil
}

// exactBuffer returns a pooled buffer of n bytes that holds no more than n: a larger pooled one is dropped.
func exactBuffer(n int) *pkgbytes.Buffer {
	bb := bigValuePool.GenerateBounded(n)
	bb.Buf = pkgbytes.ResizeExact(bb.Buf[:0], n)
	return bb
}

// mustReadTagMetadata reads the tag metadata that location points at into tm. The buffer it is read through is returned to
// the pool even if the read panics.
func mustReadTagMetadata(tm *tagMetadata, location *dataBlock, reader fs.Reader) {
	bb := exactBuffer(int(location.size))
	defer bigValuePool.Release(bb)
	fs.MustReadData(reader, int64(location.offset), bb.Buf)
	if err := tm.unmarshal(bb.Buf); err != nil {
		logger.Panicf("%s: cannot unmarshal tagMetadata: %v", reader.Path(), err)
	}
}

// mustStoredValueBytes returns the stored size of the value block of the tag whose metadata location locates.
func mustStoredValueBytes(location *dataBlock, reader fs.Reader) uint64 {
	tm := generateTagMetadata()
	defer releaseTagMetadata(tm)
	mustReadTagMetadata(tm, location, reader)
	if tm.size > maxValuesBlockSize {
		logger.Panicf("%s: a value block cannot exceed %d bytes; got %d bytes", reader.Path(), maxValuesBlockSize, tm.size)
	}
	return tm.size
}

// blockSizes is what the tag metadata says about the block a stream is about to decode.
type blockSizes struct {
	// metadata is what reading the tag metadata takes, values the stored size of the value blocks of the projected tags.
	metadata uint64
	values   uint64
}

// tagMetadataBytes returns what reading the tag metadata of the projected tags of the block of cursor takes.
func tagMetadataBytes(cursor *blockCursor) (uint64, error) {
	n := uint64(1)
	for _, name := range cursor.bm.tagProjection.Names {
		location, ok := cursor.bm.tags[name]
		if !ok {
			continue
		}
		if location.size > maxTagsMetadataSize {
			return n, fmt.Errorf("malformed block metadata: %d bytes of tag metadata", location.size)
		}
		n += location.size
	}
	return n, nil
}

// reserveSizing reads the tag metadata of the projected tags, which holds the sizes of their value blocks, and adds what the
// read takes to the decode unit of the block.
func (s *spanStream) reserveSizing(cursor *blockCursor) (blockSizes, error) {
	var sizes blockSizes
	if err := checkBlockSizes(&cursor.bm); err != nil {
		return sizes, err
	}
	var err error
	if sizes.metadata, err = tagMetadataBytes(cursor); err != nil {
		return sizes, err
	}
	if err = query.Charge(s.ctx, sizes.metadata); err != nil {
		return sizes, err
	}
	s.unit = s.unit.Join(query.HoldCharge(s.ctx, sizes.metadata))
	for _, name := range cursor.bm.tagProjection.Names {
		location, ok := cursor.bm.tags[name]
		if !ok {
			continue
		}
		if err = s.ctx.Err(); err != nil {
			return sizes, err
		}
		sizes.values += mustStoredValueBytes(location, cursor.p.tagMetadata[name])
	}
	return sizes, nil
}

// decodeReserve is the reservation the decoder of one block takes for its payloads as it learns their sizes.
type decodeReserve struct {
	stream *spanStream
	// refused is the error of a reservation the lease did not take.
	refused error
	// prepaid is what of the payloads the estimate of the block already reserved.
	prepaid uint64
	// copies is how often the payload being decoded is held at once: twice for the span IDs, which are copied into strings.
	copies uint64
}

func (r *decodeReserve) reserve(payload int) error {
	need := uint64(payload) * r.copies
	covered := min(need, r.prepaid)
	r.prepaid -= covered
	rest := need - covered
	if r.refused = query.Charge(r.stream.ctx, rest); r.refused != nil {
		return r.refused
	}
	r.stream.unit = r.stream.unit.Join(query.HoldCharge(r.stream.ctx, rest))
	return nil
}

// boundDecoder bounds decoder to what the lease can still take, and makes it reserve each payload before decompressing it.
// Others may share the lease, so what is left is not the stream's until it is charged. The bodies are in the estimate.
func (s *spanStream) boundDecoder(decoder *encoding.BytesBlockDecoder, cursor *blockCursor) *decodeReserve {
	reservation := &decodeReserve{stream: s, copies: 1}
	headroom := leaseHeadroom(s.ctx)
	if headroom >= math.MaxInt/2 {
		return reservation
	}
	if !s.opts.ExcludeSpan {
		reservation.prepaid = cursor.bm.uncompressedSpanSizeBytes
	}
	decoder.SetMaxBytes(int(max(headroom, 1)))
	decoder.SetReserve(reservation.reserve)
	return reservation
}

// readBlock reads the block of cursor into s.decoded: the span IDs, the bodies unless they are excluded, and then the
// columns. The storage readers panic on what they cannot decode; a decode that the decoder bound refuses is a
// budget failure, and keeps the identity of one, as does one whose reservation failed.
func (s *spanStream) readBlock(cursor *blockCursor) (err error) {
	decoder := &cursor.tagValuesDecoder
	reservation := s.boundDecoder(decoder, cursor)
	defer func() {
		if r := recover(); r != nil {
			if reservation.refused != nil {
				err = fmt.Errorf("reserve the values: %w", reservation.refused)
				return
			}
			if strings.Contains(fmt.Sprint(r), zstd.ErrDecompressionLimit.Error()) {
				err = fmt.Errorf("the block expands beyond what the query may hold: %w", vectorized.ErrMemoryBudgetExceeded)
				return
			}
			panic(r)
		}
	}()
	if err = s.mustReadSpans(decoder, reservation, cursor); err != nil {
		return err
	}
	if s.wants != nil {
		// A block without a requested span cannot qualify, regardless of its tag values.
		if !s.wants(s.decoded.spanIDs) {
			return nil
		}
		if err = s.reserveColumnArrays(cursor); err != nil {
			return fmt.Errorf("reserve the columns: %w", err)
		}
		sizes, sizeErr := s.reserveSizing(cursor)
		if sizeErr != nil {
			return sizeErr
		}
		if err = query.Charge(s.ctx, sizes.values); err != nil {
			return fmt.Errorf("reserve the value blocks: %w", err)
		}
		s.unit = s.unit.Join(query.HoldCharge(s.ctx, sizes.values))
	}
	return s.mustReadColumns(decoder, cursor)
}

// mustReadSpans reads the span block, which holds the span IDs followed by the span bodies. The bodies are views of the
// decoder's backing array, which they alone keep alive.
func (s *spanStream) mustReadSpans(decoder *encoding.BytesBlockDecoder, reservation *decodeReserve, cursor *blockCursor) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	count := int(cursor.bm.count)
	bb := exactBuffer(int(cursor.bm.spans.size))
	defer bigValuePool.Release(bb)
	fs.MustReadData(cursor.p.spans, int64(cursor.bm.spans.offset), bb.Buf)

	reservation.copies = 2
	ids, tail, err := decoder.DecodeWithTail(make([][]byte, 0, count), bb.Buf, cursor.bm.count)
	reservation.copies = 1
	if err != nil {
		logger.Panicf("cannot decode spanIDs: %v", err)
	}
	// Each payload gets a backing of its own: a shared one would be copied as it grows.
	decoder.DetachBacking()
	for _, id := range ids {
		s.decoded.spanIDs = append(s.decoded.spanIDs, string(id))
	}
	if s.opts.ExcludeSpan {
		s.decoded.spans = s.decoded.spans[:count]
		clear(s.decoded.spans)
		return nil
	}
	s.decoded.spans, err = decoder.Decode(s.decoded.spans[:0], tail, cursor.bm.count)
	if err != nil {
		logger.Panicf("cannot decode spans: %v", err)
	}
	decoder.DetachBacking()
	return nil
}

// mustReadColumns reads the projected columns of the block.
func (s *spanStream) mustReadColumns(decoder *encoding.BytesBlockDecoder, cursor *blockCursor) error {
	rows := int(cursor.bm.count)
	for i, name := range cursor.bm.tagProjection.Names {
		column := &s.decoded.tags[i]
		column.name, column.valueType = name, pbv1.ValueTypeUnknown
		location, ok := cursor.bm.tags[name]
		if !ok {
			column.resizeValues(rows)
			clear(column.values)
			continue
		}
		if err := s.mustReadColumn(decoder, cursor, column, location); err != nil {
			return err
		}
	}
	return nil
}

func (s *spanStream) mustReadColumn(decoder *encoding.BytesBlockDecoder, cursor *blockCursor, column *tag, location *dataBlock) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	tm := generateTagMetadata()
	defer releaseTagMetadata(tm)
	mustReadTagMetadata(tm, location, cursor.p.tagMetadata[column.name])
	valueType, ok := cursor.bm.tagType[column.name]
	if !ok {
		return nil
	}
	column.valueType = valueType
	if valueType == pbv1.ValueTypeUnknown {
		for range cursor.bm.count {
			column.values = append(column.values, nil)
		}
		return nil
	}
	if err := s.ctx.Err(); err != nil {
		return err
	}
	reader := cursor.p.tags[column.name]
	if tm.size > maxValuesBlockSize {
		logger.Panicf("%s: block size cannot exceed %d bytes; got %d bytes", reader.Path(), maxValuesBlockSize, tm.size)
	}
	bb := exactBuffer(int(tm.size))
	defer bigValuePool.Release(bb)
	fs.MustReadData(reader, int64(tm.offset), bb.Buf)
	var err error
	column.values, err = internalencoding.DecodeTagValues(column.values, decoder, bb, valueType, int(cursor.bm.count))
	if err != nil {
		logger.Panicf("%s: failed to decode tag values: %v", reader.Path(), err)
	}
	// The values of this column alone keep its backing alive.
	decoder.DetachBacking()
	return nil
}

// settleBlock corrects the decode unit, which holds what was reserved, to what the decoded block keeps.
func (s *spanStream) settleBlock() error {
	arrays := retainedArrayBytes(s.decoded)
	growth := arrays - min(arrays, s.retained.Size())
	actual := decodedBlockBytes(s.decoded, s.opts.ExcludeSpan) + growth
	// Draw settles the reservation against what was decoded: it takes the actual size from the reservation, charges
	// what is missing and leaves what is over in the reservation, which Release refunds.
	if err := s.unit.Draw(s.ctx, actual); err != nil {
		return fmt.Errorf("a decoded block needs %d bytes: %w", actual, err)
	}
	s.unit.Release()
	s.unit = query.HoldCharge(s.ctx, actual)
	s.unitArrays = growth
	return nil
}

// decodedBlockBytes is what the values of the decoded block b keep alive, apart from its row arrays.
func decodedBlockBytes(b *block, excludeSpan bool) uint64 {
	var n uint64
	if !excludeSpan {
		for i := range b.spans {
			n += uint64(len(b.spans[i]))
		}
	}
	for _, id := range b.spanIDs {
		n += uint64(len(id))
	}
	for i := range b.tags {
		n += columnBytes(b.tags[i].values)
	}
	return n
}

// columnBytes returns the bytes the values of one column keep alive. Rows of a dictionary-encoded column are views of the
// same value, which counts once.
func columnBytes(values [][]byte) uint64 {
	var (
		seen       [maxSharedValues]*byte
		distinct   int
		once, each uint64
	)
	for _, value := range values {
		each += uint64(len(value))
	}
	for _, value := range values {
		if len(value) == 0 {
			continue
		}
		data := unsafe.SliceData(value)
		if slices.Contains(seen[:distinct], data) {
			continue
		}
		// More values than a dictionary holds: the rows have their own.
		if distinct == len(seen) {
			return each
		}
		seen[distinct] = data
		distinct++
		once += uint64(len(value))
	}
	return once
}
