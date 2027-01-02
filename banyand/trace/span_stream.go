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
	"io"
	"math"
	"math/bits"
	"runtime/debug"
	"strings"
	"sync/atomic"

	"github.com/pkg/errors"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/pkg/compress/zstd"
	"github.com/apache/skywalking-banyandb/pkg/encoding"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

const (
	// defaultSpanBatchRows and defaultSpanBatchBytes bound one batch of a span stream.
	defaultSpanBatchRows  = 256
	defaultSpanBatchBytes = 1 << 20
	// spanStreamBaseBytes and spanStreamPartBytes reserve the retained metadata of a stream: the block cursor, the decode
	// buffers' headers, the schema tag types, and the primary-block metadata of each part it walks. Tag types that take more
	// than the base are charged in full.
	spanStreamBaseBytes = 16 << 10
	spanStreamPartBytes = 8 << 10
	// spanStreamSelectionBytes prices what selecting the parts takes for each part of the view, selected or not: the entries of
	// the part lists and the room a growing list has spare. spanStreamSchemaTagBytes prices an entry of the schema tag types.
	// spanStreamTagBytes prices what a projected tag takes in the lists and maps of a block, whether the block has it or not.
	spanStreamSelectionBytes = 128
	spanStreamSchemaTagBytes = 64
	spanStreamTagBytes       = 192
	// undeclaredPrimaryBytes is the size below which the encoder leaves the content size out of a frame.
	undeclaredPrimaryBytes = 256
	// blockMetadataBytes and blockMetadataTagBytes estimate the memory of the metadata of one block, and of each tag of its
	// part: every entry has maps of the tag types and of the tag blocks, which have room for several tags even when there is one.
	blockMetadataBytes    = 640
	blockMetadataTagBytes = 128
	// spanIDScratchBytes prices what decoding the span IDs of a block takes for a row, apart from what the block keeps: a slice
	// header, and the length both as it is stored, which takes up to eight bytes, and as it is decoded.
	spanIDScratchBytes = 40
	// int64ScratchBytes and float64ScratchBytes price what decoding a numeric tag takes for a row: the value and the arrays it
	// is decoded through. The stored size tells nothing about them, and the decoder bound does not limit them.
	int64ScratchBytes   = 16
	float64ScratchBytes = 24
	// columnScratchBytes prices, for a row of a stored tag, the length table or the dictionary runs and indices it is decoded
	// through. bodyScratchBytes prices the length table of the span bodies for a row.
	columnScratchBytes = 32
	bodyScratchBytes   = 16
	// spanCellOverhead estimates the objects a converted tag value needs on top of its content: the TagValue, its oneof wrapper
	// and the scalar message (120 bytes), the pointer of the column slice and the slice header of the column.
	spanCellOverhead = 152
	// spanRowOverhead estimates the headers a decoded span needs on top of its content.
	spanRowOverhead = 48
	// spanIDHeaderBytes, spanBodyHeaderBytes and spanValueHeaderBytes are the headers of one decoded row: the span-ID
	// string, the span-body slice and each projected tag-value slice.
	spanIDHeaderBytes    = 16
	spanBodyHeaderBytes  = 24
	spanValueHeaderBytes = 24
	// spanElementBytes prices one element of a converted array tag: its Go header, and the growth of the slice that holds it.
	spanElementBytes = 32
)

// SpanQuerier is implemented by the traces that can read the spans of one trace incrementally.
type SpanQuerier interface {
	// QuerySpans opens an owned stream over the spans of opts.TraceID. The caller must Close it.
	QuerySpans(ctx context.Context, opts model.TraceSpanQueryOptions) (model.TraceSpanStream, error)
}

var _ SpanQuerier = (*trace)(nil)

// spanBlockReadHook is called before every block a span stream decodes, with the number of blocks decoded so far.
// It is nil outside tests.
var spanBlockReadHook atomic.Pointer[func(int)]

// QuerySpans implements SpanQuerier. It pins the same storage references the trace-ID query pins, the selected segments
// and the segments that may complete the trace, but reads no block until Next asks for it.
func (t *trace) QuerySpans(ctx context.Context, opts model.TraceSpanQueryOptions) (model.TraceSpanStream, error) {
	if opts.TraceID == "" {
		return nil, errors.New("a span stream needs a trace ID")
	}
	if opts.TimeRange == nil || traceTimeRangeEmpty(*opts.TimeRange) {
		return nil, errors.New("a span stream needs a non-empty time range")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	tsdb, err := t.ensureTSDB()
	if err != nil {
		return nil, err
	}
	segments, err := tsdb.SelectSegments(*opts.TimeRange, true)
	if err != nil {
		return nil, err
	}
	stream := &spanStream{opts: opts, segments: segments}
	if len(segments) > 0 {
		var extra []storage.Segment[*tsTable, option]
		var scanTables []*tsTable
		scanTables, extra, err = t.completionTables(tsdb, segments, *opts.TimeRange, collectTables(segments))
		if err != nil {
			stream.Close()
			return nil, err
		}
		stream.segments = append(stream.segments, extra...)
		stream.snapshots = currentSnapshots(scanTables)
	}
	stream.ctx, stream.cancel = query.WithScanTimeout(ctx, query.ScanTimeout)
	if err = stream.start(t); err != nil {
		stream.Close()
		return nil, err
	}
	return stream, nil
}

// spanStream is the owned, pull-driven iterator of QuerySpans. It holds the segments, the snapshots of their tables, one
// block cursor and one decoded block; a block is read only when the batches of the previous one are all handed out.
type spanStream struct {
	ctx     context.Context
	err     error
	cancel  context.CancelFunc
	tstIter *tstIter
	bma     *blockMetadataArray
	cursor  *blockCursor
	decoded *block
	base    *query.HeldCharge
	unit    *query.HeldCharge
	// retained is the charge of the row arrays of the decoded block, which keep their capacity until the stream is closed.
	retained *query.HeldCharge
	// pending is the batch being filled. The stream owns it until Next returns it, so Close refunds it after a panic.
	pending *model.TraceSpanBatch
	// wants reports whether a block with these span IDs holds a row the caller looks at. Nil takes every block.
	wants      func(spanIDs []string) bool
	primary    *primaryBlockBudget
	schemaTags map[string]pbv1.ValueType
	segments   []storage.Segment[*tsTable, option]
	snapshots  []*snapshot
	opts       model.TraceSpanQueryOptions
	// row is the next row of the decoded block to hand out.
	row     int
	blocks  int
	spans   uint64
	batches uint64
	// unitArrays is the part of unit that pays for the growth of the row arrays.
	unitArrays uint64
	ended      bool
	closed     bool
}

func (s *spanStream) start(t *trace) error {
	var partCount int
	for _, snap := range s.snapshots {
		partCount += len(snap.parts)
	}
	if partCount == 0 {
		return nil
	}
	// The schema tag types, the part lists and what the projection takes are reserved before they are built, and stay charged
	// until the stream is closed: the walk keeps the selected parts.
	schema := t.schema.GetTags()
	schemaBytes, listBytes := uint64(len(schema))*spanStreamSchemaTagBytes, uint64(partCount)*spanStreamSelectionBytes
	projectionBytes := uint64(len(s.opts.Tags)) * spanStreamTagBytes
	if err := query.Charge(s.ctx, schemaBytes+listBytes+projectionBytes); err != nil {
		return fmt.Errorf("reserve the selection of %d parts and %d tags: %w", partCount, len(s.opts.Tags), err)
	}
	s.base = query.HoldCharge(s.ctx, schemaBytes+listBytes+projectionBytes)
	s.schemaTags = make(map[string]pbv1.ValueType, len(schema))
	for _, tag := range schema {
		if vt := pbv1.TagValueSpecToValueType(tag.GetType()); vt != pbv1.ValueTypeUnknown {
			s.schemaTags[tag.GetName()] = vt
		}
	}
	batch := traceBatch{
		traceIDs:      map[uint64][]string{0: {s.opts.TraceID}},
		traceIDsOrder: []string{s.opts.TraceID},
		keys:          map[string]int64{s.opts.TraceID: 0},
	}
	parts, groupedIDs, _ := selectVectorizedTraceParts(batch, s.snapshots)
	if len(parts) == 0 {
		return nil
	}
	// The metadata the walk retains is reserved before it is allocated. The part lists and what the projection takes, which
	// stay charged, are a share of it.
	reserve := spanStreamBaseBytes - min(schemaBytes, spanStreamBaseBytes) + uint64(len(parts))*spanStreamPartBytes
	reserve -= min(reserve, listBytes+projectionBytes)
	if err := query.Charge(s.ctx, reserve); err != nil {
		return err
	}
	s.base = s.base.Join(query.HoldCharge(s.ctx, reserve))
	s.bma = generateBlockMetadataArray()
	s.tstIter = generateTstIter()
	s.tstIter.init(s.bma, parts, groupedIDs)
	s.tstIter.clock = query.ScanClockFrom(s.ctx)
	s.primary = &primaryBlockBudget{ctx: s.ctx}
	for _, pi := range s.tstIter.piPool {
		pi.budget = s.primary
	}
	if err := s.tstIter.Error(); err != nil {
		return fmt.Errorf("cannot init the block walk: %w", err)
	}
	return nil
}

// Next implements model.TraceSpanStream.
func (s *spanStream) Next(ctx context.Context) (event model.TraceSpanEvent, err error) {
	if s.closed {
		return model.TraceSpanEvent{}, errors.New("the span stream is closed")
	}
	if s.err != nil {
		return model.TraceSpanEvent{}, s.err
	}
	if s.ended {
		return model.TraceSpanEvent{}, io.EOF
	}
	defer func() {
		if r := recover(); r != nil {
			// A block that cannot be decoded panics in the storage readers.
			logger.GetLogger("trace-span-stream").Error().Interface("panic", r).Str("stack", string(debug.Stack())).Msg("panic")
			s.err = fmt.Errorf("read a block of trace %s: %v", s.opts.TraceID, r)
			event, err = model.TraceSpanEvent{}, s.err
			s.dropDecoded()
		}
	}()
	for {
		if ctxErr := firstError(ctx.Err(), s.ctx.Err()); ctxErr != nil {
			s.err = errors.WithMessagef(ctxErr, "interrupt: delivered %d spans", s.spans)
			return model.TraceSpanEvent{}, s.err
		}
		if s.decoded != nil && s.row < len(s.decoded.spanIDs) {
			batch, batchErr := s.nextBatch()
			if batchErr != nil {
				s.err = batchErr
				return model.TraceSpanEvent{}, s.err
			}
			s.spans += uint64(len(batch.SpanIDs))
			s.batches++
			return model.TraceSpanEvent{Kind: model.TraceSpanEventBatch, Batch: batch}, nil
		}
		s.finishBlock()
		more, loadErr := s.loadNextBlock()
		if loadErr != nil {
			s.err = loadErr
			return model.TraceSpanEvent{}, s.err
		}
		if !more {
			s.ended = true
			return model.TraceSpanEvent{Kind: model.TraceSpanEventEndTrace, Spans: s.spans, Batches: s.batches}, nil
		}
	}
}

func firstError(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// loadNextBlock decodes the next block of the trace. It reports false when the walk is over.
func (s *spanStream) loadNextBlock() (bool, error) {
	if s.tstIter == nil {
		return false, nil
	}
	for s.tstIter.nextBlock() {
		if openErr := s.openBlock(s.tstIter.piPool[s.tstIter.idx]); openErr != nil {
			return false, openErr
		}
		if len(s.decoded.spanIDs) == 0 {
			s.finishBlock()
			continue
		}
		return true, nil
	}
	if err := s.tstIter.Error(); err != nil {
		return false, fmt.Errorf("cannot walk the blocks of trace %s: %w", s.opts.TraceID, err)
	}
	return false, nil
}

// openBlock decodes the block the walk of pi is at.
func (s *spanStream) openBlock(pi *partIter) error {
	cursor := generateBlockCursor()
	cursor.init(pi.p, pi.curBlock, queryOptions{
		TraceQueryOptions: model.TraceQueryOptions{TagProjection: &model.TagProjection{Names: s.opts.Tags}},
		schemaTagTypes:    s.schemaTags,
	})
	cursor.resolveTagProjection()
	// The stream owns the cursor and the decode unit from here on, so Close releases them even if the read panics.
	s.cursor, s.row = cursor, 0
	if err := s.decodeBlock(cursor); err != nil {
		s.dropDecoded()
		return err
	}
	return nil
}

// decodeBlock decodes the block of cursor into s.decoded. The decode unit is reserved from the query lease first by
// what the block metadata and the projected tag metadata say it needs, and corrected by what was decoded; a unit that does
// not fit fails the stream. The payload of each compressed block of values is added to the unit before it is decompressed, and
// the decoder is bound to what the lease has left, so data that expands beyond the lease fails before it is allocated.
func (s *spanStream) decodeBlock(cursor *blockCursor) error {
	if err := s.decodeUnit(cursor); err != nil {
		return fmt.Errorf("decode a block of trace %s: %w", s.opts.TraceID, err)
	}
	return nil
}

func (s *spanStream) decodeUnit(cursor *blockCursor) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	// A stream that takes every block reads its columns for certain, so they are sized and reserved with the rest of the block:
	// the tag metadata, which holds the size of the value block of each projected tag, is read first. Otherwise the span IDs
	// tell whether the block is wanted, and so whether its columns have to fit.
	var (
		sizes   blockSizes
		columns int
		err     error
	)
	if s.wants == nil {
		sizes, err = s.reserveSizing(cursor)
		columns = len(cursor.bm.tagProjection.Names)
	} else {
		err = checkBlockSizes(&cursor.bm)
	}
	if err != nil {
		return err
	}
	if s.decoded == nil {
		// The block is not taken from the pool: its row arrays are charged by their capacity, which a pooled block
		// would bring from some earlier query.
		s.decoded = &block{}
	}
	// The arrays the decoded block already keeps are charged by s.retained. An array that is too small is replaced, and is alive
	// until the new one takes over, so the new one is reserved whole.
	estimate := cursor.bm.spans.size + rowArrayGrowthBytes(s.decoded, cursor.bm.count, columns) + spanScratchBytes(cursor, s.opts.ExcludeSpan)
	if s.wants == nil {
		estimate += columnsScratchBytes(cursor) + sizes.values
	}
	if !s.opts.ExcludeSpan {
		estimate += cursor.bm.uncompressedSpanSizeBytes
	}
	if err = query.Charge(s.ctx, estimate); err != nil {
		return err
	}
	s.unit = s.unit.Join(query.HoldCharge(s.ctx, estimate))
	// The row arrays are allocated here, at the capacity the estimate priced, so the decoders, which append one row at a
	// time, fill them without growing them.
	sizeRowArrays(s.decoded, int(cursor.bm.count), columns)
	if hook := spanBlockReadHook.Load(); hook != nil {
		(*hook)(s.blocks)
	}
	s.blocks++
	if err = s.readBlock(cursor); err != nil {
		return err
	}
	if clock := query.ScanClockFrom(s.ctx); clock != nil {
		clock.Progress()
	}
	return s.settleBlock()
}

// retainedArrayBytes is what the row arrays of b occupy by their capacity: the span IDs, the bodies and the value array of
// every tag, which grow on their own and keep their backing arrays when the block is reset.
func retainedArrayBytes(b *block) uint64 {
	n := uint64(cap(b.spanIDs))*spanIDHeaderBytes + uint64(cap(b.spans))*spanBodyHeaderBytes
	// A reset truncates the tags but keeps their value arrays.
	for _, column := range b.tags[:cap(b.tags)] {
		n += uint64(cap(column.values)) * spanValueHeaderBytes
	}
	return n
}

// spanScratchBytes is what decoding the span IDs and the bodies of the block of cursor takes beyond what is stored and what
// the row arrays hold.
func spanScratchBytes(cursor *blockCursor, excludeSpan bool) uint64 {
	perRow := uint64(spanIDScratchBytes)
	if !excludeSpan {
		perRow += bodyScratchBytes
	}
	return cursor.bm.count * perRow
}

// columnsScratchBytes is what decoding the projected columns of the block of cursor takes beyond what is stored and what the
// row arrays hold.
func columnsScratchBytes(cursor *blockCursor) uint64 {
	var perRow uint64
	for _, name := range cursor.bm.tagProjection.Names {
		if _, ok := cursor.bm.tags[name]; !ok {
			continue
		}
		perRow += columnScratchBytes
		switch cursor.bm.tagType[name] {
		case pbv1.ValueTypeInt64:
			perRow += int64ScratchBytes
		case pbv1.ValueTypeFloat64:
			perRow += float64ScratchBytes
		case pbv1.ValueTypeUnknown, pbv1.ValueTypeStr, pbv1.ValueTypeBinaryData, pbv1.ValueTypeStrArr, pbv1.ValueTypeInt64Arr,
			pbv1.ValueTypeTimestamp:
		}
	}
	return cursor.bm.count * perRow
}

// columnArrayBytes is what decoding the projected columns of the block of cursor takes apart from their stored values, once
// the span IDs and the bodies have their arrays.
func (s *spanStream) columnArrayBytes(cursor *blockCursor) uint64 {
	return rowArrayGrowthBytes(s.decoded, cursor.bm.count, len(cursor.bm.tagProjection.Names)) + columnsScratchBytes(cursor)
}

// reserveColumnArrays reserves what columnArrayBytes prices and allocates the row arrays of the columns.
func (s *spanStream) reserveColumnArrays(cursor *blockCursor) error {
	size := s.columnArrayBytes(cursor)
	if err := query.Charge(s.ctx, size); err != nil {
		return err
	}
	s.unit = s.unit.Join(query.HoldCharge(s.ctx, size))
	sizeRowArrays(s.decoded, int(cursor.bm.count), len(cursor.bm.tagProjection.Names))
	return nil
}

// rowArrayGrowthBytes is what has to be reserved for the row arrays of b when a block of rows rows and tags projected tags is
// decoded into it: a new array of exactly rows entries for the span IDs, for the bodies and for every projected tag whose
// array is smaller, which sizeRowArrays allocates.
func rowArrayGrowthBytes(b *block, rows uint64, tags int) uint64 {
	var n uint64
	if rows > uint64(cap(b.spanIDs)) {
		n += rows * spanIDHeaderBytes
	}
	if rows > uint64(cap(b.spans)) {
		n += rows * spanBodyHeaderBytes
	}
	kept := b.tags[:cap(b.tags)]
	for i := 0; i < tags; i++ {
		if i < len(kept) && uint64(cap(kept[i].values)) >= rows {
			continue
		}
		n += rows * spanValueHeaderBytes
	}
	return n
}

// sizeRowArrays gives the span IDs, the bodies and each of the first tags tag arrays of b room for rows values. An array that
// is too small is replaced by one of exactly rows entries; the decode reuses the arrays, since a reset keeps them.
func sizeRowArrays(b *block, rows, tags int) {
	if cap(b.spanIDs) < rows {
		b.spanIDs = make([]string, 0, rows)
	}
	if cap(b.spans) < rows {
		b.spans = make([][]byte, 0, rows)
	}
	b.resizeTags(tags)
	for i := range b.tags {
		if cap(b.tags[i].values) < rows {
			b.tags[i].values = make([][]byte, 0, rows)
		}
	}
}

// leaseHeadroom returns the bytes the lease of ctx can still take, or MaxInt64 when it has no bound.
func leaseHeadroom(ctx context.Context) uint64 {
	lease, ok := query.BudgetLeaseFromContext(ctx)
	if !ok || lease.Limit() == 0 {
		return math.MaxInt64
	}
	return lease.Limit() - min(lease.Used(), lease.Limit())
}

// nextBatch copies the next rows of the decoded block into an owned batch. Its memory is charged before it is allocated.
func (s *spanStream) nextBatch() (*model.TraceSpanBatch, error) {
	maxRows, maxBytes := s.opts.MaxBatchRows, s.opts.MaxBatchBytes
	if maxRows <= 0 {
		maxRows = defaultSpanBatchRows
	}
	if maxBytes == 0 {
		maxBytes = defaultSpanBatchBytes
	}
	maxBytes = query.BatchBytes(s.ctx, maxBytes)
	columns := s.columnTags()
	end := s.row
	var size uint64
	for end < len(s.decoded.spanIDs) && end-s.row < maxRows {
		rowSize := s.rowBytes(end, columns)
		if end > s.row && size+rowSize > maxBytes {
			break
		}
		size += rowSize
		end++
	}
	if err := query.Charge(s.ctx, size); err != nil {
		return nil, fmt.Errorf("a batch of %d bytes of trace %s: %w", size, s.opts.TraceID, err)
	}
	batch := &model.TraceSpanBatch{
		Charge:  query.HoldCharge(s.ctx, size),
		SpanIDs: make([]string, 0, end-s.row),
		Columns: make([][]*modelv1.TagValue, len(columns)),
	}
	// The stream owns the batch until it is returned, so a panic while it is filled leaves its charge to Close.
	s.pending = batch
	if !s.opts.ExcludeSpan {
		batch.Spans = make([][]byte, 0, end-s.row)
	}
	for c := range columns {
		batch.Columns[c] = make([]*modelv1.TagValue, 0, end-s.row)
	}
	for row := s.row; row < end; row++ {
		batch.SpanIDs = append(batch.SpanIDs, strings.Clone(s.decoded.spanIDs[row]))
		if !s.opts.ExcludeSpan {
			batch.Spans = append(batch.Spans, bytes.Clone(s.decoded.spans[row]))
		}
		for c, blockTag := range columns {
			value := pbv1.NullTagValue
			if blockTag != nil && row < len(blockTag.values) {
				value = mustDecodeTagValue(blockTag.valueType, blockTag.values[row])
			}
			batch.Columns[c] = append(batch.Columns[c], value)
		}
	}
	s.row = end
	s.pending = nil
	return batch, nil
}

// columnTags maps each projected tag to its tag in the decoded block, nil when the block has none.
func (s *spanStream) columnTags() []*tag {
	columns := make([]*tag, len(s.opts.Tags))
	for i, name := range s.opts.Tags {
		columns[i] = findBlockTag(s.decoded.tags, name, s.schemaTags)
	}
	return columns
}

func (s *spanStream) rowBytes(row int, columns []*tag) uint64 {
	size := uint64(len(s.decoded.spanIDs[row])) + spanRowOverhead
	if !s.opts.ExcludeSpan {
		size += uint64(len(s.decoded.spans[row]))
	}
	for _, blockTag := range columns {
		size += spanCellOverhead
		if blockTag != nil && row < len(blockTag.values) {
			size += cellBytes(blockTag.valueType, blockTag.values[row])
		}
	}
	return size
}

// cellBytes prices the memory a stored tag value takes once it is converted into a batch cell. Array values expand: each
// element becomes a Go value of its own.
func cellBytes(valueType pbv1.ValueType, value []byte) uint64 {
	size := uint64(len(value))
	switch valueType {
	case pbv1.ValueTypeStrArr:
		// Every element ends with a delimiter. The values are copied once more when an escape needs undoing.
		size += uint64(bytes.Count(value, []byte{encoding.EntityDelimiter})) * spanElementBytes
		if bytes.IndexByte(value, encoding.Escape) >= 0 {
			size += uint64(len(value))
		}
	case pbv1.ValueTypeInt64Arr:
		size += uint64(len(value)/8) * spanElementBytes
	case pbv1.ValueTypeUnknown, pbv1.ValueTypeStr, pbv1.ValueTypeInt64, pbv1.ValueTypeFloat64, pbv1.ValueTypeBinaryData, pbv1.ValueTypeTimestamp:
	}
	return size
}

// finishBlock gives up the decoded block and its cursor, and returns the decode unit to the lease.
func (s *spanStream) finishBlock() {
	// The row arrays stay allocated, so their share of the unit stays charged.
	if s.unitArrays > 0 {
		if s.unit.Draw(s.ctx, s.unitArrays) == nil {
			s.retained = s.retained.Join(query.HoldCharge(s.ctx, s.unitArrays))
		}
		s.unitArrays = 0
	}
	if s.decoded != nil {
		// The reset only truncates the span IDs, which would keep their strings alive after the unit is refunded.
		clear(s.decoded.spanIDs[:cap(s.decoded.spanIDs)])
		s.decoded.reset()
	}
	if s.cursor != nil {
		releaseBlockCursor(s.cursor)
		s.cursor = nil
	}
	s.unit.Release()
	s.unit = nil
	s.row = 0
}

// dropDecoded gives up the decoded block after a failed decode. The row arrays the decode allocated are paid for by the decode
// unit, which finishBlock refunds, so they must not outlive it; what s.retained holds stays charged until Close.
func (s *spanStream) dropDecoded() {
	s.finishBlock()
	s.decoded = nil
}

// Close implements model.TraceSpanStream.
func (s *spanStream) Close() {
	if s.closed {
		return
	}
	s.closed = true
	s.pending.Release()
	s.pending = nil
	s.finishBlock()
	if s.decoded != nil {
		s.decoded = nil
	}
	if s.tstIter != nil {
		releaseTstIter(s.tstIter)
		s.tstIter = nil
	}
	if s.bma != nil {
		releaseBlockMetadataArray(s.bma)
		s.bma = nil
	}
	s.retained.Release()
	s.retained = nil
	// The base charge pays for the schema tag types, which a caller that keeps the closed stream must not keep alive.
	s.schemaTags = nil
	s.base.Release()
	s.base = nil
	if s.primary != nil {
		s.primary.release()
		s.primary = nil
	}
	for _, snap := range s.snapshots {
		snap.decRef()
	}
	s.snapshots = nil
	for i := range s.segments {
		s.segments[i].DecRef()
	}
	s.segments = nil
	if s.cancel != nil {
		s.cancel()
	}
}

// primaryBlockBudget reserves the buffers of the primary blocks a span stream reads before they are allocated. The parts
// are read one after the other and hand their buffers on, and a buffer keeps its capacity, so what is held is the high-water
// mark of what the reads need: the retained buffers stay charged for as long as they are allocated.
type primaryBlockBudget struct {
	ctx  context.Context
	held *query.HeldCharge
	// entries is the charge of the block metadata unmarshaled from the primary blocks, at its high-water mark.
	entries *query.HeldCharge
	// lastPart is the part of the primary block before, and lastEntries what its block metadata takes. The metadata is alive
	// while that of the next primary block of the same part is built; the walk drops it when it moves to another part.
	lastPart    *partIter
	lastEntries uint64
}

// release gives the charges back.
func (b *primaryBlockBudget) release() {
	b.held.Release()
	b.entries.Release()
}

// unmarshal reserves the block metadata of the traces pi looks for before it is unmarshaled from the primary block. An entry
// has a map entry for every tag block it lists, and for every tag of the part, which is far more than its serialized size. One
// more entry is reserved for the copy that the cursor of a decode takes.
func (b *primaryBlockBudget) unmarshal(pi *partIter) error {
	matched, maxTags, err := countBlockMetadata(pi.primaryBuf, pi.tids)
	if err != nil {
		return err
	}
	need := uint64(matched+1) * (blockMetadataBytes + max(uint64(len(pi.p.tagType)), maxTags)*blockMetadataTagBytes)
	if b.lastPart != pi {
		b.lastPart, b.lastEntries = pi, 0
	}
	target, have := b.lastEntries+need, b.entries.Size()
	b.lastEntries = need
	if target <= have {
		return nil
	}
	if err = query.Charge(b.ctx, target-have); err != nil {
		return fmt.Errorf("reserve the metadata of %d blocks, %d bytes in all: %w", matched, target, err)
	}
	b.entries = b.entries.Join(query.HoldCharge(b.ctx, target-have))
	return nil
}

// ensure raises the held charge to at least target bytes.
func (b *primaryBlockBudget) ensure(target uint64) error {
	have := b.held.Size()
	if target <= have {
		return nil
	}
	if err := query.Charge(b.ctx, target-have); err != nil {
		return fmt.Errorf("reserve the buffers of a primary block, %d bytes in all: %w", target, err)
	}
	b.held = b.held.Join(query.HoldCharge(b.ctx, target-have))
	return nil
}

// grown returns the capacity a buffer of capacity have gets when it is resized for need bytes.
func grown(have int, need uint64) uint64 {
	if need <= uint64(have) {
		return uint64(have)
	}
	return 1 << bits.Len64(need-1)
}

// begin reserves the compressed buffer of the next primary block, on top of the buffers pi retains. It comes before the read
// of the block, which a canceled query does not start.
func (b *primaryBlockBudget) begin(pi *partIter, compressed uint64) error {
	if err := b.ctx.Err(); err != nil {
		return err
	}
	return b.ensure(grown(cap(pi.compressedPrimaryBuf), compressed) + uint64(cap(pi.primaryBuf)))
}

// decompress reserves the decoded primary block before decompressing it. A frame that declares no size is decoded into a
// buffer of a guessed size, which is doubled until the block fits; each buffer is reserved before it is allocated, so that
// readers sharing a lease cannot spend the same credit.
func (b *primaryBlockBudget) decompress(pi *partIter) ([]byte, error) {
	src := pi.compressedPrimaryBuf
	size, declared, err := zstd.FrameContentSize(src)
	if err != nil {
		return nil, err
	}
	if declared {
		if reserveErr := b.ensure(uint64(cap(src)) + grown(cap(pi.primaryBuf), size) + size); reserveErr != nil {
			return nil, reserveErr
		}
		// The frame declares only its own size, so the output is bounded by what was reserved, for every frame of the block.
		dst := pi.primaryBuf[:0]
		if uint64(cap(dst)) < size {
			dst = make([]byte, 0, grown(cap(dst), size))
		}
		decoded, decodeErr := zstd.DecompressCapped(dst, src)
		if errors.Is(decodeErr, zstd.ErrDecompressionLimit) {
			return nil, fmt.Errorf("a primary block is larger than it declares: %w", vectorized.ErrMemoryBudgetExceeded)
		}
		return decoded, decodeErr
	}
	dst := pi.primaryBuf[:0]
	for need := uint64(undeclaredPrimaryBytes); ; need = 2 * uint64(cap(dst)) {
		if uint64(cap(dst)) < need {
			capacity := grown(cap(dst), need)
			// The buffer of the block before is still held while this one is allocated.
			if reserveErr := b.ensure(uint64(cap(src)) + uint64(cap(pi.primaryBuf)) + capacity); reserveErr != nil {
				if b.ctx.Err() != nil {
					return nil, reserveErr
				}
				return nil, fmt.Errorf("a primary block expands beyond what the query may hold: %w: %w", vectorized.ErrMemoryBudgetExceeded, reserveErr)
			}
			dst = make([]byte, 0, capacity)
		}
		decoded, decodeErr := zstd.DecompressCapped(dst, src)
		if !errors.Is(decodeErr, zstd.ErrDecompressionLimit) {
			return decoded, decodeErr
		}
		if cap(dst) > math.MaxInt32/2 {
			return nil, fmt.Errorf("a primary block expands beyond what can be held: %w", vectorized.ErrMemoryBudgetExceeded)
		}
	}
}
