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
	pkgbytes "github.com/apache/skywalking-banyandb/pkg/bytes"
	"github.com/apache/skywalking-banyandb/pkg/compress/zstd"
	"github.com/apache/skywalking-banyandb/pkg/encoding"
	"github.com/apache/skywalking-banyandb/pkg/fs"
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
	// buffers' headers, and the primary-block metadata of each part it walks.
	spanStreamBaseBytes = 16 << 10
	spanStreamPartBytes = 8 << 10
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
		scanTables, extra, err = t.completionTables(tsdb, segments, *opts.TimeRange, collectTables(segments), nil)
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
	pending    *model.TraceSpanBatch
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
	s.schemaTags = make(map[string]pbv1.ValueType)
	for _, tag := range t.schema.GetTags() {
		if vt := pbv1.TagValueSpecToValueType(tag.GetType()); vt != pbv1.ValueTypeUnknown {
			s.schemaTags[tag.GetName()] = vt
		}
	}
	if len(s.snapshots) == 0 {
		return nil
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
	// The metadata the walk retains is reserved before it is allocated.
	reserve := spanStreamBaseBytes + uint64(len(parts))*spanStreamPartBytes
	if err := query.Charge(s.ctx, reserve); err != nil {
		return err
	}
	s.base = query.HoldCharge(s.ctx, reserve)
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
		pi := s.tstIter.piPool[s.tstIter.idx]
		cursor := generateBlockCursor()
		cursor.init(pi.p, pi.curBlock, queryOptions{
			TraceQueryOptions: model.TraceQueryOptions{TagProjection: &model.TagProjection{Names: s.opts.Tags}},
			schemaTagTypes:    s.schemaTags,
		})
		cursor.resolveTagProjection()
		// The stream owns the cursor and the decode unit from here on, so Close releases them even if the read panics.
		s.cursor, s.row = cursor, 0
		if decodeErr := s.decodeBlock(cursor); decodeErr != nil {
			s.dropDecoded()
			return false, decodeErr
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

// decodeBlock decodes the block of cursor into s.decoded. The decode unit is reserved from the query lease first by
// what the block metadata and the projected tag metadata say it needs, and corrected by what was decoded; a unit that does
// not fit fails the stream. The decoder is bound to what the lease has left, so compressed data that expands beyond it fails
// before the expansion is allocated.
func (s *spanStream) decodeBlock(cursor *blockCursor) error {
	names := cursor.bm.tagProjection.Names
	// The tag metadata is read first; it holds the size of the value block of each projected tag.
	metadataBytes := uint64(1)
	for _, name := range names {
		if block, ok := cursor.bm.tags[name]; ok {
			metadataBytes += block.size
		}
	}
	if err := query.Charge(s.ctx, metadataBytes); err != nil {
		return fmt.Errorf("reserve the decode of a block of trace %s: %w", s.opts.TraceID, err)
	}
	s.unit = query.HoldCharge(s.ctx, metadataBytes)
	if s.decoded == nil {
		// The block is not taken from the pool: its row arrays are charged by their capacity, which a pooled block
		// would bring from some earlier query.
		s.decoded = &block{}
	}
	// The arrays the decoded block already keeps are charged by s.retained; only their growth is new.
	estimate := cursor.bm.spans.size + projectedTagValueBytes(cursor) + rowArrayGrowthBytes(s.decoded, cursor.bm.count, len(names))
	if !s.opts.ExcludeSpan {
		estimate += cursor.bm.uncompressedSpanSizeBytes
	}
	if err := query.Charge(s.ctx, estimate); err != nil {
		return fmt.Errorf("reserve the decode of a block of trace %s: %w", s.opts.TraceID, err)
	}
	s.unit = s.unit.Join(query.HoldCharge(s.ctx, estimate))
	if hook := spanBlockReadHook.Load(); hook != nil {
		(*hook)(s.blocks)
	}
	s.blocks++
	// The tag arrays are allocated here, at the capacity the estimate priced, so the decoders, which append one row at a
	// time, fill them without growing them.
	sizeTagArrays(s.decoded, int(cursor.bm.count), len(names))
	if headroom := leaseHeadroom(s.ctx); headroom < math.MaxInt/2 {
		// Half of what is left after the reservations, since the span IDs are copied into strings once they are decoded.
		cursor.tagValuesDecoder.SetMaxBytes(int(max(headroom/2, 1)))
	}
	if err := s.readBlock(cursor); err != nil {
		return err
	}
	if clock := query.ScanClockFrom(s.ctx); clock != nil {
		clock.Progress()
	}
	arrays := retainedArrayBytes(s.decoded)
	growth := arrays - min(arrays, s.retained.Size())
	actual := decodedBlockBytes(s.decoded, s.opts.ExcludeSpan) + growth
	// Draw settles the reservation against what was decoded: it takes the actual size from the reservation, charges
	// what is missing and leaves what is over in the reservation, which Release refunds.
	if err := s.unit.Draw(s.ctx, actual); err != nil {
		return fmt.Errorf("a decoded block of trace %s needs %d bytes: %w", s.opts.TraceID, actual, err)
	}
	s.unit.Release()
	s.unit = query.HoldCharge(s.ctx, actual)
	s.unitArrays = growth
	return nil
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

// rowArrayGrowthBytes is what the row arrays of b grow by when a block of rows rows and tags projected tags is decoded into
// it: the span-ID and body headers of the rows b has no room for, and a new value array of exactly rows entries for every
// projected tag whose array is smaller, which sizeTagArrays allocates.
func rowArrayGrowthBytes(b *block, rows uint64, tags int) uint64 {
	var n uint64
	if kept := uint64(max(len(b.spanIDs), cap(b.spanIDs), cap(b.spans))); rows > kept {
		n += (rows - kept) * (spanIDHeaderBytes + spanBodyHeaderBytes)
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

// sizeTagArrays gives each of the first tags tag arrays of b room for rows values. An array that is too small is replaced
// by one of exactly rows entries; the decode reuses the arrays, since a reset keeps them.
func sizeTagArrays(b *block, rows, tags int) {
	b.resizeTags(tags)
	for i := range b.tags {
		if cap(b.tags[i].values) < rows {
			b.tags[i].values = make([][]byte, 0, rows)
		}
	}
}

// readBlock reads the block into s.decoded. The storage readers panic on what they cannot decode; a decode that the decoder
// bound refuses is a budget failure, and keeps the identity of one.
func (s *spanStream) readBlock(cursor *blockCursor) (err error) {
	defer func() {
		if r := recover(); r != nil {
			if strings.Contains(fmt.Sprint(r), zstd.ErrDecompressionLimit.Error()) {
				err = fmt.Errorf("a block of trace %s expands beyond what the query may hold: %w", s.opts.TraceID, vectorized.ErrMemoryBudgetExceeded)
				return
			}
			panic(r)
		}
	}()
	s.decoded.mustReadFromExcludeSpan(&cursor.tagValuesDecoder, cursor.p, cursor.bm, s.opts.ExcludeSpan)
	return nil
}

// leaseHeadroom returns the bytes the lease of ctx can still take, or MaxInt64 when it has no bound.
func leaseHeadroom(ctx context.Context) uint64 {
	lease, ok := query.BudgetLeaseFromContext(ctx)
	if !ok || lease.Limit() == 0 {
		return math.MaxInt64
	}
	return lease.Limit() - min(lease.Used(), lease.Limit())
}

// projectedTagValueBytes returns the stored size of the value blocks of the projected tags. It reads their tag metadata,
// which holds the sizes the value reads allocate.
func projectedTagValueBytes(cursor *blockCursor) uint64 {
	var total uint64
	for _, name := range cursor.bm.tagProjection.Names {
		block, ok := cursor.bm.tags[name]
		if !ok {
			continue
		}
		buf := bigValuePool.Generate()
		buf.Buf = pkgbytes.ResizeExact(buf.Buf, int(block.size))
		fs.MustReadData(cursor.p.tagMetadata[name], int64(block.offset), buf.Buf)
		tm := generateTagMetadata()
		err := tm.unmarshal(buf.Buf)
		total += tm.size
		releaseTagMetadata(tm)
		bigValuePool.Release(buf)
		if err != nil {
			logger.Panicf("%s: cannot unmarshal tagMetadata: %v", cursor.p.tagMetadata[name].Path(), err)
		}
	}
	return total
}

func decodedBlockBytes(b *block, excludeSpan bool) uint64 {
	var n uint64
	if !excludeSpan {
		for i := range b.spans {
			n += uint64(len(b.spans[i]))
		}
	}
	// A span ID is kept twice, in the decoder's buffer and as a string.
	for _, id := range b.spanIDs {
		n += uint64(len(id))
	}
	return n + spanIDAndTagBytes(b)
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
	s.base.Release()
	s.base = nil
	if s.primary != nil {
		s.primary.held.Release()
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

// begin reserves the compressed buffer of the next primary block, on top of the buffers pi retains.
func (b *primaryBlockBudget) begin(pi *partIter, compressed uint64) error {
	return b.ensure(grown(cap(pi.compressedPrimaryBuf), compressed) + uint64(cap(pi.primaryBuf)))
}

// decompress reserves the decoded primary block, and the block metadata unmarshaled from it, before decompressing it. A
// frame that declares no size is bounded by what the lease has left.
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
		return zstd.Decompress(pi.primaryBuf[:0], src)
	}
	limit := int(min(leaseHeadroom(b.ctx)/2, math.MaxInt32))
	decoded, err := zstd.DecompressBounded(src, limit)
	if errors.Is(err, zstd.ErrDecompressionLimit) {
		return nil, fmt.Errorf("a primary block expands beyond what the query may hold: %w", vectorized.ErrMemoryBudgetExceeded)
	}
	if err != nil {
		return nil, err
	}
	if reserveErr := b.ensure(uint64(cap(src)) + uint64(cap(pi.primaryBuf)) + 2*uint64(len(decoded))); reserveErr != nil {
		return nil, reserveErr
	}
	return append(pi.primaryBuf[:0], decoded...), nil
}
