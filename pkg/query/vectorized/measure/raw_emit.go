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

	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/tracelabels"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized/measure/frame"
)

// FrameEmitter is the data-node wire-emit contract under flag-on:
// any MIterator that participates in a TopicInternalMeasureQuery
// response must encapsulate its own drain + encode strategy via this
// method, so the processor.go Rev can dispatch uniformly without
// case-by-case knowledge of each wrapper.
//
// Implementations:
//
//   - VectorizedMIterator: drains the underlying vec Pipeline directly
//     via DrainPipelineToFrame — the throughput-optimal path that
//     never materializes proto datapoints.
//   - emptyMIterator: returns a nil body (matches the codec layer's
//     RawFrameCodec carve-out for empty distributed results).
//   - hiddenTagsMIterator: drains via Next / Current (which already
//     strips hidden criteria tags from the egress datapoints), then
//     reverse-serializes the surviving rows into a passthrough
//     RecordBatch through SerializeDataPointsToFrame.
//   - sortedMIterator: drains via Next / Current (which already
//     applies cross-group merge + version dedup), then reverse-
//     serializes through SerializeDataPointsToFrame.
//
// The reverse-serialize path is less efficient than draining a vec
// Pipeline (one allocation per cell during passthrough rebuild) but
// keeps the wrapper's row-side semantics — hidden-tag strip, sort,
// dedup — as the single source of truth on the wire.
type FrameEmitter interface {
	EmitFrame(ctx context.Context) ([]byte, error)
}

// DrainPipelineToFrame consumes a vec pipeline and emits one columnar frame.
// Native scalar batches are encoded as they arrive, releasing borrowed scan
// storage before the next pull. Their wire buffers are joined into one response
// without materializing coalescing columns. A single native batch needs no join.
// Schemas requiring passthrough or array conversion use the coalescing fallback.
//
// schema is the propagated terminal-operator output schema (typically
// the same as the egress pool's). It MUST match each emitted batch — a
// mismatch is a planner bug, not a data error, so this function will
// fail loud on a per-batch shape check instead of silently coercing.
//
// The unary codec contract carries one body per response (api/data/codec.go), so
// encoded chunks and the final frame still require memory proportional to input.
//
// The caller retains responsibility for closing the pipeline.
func DrainPipelineToFrame(ctx context.Context, p *vectorized.Pipeline, schema *vectorized.BatchSchema) ([]byte, error) {
	return drainPipelineToFrame(ctx, p, schema, func(release func()) { release() })
}

func drainPipelineToFrame(ctx context.Context, p *vectorized.Pipeline, schema *vectorized.BatchSchema, retain func(func())) (body []byte, retErr error) {
	// A nil pipeline is the canonical empty-result signal — emptyMIterator
	// returns nil from Pipeline() so the data-node Rev can short-circuit
	// to an empty raw frame body. The codec layer's RawFrameCodec treats
	// a nil/empty body as a legitimate empty distributed result (the
	// magic-byte guard is skipped on decode), so returning nil here is
	// what the wire contract expects.
	if p == nil {
		return nil, nil
	}
	if schema == nil {
		return nil, fmt.Errorf("DrainPipelineToFrame: nil schema")
	}
	if !needsFrameConversion(schema) {
		return drainNativePipelineToFrame(ctx, p, schema, retain)
	}
	var reserved int64
	defer func() {
		if reserved == 0 {
			return
		}
		release := func() { p.Tracker().Release(reserved) }
		if retErr != nil {
			release()
			return
		}
		retain(query.RegisterTransportRelease(ctx, release))
	}()
	if tracker := p.Tracker(); tracker != nil {
		if int64(len(schema.Columns)) > (math.MaxInt64-1024)/512 {
			return nil, vectorized.ErrMemoryBudgetExceeded
		}
		base := 1024 + int64(len(schema.Columns))*512
		if budgetErr := ctx.Err(); budgetErr != nil {
			return nil, budgetErr
		}
		if budgetErr := tracker.Reserve(base); budgetErr != nil {
			return nil, budgetErr
		}
		reserved = base
	}
	out := vectorized.NewRecordBatch(schema, 0)
	// Coalesced cells borrow source storage until conversion and final encoding.
	defer out.ReleaseOwners()
	for {
		b, pullErr := p.Next(ctx)
		if pullErr != nil {
			return nil, fmt.Errorf("DrainPipelineToFrame: pipeline next: %w", pullErr)
		}
		if b == nil {
			break
		}
		if !schemasEqual(schema, b.Schema) {
			b.ReleaseOwners()
			return nil, fmt.Errorf("DrainPipelineToFrame: batch schema mismatch (planner bug)")
		}
		amount, budgetErr := reserveFrameEgressBatch(ctx, p.Tracker(), b)
		if budgetErr != nil {
			b.ReleaseOwners()
			return nil, budgetErr
		}
		reserved += amount
		appendErr := appendActive(out, b)
		b.Owners.TransferTo(&out.Owners)
		if appendErr != nil {
			return nil, fmt.Errorf("DrainPipelineToFrame: %w", appendErr)
		}
	}
	// Decode any TagValue / FieldValue passthrough columns into their
	// typed equivalents before frame.Encode. Storage's vec adapter emits
	// passthrough columns (TypedColumn[*modelv1.TagValue / *FieldValue])
	// as the in-process fast path — egress consumers reuse the original
	// proto pointer with zero allocation. For the cluster wire, however,
	// the frame format only carries int64/float64/string/bytes; passing a
	// passthrough column directly to frame.Encode fails with
	// ErrUnsupportedColumnType. The conversion picks the smallest-typed
	// wire encoding by inspecting each oneof variant, which is also the
	// most efficient choice: typed wire ≪ proto bytes per cell, both in
	// size (no field-tag overhead per row) and CPU (no proto.Marshal per
	// cell). The receive side's serializeBatchToProto already handles
	// typed columns; the typed-cell → TagValue/FieldValue reconstruction
	// happens at the row-egress (one allocation per surviving row, vs the
	// scan-time decode the storage avoided via passthrough — but the
	// trade is favorable when the wire crossing in between would
	// otherwise dominate).
	converted, convErr := convertPassthroughForFrame(out)
	if convErr != nil {
		return nil, fmt.Errorf("DrainPipelineToFrame: %w", convErr)
	}
	return encodeDrainedFrame(ctx, converted)
}

// drainNativePipelineToFrame copies each lent batch directly into its wire buffers,
// releasing storage before the next pull. Concatenation copies these buffers into
// the single unary response without rebuilding growable coalescing columns.
func drainNativePipelineToFrame(
	ctx context.Context, p *vectorized.Pipeline, schema *vectorized.BatchSchema, retain func(func()),
) (body []byte, retErr error) {
	tracker := p.Tracker()
	var reserved int64
	var encodeSpan *query.Span
	rows := 0
	defer func() {
		if encodeSpan == nil {
			return
		}
		if retErr != nil {
			encodeSpan.Error(retErr)
		} else {
			encodeSpan.Tagf(tracelabels.TagRowsOut, "%d", rows)
			encodeSpan.Tagf(tracelabels.TagBatchesOut, "%d", 1)
			encodeSpan.Tagf(tracelabels.TagBytesOut, "%d", len(body))
			encodeSpan.Tagf(tracelabels.TagSchemaCols, "%d", len(schema.Columns))
		}
		encodeSpan.Stop()
	}()
	startEncoding := func() {
		if encodeSpan == nil {
			if tracer := query.GetTracer(ctx); tracer != nil {
				encodeSpan, _ = tracer.StartSpan(ctx, "frame-encode")
			}
		}
	}
	reserve := func(amount int64) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if tracker == nil {
			return nil
		}
		if err := tracker.Reserve(amount); err != nil {
			return err
		}
		reserved += amount
		return nil
	}
	defer func() {
		if reserved == 0 {
			return
		}
		release := func() { tracker.Release(reserved) }
		if retErr != nil {
			release()
		} else {
			retain(query.RegisterTransportRelease(ctx, release))
		}
	}()
	if int64(len(schema.Columns)) > (math.MaxInt64-1024)/512 {
		return nil, vectorized.ErrMemoryBudgetExceeded
	}
	metadata := 1024 + int64(len(schema.Columns))*512
	for _, def := range schema.Columns {
		names := uint64(len(def.Name)) + uint64(len(def.TagFamily))
		if names > uint64(math.MaxInt64-metadata)/2 {
			return nil, vectorized.ErrMemoryBudgetExceeded
		}
		metadata += int64(names * 2)
	}
	var frames [][]byte
	for {
		batch, err := p.Next(ctx)
		if err != nil {
			return nil, fmt.Errorf("DrainPipelineToFrame: pipeline next: %w", err)
		}
		if batch == nil {
			break
		}
		if !schemasEqual(schema, batch.Schema) {
			batch.ReleaseOwners()
			return nil, fmt.Errorf("DrainPipelineToFrame: batch schema mismatch (planner bug)")
		}
		// Per-frame metadata covers encoder plans, concatenation buffer views,
		// copied schema text and slice growth before any of them are allocated.
		inputBytes := vectorized.EstimatedRetainedBytes(batch)
		if inputBytes > math.MaxInt64-uint64(metadata) {
			batch.ReleaseOwners()
			return nil, vectorized.ErrMemoryBudgetExceeded
		}
		if err = reserve(metadata + int64(inputBytes)); err != nil {
			batch.ReleaseOwners()
			return nil, err
		}
		rows += batch.ActiveLen()
		startEncoding()
		encoded, encodeErr := frame.EncodeWithReservation(batch, func(size int) error { return reserve(int64(size)) })
		batch.ReleaseOwners()
		if tracker != nil {
			tracker.Release(int64(inputBytes))
			reserved -= int64(inputBytes)
		}
		if encodeErr != nil {
			return nil, encodeErr
		}
		frames = append(frames, encoded)
	}
	if len(frames) == 0 {
		if err := reserve(metadata); err != nil {
			return nil, err
		}
		startEncoding()
		return frame.EncodeWithReservation(vectorized.NewRecordBatch(schema, 0), func(size int) error { return reserve(2 * int64(size)) })
	}
	if len(frames) == 1 {
		if err := reserve(int64(cap(frames[0]))); err != nil {
			return nil, err
		}
		return frames[0], nil
	}
	return frame.Concat(frames, func(size int) error { return reserve(2 * int64(size)) })
}

func reserveFrameEgressBatch(ctx context.Context, tracker *vectorized.MemoryTracker, batch *vectorized.RecordBatch) (int64, error) {
	if tracker == nil {
		return 0, nil
	}
	amount, err := frameEgressReservationBytes(batch)
	if err != nil {
		return 0, err
	}
	if err = ctx.Err(); err != nil {
		return 0, err
	}
	if err = tracker.Reserve(amount); err != nil {
		return 0, err
	}
	return amount, nil
}

// frameEgressReservationBytes bounds coalescing growth, typed conversion, frame
// buffers and transport serialization copies before any egress allocation.
func frameEgressReservationBytes(batch *vectorized.RecordBatch) (int64, error) {
	amount, err := serializationReservationBytes(batch)
	if err != nil || amount > math.MaxInt64/2 {
		return 0, vectorized.ErrMemoryBudgetExceeded
	}
	amount *= 2
	for idx, col := range batch.Columns {
		def := batch.Schema.Columns[idx]
		metadata := uint64(len(def.Name)) + uint64(len(def.TagFamily))
		if constant, ok := col.(*vectorized.ConstColumn); ok && !constant.IsNullValue() {
			payload := uint64(len(constant.Str())) + uint64(len(constant.Bytes()))
			if payload > math.MaxInt64/8/uint64(max(batch.ActiveLen(), 1)) {
				return 0, vectorized.ErrMemoryBudgetExceeded
			}
			metadata += payload * uint64(batch.ActiveLen())
		}
		if metadata > uint64(math.MaxInt64-amount)/8 {
			return 0, vectorized.ErrMemoryBudgetExceeded
		}
		amount += int64(metadata * 8)
	}
	return amount, nil
}

// encodeDrainedFrame encodes the drained batch as a columnar frame, under a frame-encode
// span when the query is traced.
func encodeDrainedFrame(ctx context.Context, converted *vectorized.RecordBatch) ([]byte, error) {
	tracer := query.GetTracer(ctx)
	if tracer == nil {
		return frame.Encode(converted)
	}
	span, _ := tracer.StartSpan(ctx, "frame-encode")
	encoded, encodeErr := frame.Encode(converted)
	if encodeErr != nil {
		span.Error(encodeErr)
		span.Stop()
		return nil, encodeErr
	}
	span.Tagf(tracelabels.TagRowsOut, "%d", converted.ActiveLen())
	span.Tagf(tracelabels.TagBatchesOut, "%d", 1)
	span.Tagf(tracelabels.TagBytesOut, "%d", len(encoded))
	if converted.Schema != nil {
		span.Tagf(tracelabels.TagSchemaCols, "%d", len(converted.Schema.Columns))
	}
	span.Stop()
	return encoded, nil
}

// SerializeDataPointsToFrame is the fallback wire-emit path for iterator
// wrappers (hiddenTagsMIterator, sortedMIterator) whose internal sort /
// strip / cross-group merge logic operates on []*InternalDataPoint
// rather than on a vec Pipeline. The wrapper drains itself via the
// row-side Next / Current API (so its existing strip / merge / dedup
// logic still runs); the resulting rows are reverse-serialized into a
// passthrough RecordBatch, convertPassthroughForFrame decodes the
// passthrough columns to typed wire columns, and frame.Encode produces
// the body.
//
// This path is less efficient than the vec native pipeline drain — it
// allocates a *modelv1.TagValue / *FieldValue per cell during reverse-
// serialize — but it keeps the wrapper's egress semantics intact end-
// to-end on the wire (hidden tags stripped, cross-group order honored,
// version dedup applied) without re-implementing each one in columnar
// form.
//
// idps in the empty/zero case yields a nil body, matching the codec
// layer's RawFrameCodec carve-out for empty distributed results.
func SerializeDataPointsToFrame(idps []*measurev1.InternalDataPoint) ([]byte, error) {
	if len(idps) == 0 {
		return nil, nil
	}
	b, batchErr := buildPassthroughBatchFromDataPoints(idps)
	if batchErr != nil {
		return nil, fmt.Errorf("SerializeDataPointsToFrame: %w", batchErr)
	}
	// Deliberately skip convertPassthroughForFrame: this path is the
	// wrapper-iterator drain (sortedMIterator, hiddenTagsMIterator) where
	// cross-group rows can carry the same logical tag/field with divergent
	// oneof variants. Typed wire columns can't represent mixed variants;
	// frame.Encode now carries ColumnTypeTagValue / ColumnTypeFieldValue
	// natively as proto-bytes per cell so the round trip
	// is intact. The vec-native DrainPipelineToFrame path keeps the
	// typed-conversion fast path for AggModeMap output where columns are
	// uniform.
	return frame.Encode(b)
}

// buildPassthroughBatchFromDataPoints walks idps to derive a unified
// schema (the first non-empty row defines the column layout) and emits
// a RecordBatch with passthrough TagValue / FieldValue columns plus
// timestamp / version / sid / shard_id native columns. The passthrough
// columns are then handed to convertPassthroughForFrame to pick wire
// types from each cell's oneof variant — matching the storage adapter's
// passthrough emit shape so the rest of the wire pipeline is identical
// to a fresh vec scan.
func buildPassthroughBatchFromDataPoints(idps []*measurev1.InternalDataPoint) (*vectorized.RecordBatch, error) {
	var sample *measurev1.DataPoint
	for _, idp := range idps {
		if idp == nil {
			continue
		}
		dp := idp.GetDataPoint()
		if dp != nil {
			sample = dp
			break
		}
	}
	if sample == nil {
		return nil, fmt.Errorf("buildPassthroughBatchFromDataPoints: no non-nil datapoint to derive schema from")
	}
	defs := []vectorized.ColumnDef{
		{Role: vectorized.RoleShardID, Name: shardIDOutputName, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleTimestamp, Name: "_timestamp", Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleVersion, Name: "_version", Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleSeriesID, Name: "_sid", Type: vectorized.ColumnTypeInt64},
	}
	type tagSlot struct{ family, name string }
	tagOrder := make([]tagSlot, 0)
	for _, fam := range sample.GetTagFamilies() {
		for _, tag := range fam.GetTags() {
			tagOrder = append(tagOrder, tagSlot{family: fam.GetName(), name: tag.GetKey()})
			defs = append(defs, vectorized.ColumnDef{
				Role:      vectorized.RoleTag,
				TagFamily: fam.GetName(),
				Name:      tag.GetKey(),
				Type:      vectorized.ColumnTypeTagValue,
			})
		}
	}
	fieldOrder := make([]string, 0)
	for _, f := range sample.GetFields() {
		fieldOrder = append(fieldOrder, f.GetName())
		defs = append(defs, vectorized.ColumnDef{
			Role: vectorized.RoleField,
			Name: f.GetName(),
			Type: vectorized.ColumnTypeFieldValue,
		})
	}
	schema := vectorized.NewBatchSchema(defs)
	b := vectorized.NewRecordBatch(schema, len(idps))
	shardCol := b.Columns[0].(*vectorized.TypedColumn[int64])
	tsCol := b.Columns[1].(*vectorized.TypedColumn[int64])
	verCol := b.Columns[2].(*vectorized.TypedColumn[int64])
	sidCol := b.Columns[3].(*vectorized.TypedColumn[int64])
	tagColStart := 4
	fieldColStart := tagColStart + len(tagOrder)
	for _, idp := range idps {
		dp := idp.GetDataPoint()
		if dp == nil {
			shardCol.AppendNull()
			tsCol.AppendNull()
			verCol.AppendNull()
			sidCol.AppendNull()
			for i := range tagOrder {
				b.Columns[tagColStart+i].(*vectorized.TypedColumn[*modelv1.TagValue]).Append(nil)
			}
			for i := range fieldOrder {
				b.Columns[fieldColStart+i].(*vectorized.TypedColumn[*modelv1.FieldValue]).Append(nil)
			}
			continue
		}
		shardCol.Append(int64(idp.GetShardId()))
		if dp.GetTimestamp() != nil {
			tsCol.Append(dp.GetTimestamp().AsTime().UnixNano())
		} else {
			tsCol.AppendNull()
		}
		verCol.Append(dp.GetVersion())
		sidCol.Append(int64(dp.GetSid()))
		tagLookup := make(map[string]*modelv1.TagValue, len(tagOrder))
		for _, fam := range dp.GetTagFamilies() {
			for _, tag := range fam.GetTags() {
				tagLookup[fam.GetName()+"\x00"+tag.GetKey()] = tag.GetValue()
			}
		}
		for i, slot := range tagOrder {
			b.Columns[tagColStart+i].(*vectorized.TypedColumn[*modelv1.TagValue]).Append(
				tagLookup[slot.family+"\x00"+slot.name],
			)
		}
		fieldLookup := make(map[string]*modelv1.FieldValue, len(fieldOrder))
		for _, f := range dp.GetFields() {
			fieldLookup[f.GetName()] = f.GetValue()
		}
		for i, name := range fieldOrder {
			b.Columns[fieldColStart+i].(*vectorized.TypedColumn[*modelv1.FieldValue]).Append(
				fieldLookup[name],
			)
		}
	}
	b.Len = len(idps)
	return b, nil
}

// convertPassthroughForFrame returns a RecordBatch in which every
// TagValue / FieldValue passthrough column has been decoded to its typed
// equivalent. Other column types (RoleShardID/timestamp/version/seriesID
// or already-typed tag/field columns produced by GroupBy + Agg paths)
// pass through unchanged. The fast path returns the input unchanged when
// the schema has no passthrough columns at all — agg/GroupBy queries
// typically allocate native typed columns for the keys + reduce outputs
// so this is a no-op.
//
// Wire-type selection is variant-driven: the first non-null cell decides
// what typed column to materialize (a Str variant ⇒ string column, Int ⇒
// int64, BinaryData ⇒ bytes). All-null columns default to bytes — the
// receiver's reconstruction uses the validity bitmap, not the data, so
// the chosen wire type is irrelevant for purely-null columns and bytes
// has the smallest empty-cell encoding (uvarint(0)).
//
// IntArray / StrArray variants of TagValue are NOT yet representable by
// frame.Encode (the format lacks array column types); the helper returns
// a typed error so the caller can surface it as a hard failure rather
// than silently mis-encoding. Adding native array column types to the
// frame format is the natural follow-up; until then, scans that materialize
// array-typed tags on the cluster wire are unsupported.
func convertPassthroughForFrame(b *vectorized.RecordBatch) (*vectorized.RecordBatch, error) {
	return convertForFrame(b, true)
}

// convertForFrame is convertPassthroughForFrame with the narrowing of passthrough columns optional. A stream of
// frames must not narrow: the wire type of a column would follow the cells of each frame (an all-null frame stays
// passthrough, the next one narrows to string), and the receiver needs one layout for the whole stream.
func convertForFrame(b *vectorized.RecordBatch, narrow bool) (*vectorized.RecordBatch, error) {
	if !needsFrameConversion(b.Schema) {
		return b, nil
	}
	newDefs := make([]vectorized.ColumnDef, 0, len(b.Schema.Columns))
	newCols := make([]vectorized.Column, 0, len(b.Schema.Columns))
	for i, def := range b.Schema.Columns {
		col := b.Columns[i]
		switch def.Type {
		case vectorized.ColumnTypeTagValue:
			if !narrow {
				newDefs = append(newDefs, def)
				newCols = append(newCols, col)
				continue
			}
			newDef, newCol, err := convertTagValueColumn(def, col, b.Len)
			if err != nil {
				return nil, fmt.Errorf("column %d (%q): %w", i, def.Name, err)
			}
			newDefs = append(newDefs, newDef)
			newCols = append(newCols, newCol)
		case vectorized.ColumnTypeFieldValue:
			if !narrow {
				newDefs = append(newDefs, def)
				newCols = append(newCols, col)
				continue
			}
			newDef, newCol, err := convertFieldValueColumn(def, col, b.Len)
			if err != nil {
				return nil, fmt.Errorf("column %d (%q): %w", i, def.Name, err)
			}
			newDefs = append(newDefs, newDef)
			newCols = append(newCols, newCol)
		case vectorized.ColumnTypeInt64Array, vectorized.ColumnTypeStrArray:
			newDef, newCol, err := convertArrayColumn(def, col, b.Len)
			if err != nil {
				return nil, fmt.Errorf("column %d (%q): %w", i, def.Name, err)
			}
			newDefs = append(newDefs, newDef)
			newCols = append(newCols, newCol)
		default:
			newDefs = append(newDefs, def)
			newCols = append(newCols, col)
		}
	}
	return &vectorized.RecordBatch{
		Schema:  vectorized.NewBatchSchema(newDefs),
		Columns: newCols,
		Len:     b.Len,
	}, nil
}

// needsFrameConversion reports whether any column declares a type that
// frame.Encode cannot consume directly: the proto passthrough types (decoded
// to typed wire columns) and the native array types (the frame format has no
// array column, so they travel as proto-bytes TagValue cells).
func needsFrameConversion(s *vectorized.BatchSchema) bool {
	for _, def := range s.Columns {
		switch def.Type {
		case vectorized.ColumnTypeTagValue, vectorized.ColumnTypeFieldValue,
			vectorized.ColumnTypeInt64Array, vectorized.ColumnTypeStrArray:
			return true
		default:
		}
	}
	return false
}

// convertArrayColumn wraps a native int64[] / string[] tag column into a
// TagValue passthrough column, which frame.Encode carries as proto bytes per
// cell. The wrappers alias the column's slices; that is safe because the
// caller encodes the frame before the batch's owners are released. A null
// cell becomes the pbv1.NullTagValue singleton so the wire bytes match what a
// passthrough decode of an absent cell produced.
func convertArrayColumn(def vectorized.ColumnDef, col vectorized.Column, n int) (vectorized.ColumnDef, vectorized.Column, error) {
	out := vectorized.NewTagValueColumn(n)
	switch c := col.(type) {
	case *vectorized.TypedColumn[[]int64]:
		for i := range n {
			if c.IsNull(i) {
				out.Append(pbv1NullTagValueRef)
				continue
			}
			out.Append(&modelv1.TagValue{Value: &modelv1.TagValue_IntArray{IntArray: &modelv1.IntArray{Value: c.Data()[i]}}})
		}
	case *vectorized.TypedColumn[[]string]:
		for i := range n {
			if c.IsNull(i) {
				out.Append(pbv1NullTagValueRef)
				continue
			}
			out.Append(&modelv1.TagValue{Value: &modelv1.TagValue_StrArray{StrArray: &modelv1.StrArray{Value: c.Data()[i]}}})
		}
	default:
		return vectorized.ColumnDef{}, nil, fmt.Errorf("declared array column but column is %T", col)
	}
	return vectorized.ColumnDef{
		Role:      def.Role,
		TagFamily: def.TagFamily,
		Name:      def.Name,
		Type:      vectorized.ColumnTypeTagValue,
	}, out, nil
}

// convertTagValueColumn picks a wire-typed column for a TagValue
// passthrough by inspecting the first non-null cell's oneof variant,
// then converts every cell (null cells retain their validity bit;
// non-null cells write the underlying typed value into the new column).
// When the inferred wire type is ColumnTypeTagValue (all-null column,
// array variant, or — as detected mid-conversion — a mixed-variant
// cell), the function returns the original passthrough column so
// frame.Encode emits it as proto-bytes-per-cell.
func convertTagValueColumn(def vectorized.ColumnDef, col vectorized.Column, n int) (vectorized.ColumnDef, vectorized.Column, error) {
	tc, ok := col.(*vectorized.TypedColumn[*modelv1.TagValue])
	if !ok {
		return vectorized.ColumnDef{}, nil, fmt.Errorf("declared TagValue passthrough but column is %T", col)
	}
	wireType := inferTagValueWireType(tc, n)
	if wireType == vectorized.ColumnTypeTagValue {
		return def, col, nil
	}
	newCol := vectorized.NewColumnForType(wireType, n)
	for i := range n {
		if tc.IsNull(i) {
			newCol.(interface{ AppendNull() }).AppendNull()
			continue
		}
		v := tc.Data()[i]
		if v == nil {
			newCol.(interface{ AppendNull() }).AppendNull()
			continue
		}
		// Each cell's variant must match the column's inferred wireType.
		// Mixed-variant cells (e.g. a cross-group merged iterator where
		// the same tag has divergent variants across groups) fall back
		// to passthrough so frame.Encode emits the column as
		// ColumnTypeTagValue (proto-bytes per cell).
		switch payload := v.GetValue().(type) {
		case *modelv1.TagValue_Str:
			if wireType != vectorized.ColumnTypeString {
				return def, col, nil
			}
			newCol.(*vectorized.TypedColumn[string]).Append(payload.Str.GetValue())
		case *modelv1.TagValue_Int:
			if wireType != vectorized.ColumnTypeInt64 {
				return def, col, nil
			}
			newCol.(*vectorized.TypedColumn[int64]).Append(payload.Int.GetValue())
		case *modelv1.TagValue_BinaryData:
			if wireType != vectorized.ColumnTypeBytes {
				return def, col, nil
			}
			newCol.(*vectorized.TypedColumn[[]byte]).Append(append([]byte(nil), payload.BinaryData...))
		case *modelv1.TagValue_Null:
			newCol.(interface{ AppendNull() }).AppendNull()
		default:
			// Array variants (IntArray / StrArray) or anything else not yet
			// representable as a typed wire column. Fall back to passthrough
			// (proto-bytes wire) which preserves the variant intact.
			return def, col, nil
		}
	}
	return vectorized.ColumnDef{
		Role:      def.Role,
		TagFamily: def.TagFamily,
		Name:      def.Name,
		Type:      wireType,
	}, newCol, nil
}

// inferTagValueWireType walks col looking for the first non-null cell
// whose payload identifies a scalar wire type (Str / Int / BinaryData).
// Returns ColumnTypeTagValue for all-null columns and for array variants
// (IntArray / StrArray) — these go through the proto-bytes-per-cell wire
// (frame ColumnTypeTagValue) which preserves the oneof intact. The
// receive side reconstructs them as TagValue passthrough so
// serializeBatchToProto handles them via the pointer-return fast path.
func inferTagValueWireType(tc *vectorized.TypedColumn[*modelv1.TagValue], n int) vectorized.ColumnType {
	for i := range n {
		if tc.IsNull(i) {
			continue
		}
		v := tc.Data()[i]
		if v == nil {
			continue
		}
		switch v.GetValue().(type) {
		case *modelv1.TagValue_Str:
			return vectorized.ColumnTypeString
		case *modelv1.TagValue_Int:
			return vectorized.ColumnTypeInt64
		case *modelv1.TagValue_BinaryData:
			return vectorized.ColumnTypeBytes
		case *modelv1.TagValue_IntArray, *modelv1.TagValue_StrArray:
			return vectorized.ColumnTypeTagValue
		case *modelv1.TagValue_Null:
			continue
		}
	}
	return vectorized.ColumnTypeTagValue
}

// convertFieldValueColumn is the FieldValue counterpart of
// convertTagValueColumn. Same uniform-typed-wire vs mixed-passthrough
// dispatch: when the column has a uniform Int / Float / Str / BinaryData
// variant the function returns a typed wire column; otherwise (all-null
// or mid-conversion variant mismatch) it returns the original passthrough
// so the frame carries it as proto-bytes per cell.
func convertFieldValueColumn(def vectorized.ColumnDef, col vectorized.Column, n int) (vectorized.ColumnDef, vectorized.Column, error) {
	fc, ok := col.(*vectorized.TypedColumn[*modelv1.FieldValue])
	if !ok {
		return vectorized.ColumnDef{}, nil, fmt.Errorf("declared FieldValue passthrough but column is %T", col)
	}
	wireType := inferFieldValueWireType(fc, n)
	if wireType == vectorized.ColumnTypeFieldValue {
		return def, col, nil
	}
	newCol := vectorized.NewColumnForType(wireType, n)
	for i := range n {
		if fc.IsNull(i) {
			newCol.(interface{ AppendNull() }).AppendNull()
			continue
		}
		v := fc.Data()[i]
		if v == nil {
			newCol.(interface{ AppendNull() }).AppendNull()
			continue
		}
		// Same dispatch as convertTagValueColumn: uniform-variant cells
		// take the typed wire optimization; mixed-variant cells return
		// the original passthrough column so frame.Encode emits it as
		// ColumnTypeFieldValue (proto-bytes per cell).
		switch payload := v.GetValue().(type) {
		case *modelv1.FieldValue_Int:
			if wireType != vectorized.ColumnTypeInt64 {
				return def, col, nil
			}
			newCol.(*vectorized.TypedColumn[int64]).Append(payload.Int.GetValue())
		case *modelv1.FieldValue_Float:
			if wireType != vectorized.ColumnTypeFloat64 {
				return def, col, nil
			}
			newCol.(*vectorized.TypedColumn[float64]).Append(payload.Float.GetValue())
		case *modelv1.FieldValue_Str:
			if wireType != vectorized.ColumnTypeString {
				return def, col, nil
			}
			newCol.(*vectorized.TypedColumn[string]).Append(payload.Str.GetValue())
		case *modelv1.FieldValue_BinaryData:
			if wireType != vectorized.ColumnTypeBytes {
				return def, col, nil
			}
			newCol.(*vectorized.TypedColumn[[]byte]).Append(append([]byte(nil), payload.BinaryData...))
		case *modelv1.FieldValue_Null:
			newCol.(interface{ AppendNull() }).AppendNull()
		default:
			return def, col, nil
		}
	}
	return vectorized.ColumnDef{
		Role:      def.Role,
		TagFamily: def.TagFamily,
		Name:      def.Name,
		Type:      wireType,
	}, newCol, nil
}

// inferFieldValueWireType is the FieldValue counterpart of
// inferTagValueWireType. Returns ColumnTypeFieldValue for an all-null
// column so the caller leaves the passthrough column as-is — frame
// carries it as proto-bytes per cell.
func inferFieldValueWireType(fc *vectorized.TypedColumn[*modelv1.FieldValue], n int) vectorized.ColumnType {
	for i := range n {
		if fc.IsNull(i) {
			continue
		}
		v := fc.Data()[i]
		if v == nil {
			continue
		}
		switch v.GetValue().(type) {
		case *modelv1.FieldValue_Int:
			return vectorized.ColumnTypeInt64
		case *modelv1.FieldValue_Float:
			return vectorized.ColumnTypeFloat64
		case *modelv1.FieldValue_Str:
			return vectorized.ColumnTypeString
		case *modelv1.FieldValue_BinaryData:
			return vectorized.ColumnTypeBytes
		case *modelv1.FieldValue_Null:
			continue
		}
	}
	return vectorized.ColumnTypeFieldValue
}

// appendActive copies every active row of src into dst's columns,
// respecting Selection. Per-column dispatch reuses copyOneValue, which
// already covers every supported TypedColumn instantiation (int64,
// float64, string, []byte, []int64, []string, *TagValue, *FieldValue)
// so this loop stays type-agnostic.
func appendActive(dst, src *vectorized.RecordBatch) error {
	active, activeErr := activeIndices(src)
	if activeErr != nil {
		return activeErr
	}
	for colIdx, srcCol := range src.Columns {
		if constCol, isConst := srcCol.(*vectorized.ConstColumn); isConst {
			// One append per row of the constant; no per-row type dispatch.
			if appendErr := constCol.AppendTo(dst.Columns[colIdx], len(active)); appendErr != nil {
				return appendErr
			}
			continue
		}
		for _, rowIdx := range active {
			copyOneValue(dst.Columns[colIdx], srcCol, int(rowIdx))
		}
	}
	dst.Len += len(active)
	return nil
}

// ReduceFramesToInternalDataPoints is the liaison-side composition for
// distributed agg queries under flag-on: it decodes the per-data-node
// partial frames, runs the (shard, group)-deduped Reduce, optionally
// applies a final Top-N (when topSpec.N > 0), and serializes the
// resulting batches back to []*measurev1.InternalDataPoint so the
// row-side pushedDownAggregatedIterator + downstream MIterator surface
// stay unchanged.
//
// The conversion back to proto is the price of bridging vec output into
// the row-path liaison's existing iterator. Once the row-path
// distributedPlan is replaced by a fully vec-distributed plan (out of
// scope for G9f.5), this round trip drops out.
//
// Empty input (no non-empty frames) returns an empty slice with no
// error — matches the row path's behavior when every data node returned
// an empty distributed result.
func ReduceFramesToInternalDataPoints(
	frames [][]byte,
	keyTagFamily string,
	keyTagNames []string,
	aggSpecs []AggReduceSpec,
	topSpec *ReduceTopSpec,
	batchSize int,
	tracker *vectorized.MemoryTracker,
) ([]*measurev1.InternalDataPoint, error) {
	// This bridge predates time bucketing (see the doc comment above) and
	// has no caller that could ever set a bucketed GroupBy through it, so
	// it is unconditionally not bucketed.
	reduced, _, reduceErr := ReduceRawFrames(frames, keyTagFamily, keyTagNames, false, aggSpecs, batchSize, tracker)
	if reduceErr != nil {
		return nil, reduceErr
	}
	if topSpec != nil && topSpec.N > 0 && len(reduced) > 0 {
		topped, topErr := ApplyTopToReduce(reduced, *topSpec, batchSize)
		if topErr != nil {
			return nil, topErr
		}
		reduced = topped
	}
	var out []*measurev1.InternalDataPoint
	for _, b := range reduced {
		if b == nil || b.Len == 0 {
			continue
		}
		out = serializeBatchToProto(b, out)
	}
	return out, nil
}

// DecodeFramesToInternalDataPoints decodes a sequence of vec raw frame
// bodies and concatenates their active rows into a single
// []*measurev1.InternalDataPoint, ready to feed the row-side
// pushedDownAggregatedIterator (agg path's flatten step).
//
// For the NON-agg distributed merge path use DecodeFramesPerSource
// instead — concatenation here destroys the per-source ordering the
// sortedMIterator's cross-iterator merge + (sid, timestamp) dedup
// depends on, which is what caused replica duplicates to slip past
// the dedup map under flag-on.
//
// nil/empty bodies are skipped — the codec layer's RawFrameCodec carve-out
// returns nil for an empty distributed result and the decoder is below
// that carve-out.
func DecodeFramesToInternalDataPoints(frames [][]byte) ([]*measurev1.InternalDataPoint, error) {
	var out []*measurev1.InternalDataPoint
	for i, body := range frames {
		if len(body) == 0 {
			continue
		}
		b, decodeErr := frame.Decode(body)
		if decodeErr != nil {
			return nil, fmt.Errorf("DecodeFramesToInternalDataPoints: decode frame %d: %w", i, decodeErr)
		}
		out = serializeBatchToProto(b, out)
		// The serializer copies every cell it keeps, so the frame can go.
		b.ReleaseOwners()
	}
	return out, nil
}

// DecodeFramesPerSource decodes a sequence of vec raw frame bodies and
// returns one []*measurev1.InternalDataPoint slice per non-empty frame —
// preserving the per-data-node grouping the row path's sortedMIterator
// + sort.NewItemIter merger needs to dedup replicas. Each data node's
// scan output is internally sort-field ordered; sort.NewItemIter merges
// the per-source streams and loadOneGroup's hashDataPoint map removes
// (sid, timestamp) duplicates within each equal-sortField group.
// Concatenating into a single slice (as DecodeFramesToInternalDataPoints
// does) defeats the dedup because duplicate rows from different sources
// end up in different sortField groups across the flat sequence.
//
// nil / empty frame bodies produce no slice in the output — the codec
// carve-out for empty bodies is honored here too.
func DecodeFramesPerSource(frames [][]byte) ([][]*measurev1.InternalDataPoint, error) {
	out := make([][]*measurev1.InternalDataPoint, 0, len(frames))
	for i, body := range frames {
		if len(body) == 0 {
			continue
		}
		b, decodeErr := frame.Decode(body)
		if decodeErr != nil {
			return nil, fmt.Errorf("DecodeFramesPerSource: decode frame %d: %w", i, decodeErr)
		}
		idps := serializeBatchToProto(b, nil)
		b.ReleaseOwners()
		if len(idps) > 0 {
			out = append(out, idps)
		}
	}
	return out, nil
}

// schemasEqual reports whether two BatchSchemas have the same column
// names, roles, and types in the same order. Used as a defensive
// per-batch shape check inside DrainPipelineToFrame — a planner-level
// shape change mid-pipeline is unrecoverable, so the function fails
// loud rather than silently coerce.
func schemasEqual(a, b *vectorized.BatchSchema) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if len(a.Columns) != len(b.Columns) {
		return false
	}
	for i := range a.Columns {
		ac, bc := a.Columns[i], b.Columns[i]
		if ac.Name != bc.Name || ac.Role != bc.Role || ac.Type != bc.Type {
			return false
		}
	}
	return true
}
