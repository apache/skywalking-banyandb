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

package data

import (
	"encoding/binary"
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
)

// TraceSpanProtocolVersion is the version of the TopicTraceSpanQuery frames.
const TraceSpanProtocolVersion uint64 = 1

// TraceSpanMaxColumns is the most projected tag columns one stream may carry. It bounds what a decoder allocates for a
// frame that claims columns without carrying rows.
const TraceSpanMaxColumns = 1 << 16

// TraceSpanRecordKind is the kind of one TopicTraceSpanQuery frame.
type TraceSpanRecordKind byte

const (
	// TraceSpanRecordReady opens a stream: it carries the protocol version, the selected trace ID and the projection layout.
	TraceSpanRecordReady TraceSpanRecordKind = 1
	// TraceSpanRecordBatch carries a bounded number of spans of the selected trace.
	TraceSpanRecordBatch TraceSpanRecordKind = 2
	// TraceSpanRecordEndTrace closes the trace. Exactly one is sent, after every batch.
	TraceSpanRecordEndTrace TraceSpanRecordKind = 3
)

// ErrTraceSpanFrame is wrapped by every error of the TopicTraceSpanQuery frame codec and its stream checker.
var ErrTraceSpanFrame = errors.New("trace span frame")

// TraceSpanColumn is one projected tag column of the layout READY fixes.
type TraceSpanColumn struct {
	Name string
	Type databasev1.TagType
}

// TraceSpanReady is the first record of a stream.
type TraceSpanReady struct {
	TraceID     string
	Columns     []TraceSpanColumn
	Version     uint64
	ExcludeSpan bool
}

// TraceSpanBatch is a bounded run of spans. Columns[c][row] is the value of the column c of the span row;
// a nil value is an explicit null.
type TraceSpanBatch struct {
	SpanIDs []string
	// Spans has one entry per span ID, or is nil when the stream excludes span bodies.
	Spans   [][]byte
	Columns [][]*modelv1.TagValue
}

// TraceSpanEnd is the last record of a stream. It reports what the data node sent so the receiver can check it.
type TraceSpanEnd struct {
	Spans   uint64
	Batches uint64
}

// TraceSpanRecord is one decoded frame; only the field of its Kind is set.
type TraceSpanRecord struct {
	Ready *TraceSpanReady
	Batch *TraceSpanBatch
	End   *TraceSpanEnd
	Kind  TraceSpanRecordKind
}

func spanFrameHeader(kind TraceSpanRecordKind, hint int) []byte {
	buf := make([]byte, 0, hint+2)
	return append(buf, RawFrameMagicLeadingByte, byte(kind))
}

func appendSpanString(dst []byte, s string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

func appendSpanBytes(dst, b []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(b)))
	return append(dst, b...)
}

// TraceSpanReadySize returns an upper bound of the size in bytes of the READY record, so the memory for the frame can be
// reserved before it is built.
func TraceSpanReadySize(ready *TraceSpanReady) int {
	size := 2 + 4*binary.MaxVarintLen64 + 1 + len(ready.TraceID)
	for i := range ready.Columns {
		size += 2*binary.MaxVarintLen64 + len(ready.Columns[i].Name)
	}
	return size
}

// EncodeTraceSpanReady encodes the READY record.
func EncodeTraceSpanReady(ready *TraceSpanReady) []byte {
	out := spanFrameHeader(TraceSpanRecordReady, TraceSpanReadySize(ready))
	out = binary.AppendUvarint(out, ready.Version)
	out = appendSpanString(out, ready.TraceID)
	var flags byte
	if ready.ExcludeSpan {
		flags |= 1
	}
	out = append(out, flags)
	out = binary.AppendUvarint(out, uint64(len(ready.Columns)))
	for i := range ready.Columns {
		out = appendSpanString(out, ready.Columns[i].Name)
		out = binary.AppendUvarint(out, uint64(ready.Columns[i].Type))
	}
	return out
}

// TraceSpanBatchSize returns an upper bound of the size in bytes of the BATCH record for the batch, so the memory for the
// frame can be reserved before it is built. Tag values are measured by their encoded size.
func TraceSpanBatchSize(batch *TraceSpanBatch) int {
	size := 2 + 2*binary.MaxVarintLen64 + 1 + binary.MaxVarintLen64
	for i := range batch.SpanIDs {
		size += binary.MaxVarintLen64 + len(batch.SpanIDs[i])
	}
	for i := range batch.Spans {
		size += binary.MaxVarintLen64 + len(batch.Spans[i])
	}
	for c := range batch.Columns {
		for _, value := range batch.Columns[c] {
			size++
			if value != nil {
				size += binary.MaxVarintLen64 + proto.Size(value)
			}
		}
	}
	return size
}

// EncodeTraceSpanBatch encodes the BATCH record. The record carries span bodies exactly when batch.Spans is not nil.
func EncodeTraceSpanBatch(batch *TraceSpanBatch) ([]byte, error) {
	if batch.Spans != nil && len(batch.Spans) != len(batch.SpanIDs) {
		return nil, fmt.Errorf("%w: %d spans for %d span IDs", ErrTraceSpanFrame, len(batch.Spans), len(batch.SpanIDs))
	}
	if len(batch.Columns) > TraceSpanMaxColumns {
		return nil, fmt.Errorf("%w: %d columns exceed the %d a batch may have", ErrTraceSpanFrame, len(batch.Columns), TraceSpanMaxColumns)
	}
	out := spanFrameHeader(TraceSpanRecordBatch, TraceSpanBatchSize(batch))
	out = binary.AppendUvarint(out, uint64(len(batch.SpanIDs)))
	var flags byte
	if batch.Spans != nil {
		flags |= 1
	}
	out = append(out, flags)
	out = binary.AppendUvarint(out, uint64(len(batch.Columns)))
	for i := range batch.SpanIDs {
		out = appendSpanString(out, batch.SpanIDs[i])
	}
	for i := range batch.Spans {
		out = appendSpanBytes(out, batch.Spans[i])
	}
	for c := range batch.Columns {
		if len(batch.Columns[c]) != len(batch.SpanIDs) {
			return nil, fmt.Errorf("%w: column %d has %d values for %d spans", ErrTraceSpanFrame, c, len(batch.Columns[c]), len(batch.SpanIDs))
		}
		for _, value := range batch.Columns[c] {
			if value == nil || value.GetValue() == nil {
				out = append(out, 0)
				continue
			}
			if _, isNull := value.GetValue().(*modelv1.TagValue_Null); isNull {
				out = append(out, 0)
				continue
			}
			// The value is marshaled straight into the reserved frame, so no second copy of its payload is allocated.
			out = append(out, 1)
			out = binary.AppendUvarint(out, uint64(proto.Size(value)))
			var err error
			if out, err = (proto.MarshalOptions{}).MarshalAppend(out, value); err != nil {
				return nil, fmt.Errorf("%w: marshal a tag value: %w", ErrTraceSpanFrame, err)
			}
		}
	}
	return out, nil
}

// EncodeTraceSpanEnd encodes the END_TRACE record.
func EncodeTraceSpanEnd(end *TraceSpanEnd) []byte {
	out := spanFrameHeader(TraceSpanRecordEndTrace, 2*binary.MaxVarintLen64)
	out = binary.AppendUvarint(out, end.Spans)
	return binary.AppendUvarint(out, end.Batches)
}

type spanReader struct {
	buf []byte
}

func (r *spanReader) uvarint() (uint64, error) {
	v, n := binary.Uvarint(r.buf)
	if n <= 0 {
		return 0, fmt.Errorf("%w: truncated or malformed varint", ErrTraceSpanFrame)
	}
	r.buf = r.buf[n:]
	return v, nil
}

func (r *spanReader) byte() (byte, error) {
	if len(r.buf) == 0 {
		return 0, fmt.Errorf("%w: truncated", ErrTraceSpanFrame)
	}
	b := r.buf[0]
	r.buf = r.buf[1:]
	return b, nil
}

// bytes returns the next length-prefixed run, aliasing the frame.
func (r *spanReader) bytes() ([]byte, error) {
	n, err := r.uvarint()
	if err != nil {
		return nil, err
	}
	if n > uint64(len(r.buf)) {
		return nil, fmt.Errorf("%w: a %d byte field exceeds the %d bytes left", ErrTraceSpanFrame, n, len(r.buf))
	}
	b := r.buf[:n]
	r.buf = r.buf[n:]
	return b, nil
}

// count reads an element count and rejects one that cannot fit in the bytes left at minBytes each, so a malformed
// frame cannot make the decoder allocate more than the frame is long.
func (r *spanReader) count(minBytes int) (int, error) {
	n, err := r.uvarint()
	if err != nil {
		return 0, err
	}
	if minBytes > 0 && n > uint64(len(r.buf)/minBytes) {
		return 0, fmt.Errorf("%w: a count of %d cannot fit in the %d bytes left", ErrTraceSpanFrame, n, len(r.buf))
	}
	return int(n), nil
}

// DecodeTraceSpanFrame decodes one TopicTraceSpanQuery frame. It copies what it keeps, so the frame may be reused.
func DecodeTraceSpanFrame(frame []byte) (*TraceSpanRecord, error) {
	if len(frame) < 2 || frame[0] != RawFrameMagicLeadingByte {
		return nil, fmt.Errorf("%w: missing the frame header", ErrTraceSpanFrame)
	}
	reader := &spanReader{buf: frame[2:]}
	record := &TraceSpanRecord{Kind: TraceSpanRecordKind(frame[1])}
	var err error
	switch record.Kind {
	case TraceSpanRecordReady:
		record.Ready, err = decodeSpanReady(reader)
	case TraceSpanRecordBatch:
		record.Batch, err = decodeSpanBatch(reader)
	case TraceSpanRecordEndTrace:
		record.End, err = decodeSpanEnd(reader)
	default:
		return nil, fmt.Errorf("%w: unknown record kind %d", ErrTraceSpanFrame, frame[1])
	}
	if err != nil {
		return nil, err
	}
	if len(reader.buf) != 0 {
		return nil, fmt.Errorf("%w: %d trailing bytes", ErrTraceSpanFrame, len(reader.buf))
	}
	return record, nil
}

func decodeSpanReady(r *spanReader) (*TraceSpanReady, error) {
	ready := &TraceSpanReady{}
	var err error
	if ready.Version, err = r.uvarint(); err != nil {
		return nil, err
	}
	id, err := r.bytes()
	if err != nil {
		return nil, err
	}
	ready.TraceID = string(id)
	flags, err := r.byte()
	if err != nil {
		return nil, err
	}
	ready.ExcludeSpan = flags&1 != 0
	count, err := r.count(2)
	if err != nil {
		return nil, err
	}
	if count > TraceSpanMaxColumns {
		return nil, fmt.Errorf("%w: %d columns exceed the %d a layout may have", ErrTraceSpanFrame, count, TraceSpanMaxColumns)
	}
	ready.Columns = make([]TraceSpanColumn, 0, count)
	for i := 0; i < count; i++ {
		name, nameErr := r.bytes()
		if nameErr != nil {
			return nil, nameErr
		}
		typ, typeErr := r.uvarint()
		if typeErr != nil {
			return nil, typeErr
		}
		ready.Columns = append(ready.Columns, TraceSpanColumn{Name: string(name), Type: databasev1.TagType(typ)})
	}
	return ready, nil
}

func decodeSpanBatch(r *spanReader) (*TraceSpanBatch, error) {
	rows, err := r.count(1)
	if err != nil {
		return nil, err
	}
	flags, err := r.byte()
	if err != nil {
		return nil, err
	}
	columnCount, err := r.uvarint()
	if err != nil {
		return nil, err
	}
	if columnCount > TraceSpanMaxColumns {
		return nil, fmt.Errorf("%w: %d columns exceed the %d a batch may have", ErrTraceSpanFrame, columnCount, TraceSpanMaxColumns)
	}
	// Every row costs at least a byte for each column, and for its ID and body.
	if rows > 0 && rows > len(r.buf)/(1+int(columnCount)) {
		return nil, fmt.Errorf("%w: %d rows of %d columns cannot fit in %d bytes", ErrTraceSpanFrame, rows, columnCount, len(r.buf))
	}
	batch := &TraceSpanBatch{SpanIDs: make([]string, 0, rows)}
	for i := 0; i < rows; i++ {
		id, idErr := r.bytes()
		if idErr != nil {
			return nil, idErr
		}
		batch.SpanIDs = append(batch.SpanIDs, string(id))
	}
	if flags&1 != 0 {
		batch.Spans = make([][]byte, 0, rows)
		for i := 0; i < rows; i++ {
			body, bodyErr := r.bytes()
			if bodyErr != nil {
				return nil, bodyErr
			}
			batch.Spans = append(batch.Spans, append([]byte{}, body...))
		}
	}
	batch.Columns = make([][]*modelv1.TagValue, 0, columnCount)
	for c := uint64(0); c < columnCount; c++ {
		column := make([]*modelv1.TagValue, 0, rows)
		for i := 0; i < rows; i++ {
			present, presentErr := r.byte()
			if presentErr != nil {
				return nil, presentErr
			}
			switch present {
			case 0:
				column = append(column, &modelv1.TagValue{Value: &modelv1.TagValue_Null{}})
			case 1:
				raw, rawErr := r.bytes()
				if rawErr != nil {
					return nil, rawErr
				}
				value := &modelv1.TagValue{}
				if unmarshalErr := proto.Unmarshal(raw, value); unmarshalErr != nil {
					return nil, fmt.Errorf("%w: unmarshal a tag value: %w", ErrTraceSpanFrame, unmarshalErr)
				}
				column = append(column, value)
			default:
				return nil, fmt.Errorf("%w: invalid tag value marker %d", ErrTraceSpanFrame, present)
			}
		}
		batch.Columns = append(batch.Columns, column)
	}
	return batch, nil
}

func decodeSpanEnd(r *spanReader) (*TraceSpanEnd, error) {
	spans, err := r.uvarint()
	if err != nil {
		return nil, err
	}
	batches, err := r.uvarint()
	if err != nil {
		return nil, err
	}
	return &TraceSpanEnd{Spans: spans, Batches: batches}, nil
}

// TraceSpanStreamChecker validates the order of the records of one TopicTraceSpanQuery stream on the receiving side:
// READY exactly once and first, a matching protocol version, batches that follow the layout READY fixed, and one
// END_TRACE with nothing after it.
type TraceSpanStreamChecker struct {
	ready   *TraceSpanReady
	spans   uint64
	batches uint64
	ended   bool
}

// Accept checks the next record of the stream.
func (c *TraceSpanStreamChecker) Accept(record *TraceSpanRecord) error {
	if c.ended {
		return fmt.Errorf("%w: a record of kind %d after END_TRACE", ErrTraceSpanFrame, record.Kind)
	}
	switch record.Kind {
	case TraceSpanRecordReady:
		if c.ready != nil {
			return fmt.Errorf("%w: duplicate READY", ErrTraceSpanFrame)
		}
		if record.Ready.Version != TraceSpanProtocolVersion {
			return fmt.Errorf("%w: protocol version %d, want %d", ErrTraceSpanFrame, record.Ready.Version, TraceSpanProtocolVersion)
		}
		c.ready = record.Ready
	case TraceSpanRecordBatch:
		if c.ready == nil {
			return fmt.Errorf("%w: BATCH before READY", ErrTraceSpanFrame)
		}
		batch := record.Batch
		if len(batch.Columns) != len(c.ready.Columns) {
			return fmt.Errorf("%w: a batch of %d columns for a layout of %d", ErrTraceSpanFrame, len(batch.Columns), len(c.ready.Columns))
		}
		if hasSpans := batch.Spans != nil; hasSpans == c.ready.ExcludeSpan {
			return fmt.Errorf("%w: the span bodies of a batch contradict exclude_span=%v", ErrTraceSpanFrame, c.ready.ExcludeSpan)
		}
		c.spans += uint64(len(batch.SpanIDs))
		c.batches++
	case TraceSpanRecordEndTrace:
		if c.ready == nil {
			return fmt.Errorf("%w: END_TRACE before READY", ErrTraceSpanFrame)
		}
		if record.End.Spans != c.spans || record.End.Batches != c.batches {
			return fmt.Errorf("%w: END_TRACE reports %d spans in %d batches, received %d in %d",
				ErrTraceSpanFrame, record.End.Spans, record.End.Batches, c.spans, c.batches)
		}
		c.ended = true
	default:
		return fmt.Errorf("%w: unknown record kind %d", ErrTraceSpanFrame, record.Kind)
	}
	return nil
}

// Complete reports whether the stream ended with END_TRACE. A scan that ends without it is a failure.
func (c *TraceSpanStreamChecker) Complete() error {
	if !c.ended {
		return fmt.Errorf("%w: the stream ended without END_TRACE", ErrTraceSpanFrame)
	}
	return nil
}
