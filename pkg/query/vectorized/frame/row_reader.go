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

package frame

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"

	"github.com/apache/skywalking-banyandb/api/data"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

// MinRowBlockBuffer is the smallest buffer an identity or layout block gets while arriving, unless the block is smaller.
const MinRowBlockBuffer = 512

var errRowLength = fmt.Errorf("%w: length out of range", ErrTruncated)

// RowHandler receives the parts of a fragmented row record as they arrive; one segment can carry several of them.
// An error ends the stream.
type RowHandler interface {
	// Identity receives the raw identity block before any cell. block is valid until EndRow returns.
	Identity(ctx context.Context, block []byte) error
	// Cell starts the next cell in layout order. def is valid until EndRow returns. size is -1 for null.
	Cell(ctx context.Context, def vectorized.ColumnDef, size int) error
	// CellData receives the next bytes of the current cell's value. p is valid only during the call.
	CellData(ctx context.Context, p []byte) error
	// EndRow finishes the current row record.
	EndRow(ctx context.Context) error
}

// RowReaderSpec binds a RowReader to one model's wire codec, record kind and layout-role rule.
type RowReaderSpec struct {
	Codec           *Codec
	CheckLayoutRole func(role vectorized.ColumnRole, wire uint8) error
	Name            string
	Kind            data.RecordKind
}

type rowStage uint8

const (
	rowStageIdentity rowStage = iota
	rowStageLayout
	rowStageCells
)

// RowReader decodes fragmented row records from a data.FragmentReceiver, one after another. Of a row it keeps only
// the identity and the layout, reserved through the tracker as their bytes arrive. An in-record error releases its
// reservation and stays sticky until Close resets the reader.
type RowReader struct {
	spec     *RowReaderSpec
	handler  RowHandler
	err      error
	tracker  *vectorized.MemoryTracker
	block    []byte
	layout   []byte
	recordID uint64
	reserved int64
	length   uint64
	left     int
	shift    uint
	stage    rowStage
	active   bool
}

var _ data.SegmentSink = (*RowReader)(nil)

// NewRowReader returns a reader configured by spec that delivers decoded rows to handler. The caller closes it.
func NewRowReader(spec *RowReaderSpec, handler RowHandler, tracker *vectorized.MemoryTracker) RowReader {
	return RowReader{spec: spec, handler: handler, tracker: tracker}
}

// WriteSegment implements data.SegmentSink.
func (r *RowReader) WriteSegment(ctx context.Context, recordID uint64, kind data.RecordKind, _ uint64, p []byte) error {
	if r.err != nil {
		return r.err
	}
	if err := r.checkRecord(recordID, kind, "starts"); err != nil {
		return err
	}
	r.recordID, r.active = recordID, true
	for len(p) > 0 {
		if r.left == 0 {
			if err := r.readLength(ctx, p[0]); err != nil {
				return r.fail(err)
			}
			p = p[1:]
			continue
		}
		n := min(r.left, len(p))
		if err := r.read(ctx, p[:n]); err != nil {
			return r.fail(err)
		}
		p = p[n:]
	}
	return nil
}

// EndRecord implements data.SegmentSink.
func (r *RowReader) EndRecord(ctx context.Context, recordID uint64, kind data.RecordKind, _ uint64) error {
	if r.err != nil {
		return r.err
	}
	if err := r.checkRecord(recordID, kind, "ends"); err != nil {
		return err
	}
	if r.stage != rowStageCells || len(r.layout) > 0 || r.left > 0 || r.shift > 0 {
		return r.fail(fmt.Errorf("%w: %s record ends early", ErrTruncated, r.spec.Name))
	}
	if err := r.handler.EndRow(ctx); err != nil {
		return r.fail(err)
	}
	r.Close()
	return nil
}

func (r *RowReader) checkRecord(recordID uint64, kind data.RecordKind, action string) error {
	if kind != r.spec.Kind {
		return fmt.Errorf("%s record: unexpected record kind %d", r.spec.Name, kind)
	}
	if r.active && recordID != r.recordID {
		return fmt.Errorf("%s record: record %d %s before record %d ends", r.spec.Name, recordID, action, r.recordID)
	}
	return nil
}

// Close drops the current row, clears any sticky error and releases what it reserved.
func (r *RowReader) Close() {
	r.release(r.reserved)
	*r = RowReader{spec: r.spec, handler: r.handler, tracker: r.tracker}
}

func (r *RowReader) fail(err error) error {
	r.release(r.reserved)
	*r = RowReader{spec: r.spec, handler: r.handler, tracker: r.tracker, err: err}
	return err
}

func (r *RowReader) reserve(bytes int64) error {
	if r.tracker == nil {
		return nil
	}
	return r.tracker.Reserve(bytes)
}

func (r *RowReader) release(bytes int64) {
	if r.tracker == nil {
		return
	}
	r.tracker.Release(bytes)
}

// readLength reads the next byte of the length that starts every block and cell.
func (r *RowReader) readLength(ctx context.Context, b byte) error {
	if r.stage == rowStageCells && len(r.layout) == 0 {
		return fmt.Errorf("%w: %s record goes on after its last cell", ErrTruncated, r.spec.Name)
	}
	r.length |= uint64(b&0x7f) << r.shift
	r.shift += 7
	if r.length > math.MaxInt32 || (b >= 0x80 && r.shift > 28) {
		return errRowLength
	}
	if b >= 0x80 {
		return nil
	}
	length := int(r.length)
	r.length, r.shift = 0, 0
	if r.stage == rowStageCells {
		return r.startCell(ctx, length-1)
	}
	if r.left = length; length == 0 {
		return r.endBlock(ctx)
	}
	return nil
}

// read takes the next bytes of the current block or cell.
func (r *RowReader) read(ctx context.Context, p []byte) error {
	if r.stage == rowStageCells {
		r.left -= len(p)
		return r.handler.CellData(ctx, p)
	}
	if need := len(r.block) + len(p); need > cap(r.block) {
		// The block's length is only a claim, so the buffer grows with the bytes that arrive.
		grown := min(len(r.block)+r.left, max(need, 2*cap(r.block), MinRowBlockBuffer))
		if err := r.reserve(int64(grown)); err != nil {
			return err
		}
		old := int64(cap(r.block))
		r.block = append(make([]byte, 0, grown), r.block...)
		r.release(old)
		r.reserved += int64(grown) - old
	}
	r.block = append(r.block, p...)
	if r.left -= len(p); r.left > 0 {
		return nil
	}
	return r.endBlock(ctx)
}

func (r *RowReader) endBlock(ctx context.Context) error {
	block := r.block
	r.block = nil
	if r.stage == rowStageLayout {
		r.layout, r.stage = block, rowStageCells
		return nil
	}
	if err := r.handler.Identity(ctx, block); err != nil {
		return err
	}
	r.stage = rowStageLayout
	return nil
}

// startCell starts the cell of the next column of the layout.
func (r *RowReader) startCell(ctx context.Context, size int) error {
	def, rest, err := parseRowColumn(r.layout, r.spec)
	if err != nil {
		return err
	}
	if (def.Type == vectorized.ColumnTypeInt64 || def.Type == vectorized.ColumnTypeFloat64) && size >= 0 && size != 8 {
		return fmt.Errorf("%w: column %q holds %d bytes, not 8", ErrTruncated, def.Name, size)
	}
	r.layout, r.left = rest, max(size, 0)
	return r.handler.Cell(ctx, def, size)
}

// parseRowColumn reads one column of a layout. The names borrow b.
func parseRowColumn(b []byte, spec *RowReaderSpec) (def vectorized.ColumnDef, rest []byte, err error) {
	if len(b) < 2 {
		return def, nil, fmt.Errorf("%w: %s layout", ErrTruncated, spec.Name)
	}
	if def.Role, err = spec.Codec.WireToRole(b[0]); err != nil {
		return def, nil, err
	}
	if err = spec.CheckLayoutRole(def.Role, b[0]); err != nil {
		return def, nil, err
	}
	if def.Type, err = spec.Codec.WireToType(b[1]); err != nil {
		return def, nil, err
	}
	rest = b[2:]
	for _, name := range []*string{&def.Name, &def.TagFamily} {
		length, n := binary.Uvarint(rest)
		if n <= 0 || length > uint64(len(rest)-n) {
			return def, nil, fmt.Errorf("%w: %s layout", ErrTruncated, spec.Name)
		}
		*name = convert.BytesToString(rest[n : n+int(length)])
		rest = rest[n+int(length):]
	}
	return def, rest, nil
}
