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
	"math/bits"

	"github.com/apache/skywalking-banyandb/api/data"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

// minBlockBuffer is the smallest buffer a block that is still arriving gets, unless the block is smaller.
const minBlockBuffer = 512

var errPointLength = fmt.Errorf("%w: length out of range", ErrTruncated)

// PointIdentity is what the row merge compares and deduplicates points by.
type PointIdentity struct {
	// SortKey is nil when the points are merged by time.
	SortKey []byte
	// Values holds the timestamp, version, series ID and shard ID; Has tells which of them the point carries.
	Values [len(identityRoles)]int64
	Has    [len(identityRoles)]bool
}

// PointHandler receives the parts of a point as they arrive; one segment can carry several of them. An error ends
// the stream.
type PointHandler interface {
	// Identity comes before every cell. id is valid until EndPoint returns.
	Identity(ctx context.Context, id PointIdentity) error
	// Cell starts the cell of a tag or field, in layout order. def is valid until EndPoint returns. size is the
	// encoded length of the value, or -1 for null.
	Cell(ctx context.Context, def vectorized.ColumnDef, size int) error
	// CellData receives the next bytes of the value. p is valid only during the call.
	CellData(ctx context.Context, p []byte) error
	EndPoint(ctx context.Context) error
}

type pointStage uint8

const (
	stageIdentity pointStage = iota
	stageLayout
	stageCells
)

// PointReader decodes point records from a data.FragmentReceiver, one after another. Of a point it keeps only the
// identity and the layout, reserved through the tracker as their bytes arrive.
type PointReader struct {
	handler PointHandler
	tracker *vectorized.MemoryTracker
	// block collects the identity, then the layout.
	block []byte
	// layout is the part of the layout whose cells have not started.
	layout   []byte
	recordID uint64
	reserved int64
	// left is the number of bytes still to come of the current block or cell.
	left int
	// length and shift hold the length that is being read.
	length uint64
	shift  uint
	kind   data.RecordKind
	stage  pointStage
	// active is set while a record is unfinished.
	active bool
}

var _ data.SegmentSink = (*PointReader)(nil)

// NewPointReader returns a reader that passes points to handler. The caller closes it.
func NewPointReader(handler PointHandler, tracker *vectorized.MemoryTracker) *PointReader {
	return &PointReader{handler: handler, tracker: tracker, kind: data.RecordKindNativeMeasureDataPoint}
}

// NewPartialReader is NewPointReader for partial records. The group key ends at the first field.
func NewPartialReader(handler PointHandler, tracker *vectorized.MemoryTracker) *PointReader {
	return &PointReader{handler: handler, tracker: tracker, kind: data.RecordKindNativeMeasurePartialAggregate}
}

// WriteSegment implements data.SegmentSink.
func (r *PointReader) WriteSegment(ctx context.Context, recordID uint64, kind data.RecordKind, _ uint64, p []byte) error {
	if kind != r.kind {
		return fmt.Errorf("unexpected record kind %d, want %d", kind, r.kind)
	}
	if r.active && recordID != r.recordID {
		return fmt.Errorf("point record: record %d starts before record %d ends", recordID, r.recordID)
	}
	r.recordID, r.active = recordID, true
	for len(p) > 0 {
		if r.left == 0 {
			if err := r.readLength(ctx, p[0]); err != nil {
				return err
			}
			p = p[1:]
			continue
		}
		n := min(r.left, len(p))
		if err := r.read(ctx, p[:n]); err != nil {
			return err
		}
		p = p[n:]
	}
	return nil
}

// EndRecord implements data.SegmentSink.
func (r *PointReader) EndRecord(ctx context.Context, _ uint64, _ data.RecordKind, _ uint64) error {
	if r.stage != stageCells || len(r.layout) > 0 || r.left > 0 {
		return fmt.Errorf("%w: point record ends early", ErrTruncated)
	}
	err := r.handler.EndPoint(ctx)
	r.Close()
	return err
}

// Close drops the current point and releases what it reserved.
func (r *PointReader) Close() {
	r.tracker.Release(r.reserved)
	*r = PointReader{handler: r.handler, tracker: r.tracker, kind: r.kind}
}

func (r *PointReader) partial() bool { return r.kind == data.RecordKindNativeMeasurePartialAggregate }

// readLength reads the next byte of the length that starts every block and cell.
func (r *PointReader) readLength(ctx context.Context, b byte) error {
	if r.stage == stageCells && len(r.layout) == 0 {
		return fmt.Errorf("%w: point record goes on after its last cell", ErrTruncated)
	}
	r.length |= uint64(b&0x7f) << r.shift
	r.shift += 7
	if r.length > math.MaxInt32 || (b >= 0x80 && r.shift > 28) {
		return errPointLength
	}
	if b >= 0x80 {
		return nil
	}
	length := int(r.length)
	r.length, r.shift = 0, 0
	if r.stage == stageCells {
		return r.startCell(ctx, length-1)
	}
	if r.left = length; length == 0 {
		return r.endBlock(ctx)
	}
	return nil
}

// read takes the next bytes of the current block or cell.
func (r *PointReader) read(ctx context.Context, p []byte) error {
	if r.stage == stageCells {
		r.left -= len(p)
		return r.handler.CellData(ctx, p)
	}
	if need := len(r.block) + len(p); need > cap(r.block) {
		// The block's length is only a claim, so the buffer grows with the bytes that arrive.
		grown := min(len(r.block)+r.left, max(need, 2*cap(r.block), minBlockBuffer))
		if err := r.tracker.Reserve(int64(grown)); err != nil {
			return err
		}
		old := int64(cap(r.block))
		r.block = append(make([]byte, 0, grown), r.block...)
		r.tracker.Release(old)
		r.reserved += int64(grown) - old
	}
	r.block = append(r.block, p...)
	if r.left -= len(p); r.left > 0 {
		return nil
	}
	return r.endBlock(ctx)
}

func (r *PointReader) endBlock(ctx context.Context) error {
	block := r.block
	r.block = nil
	if r.stage == stageLayout {
		if r.partial() {
			if err := checkPartialLayout(block); err != nil {
				return err
			}
		}
		r.layout, r.stage = block, stageCells
		return nil
	}
	r.stage = stageLayout
	id, err := parseIdentity(block)
	if err != nil {
		return err
	}
	if r.partial() && !isPartialIdentity(block[0]) {
		return errPartialIdentity
	}
	return r.handler.Identity(ctx, id)
}

func parseIdentity(block []byte) (PointIdentity, error) {
	var id PointIdentity
	if len(block) == 0 || block[0]&^allPresence != 0 {
		return id, fmt.Errorf("%w: point record has no valid presence byte", ErrTruncated)
	}
	presence := block[0]
	fixed := len(block) - 8*bits.OnesCount8(presence&^hasSortKey)
	if fixed < 1 || (presence&hasSortKey == 0 && fixed != 1) {
		return id, fmt.Errorf("%w: point identity of %d bytes does not match its fields", ErrTruncated, len(block))
	}
	if presence&hasSortKey != 0 {
		id.SortKey = block[1:fixed:fixed]
	}
	for i := range identityRoles {
		if presence&(hasTimestamp<<i) != 0 {
			id.Has[i], id.Values[i] = true, int64(binary.LittleEndian.Uint64(block[fixed:]))
			fixed += 8
		}
	}
	return id, nil
}

// checkPartialLayout checks that a partial has aggregate state and that no tag splits it.
func checkPartialLayout(layout []byte) error {
	runs, previous := 0, vectorized.RoleTag
	for len(layout) > 0 {
		def, rest, err := parseColumn(layout)
		if err != nil {
			return err
		}
		if def.Role == vectorized.RoleField && previous != vectorized.RoleField {
			runs++
		}
		previous, layout = def.Role, rest
	}
	if runs != 1 {
		return errPartialState
	}
	return nil
}

// startCell starts the cell of the next column of the layout.
func (r *PointReader) startCell(ctx context.Context, size int) error {
	def, rest, err := parseColumn(r.layout)
	if err != nil {
		return err
	}
	if (def.Type == vectorized.ColumnTypeInt64 || def.Type == vectorized.ColumnTypeFloat64) && size >= 0 && size != 8 {
		return fmt.Errorf("%w: column %q holds %d bytes, not 8", ErrTruncated, def.Name, size)
	}
	r.layout, r.left = rest, max(size, 0)
	return r.handler.Cell(ctx, def, size)
}

// parseColumn reads one column of a layout. The names borrow b.
func parseColumn(b []byte) (def vectorized.ColumnDef, rest []byte, err error) {
	if len(b) < 2 {
		return def, nil, fmt.Errorf("%w: point layout", ErrTruncated)
	}
	if def.Role, err = wireToRole(b[0]); err != nil {
		return def, nil, err
	}
	if def.Role != vectorized.RoleTag && def.Role != vectorized.RoleField {
		return def, nil, fmt.Errorf("%w: %d in a point layout", ErrUnsupportedColumnRole, b[0])
	}
	if def.Type, err = wireToType(b[1]); err != nil {
		return def, nil, err
	}
	rest = b[2:]
	for _, name := range []*string{&def.Name, &def.TagFamily} {
		length, n := binary.Uvarint(rest)
		if n <= 0 || length > uint64(len(rest)-n) {
			return def, nil, fmt.Errorf("%w: point layout", ErrTruncated)
		}
		*name = convert.BytesToString(rest[n : n+int(length)])
		rest = rest[n+int(length):]
	}
	return def, rest, nil
}
