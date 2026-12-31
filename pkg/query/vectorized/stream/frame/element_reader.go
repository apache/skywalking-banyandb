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
	baseframe "github.com/apache/skywalking-banyandb/pkg/query/vectorized/frame"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
)

// minBlockBuffer is the smallest buffer a block that is still arriving gets, unless the block is smaller.
const minBlockBuffer = 512

var errElementLength = fmt.Errorf("%w: length out of range", baseframe.ErrTruncated)

// ElementIdentity is what the distributed stream merge compares and deduplicates elements by.
type ElementIdentity struct {
	// OrderKey holds the comparable order-key bytes when HasOrderKey is true and OrderKeyNull is false.
	OrderKey     []byte
	Timestamp    int64
	ElementID    uint64
	SeriesID     uint64
	HasOrderKey  bool
	OrderKeyNull bool
	HasTimestamp bool
	HasElementID bool
	HasSeriesID  bool
}

// ElementHandler receives the parts of a stream element as they arrive; one segment can carry several of them.
// An error ends the stream.
type ElementHandler interface {
	// Identity comes before every cell. id is valid until EndElement returns.
	Identity(ctx context.Context, id ElementIdentity) error
	// Cell starts the cell of a tag, in layout order. def is valid until EndElement returns. size is the encoded
	// length of the value, or -1 for null.
	Cell(ctx context.Context, def vectorized.ColumnDef, size int) error
	// CellData receives the next bytes of the value. p is valid only during the call.
	CellData(ctx context.Context, p []byte) error
	EndElement(ctx context.Context) error
}

type elementStage uint8

const (
	stageIdentity elementStage = iota
	stageLayout
	stageCells
)

// ElementReader decodes element records from a data.FragmentReceiver, one after another. Of an element it keeps only
// the identity and the layout, reserved through the tracker as their bytes arrive. An in-record error releases its
// reservation and stays sticky until Close resets the reader.
type ElementReader struct {
	handler ElementHandler
	tracker *vectorized.MemoryTracker
	err     error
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
	stage  elementStage
	// active is set while a record is unfinished.
	active bool
}

var _ data.SegmentSink = (*ElementReader)(nil)

// NewElementReader returns a reader that passes elements to handler. The caller closes it.
func NewElementReader(handler ElementHandler, tracker *vectorized.MemoryTracker) *ElementReader {
	return &ElementReader{handler: handler, tracker: tracker}
}

// WriteSegment implements data.SegmentSink.
func (r *ElementReader) WriteSegment(ctx context.Context, recordID uint64, kind data.RecordKind, _ uint64, p []byte) error {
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
func (r *ElementReader) EndRecord(ctx context.Context, recordID uint64, kind data.RecordKind, _ uint64) error {
	if err := r.checkRecord(recordID, kind, "ends"); err != nil {
		return err
	}
	if r.stage != stageCells || len(r.layout) > 0 || r.left > 0 || r.shift > 0 {
		return r.fail(fmt.Errorf("%w: element record ends early", baseframe.ErrTruncated))
	}
	err := r.handler.EndElement(ctx)
	r.Close()
	return err
}

// Close drops the current element, clears any sticky error and releases what it reserved.
func (r *ElementReader) Close() {
	r.release(r.reserved)
	*r = ElementReader{handler: r.handler, tracker: r.tracker}
}

func (r *ElementReader) checkRecord(recordID uint64, kind data.RecordKind, verb string) error {
	if r.err != nil {
		return r.err
	}
	if kind != data.RecordKindNativeStreamElement {
		return fmt.Errorf("element record: unexpected record kind %d", kind)
	}
	if r.active && recordID != r.recordID {
		return fmt.Errorf("element record: record %d %s before record %d ends", recordID, verb, r.recordID)
	}
	return nil
}

func (r *ElementReader) fail(err error) error {
	r.release(r.reserved)
	*r = ElementReader{handler: r.handler, tracker: r.tracker, err: err}
	return err
}

func (r *ElementReader) reserve(bytes int64) error {
	if r.tracker == nil {
		return nil
	}
	return r.tracker.Reserve(bytes)
}

func (r *ElementReader) release(bytes int64) {
	if r.tracker == nil {
		return
	}
	r.tracker.Release(bytes)
}

// readLength reads the next byte of the length that starts every block and cell.
func (r *ElementReader) readLength(ctx context.Context, b byte) error {
	if r.stage == stageCells && len(r.layout) == 0 {
		return fmt.Errorf("%w: element record goes on after its last cell", baseframe.ErrTruncated)
	}
	r.length |= uint64(b&0x7f) << r.shift
	r.shift += 7
	if r.length > math.MaxInt32 || (b >= 0x80 && r.shift > 28) {
		return errElementLength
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
func (r *ElementReader) read(ctx context.Context, p []byte) error {
	if r.stage == stageCells {
		r.left -= len(p)
		return r.handler.CellData(ctx, p)
	}
	if need := len(r.block) + len(p); need > cap(r.block) {
		// The block's length is only a claim, so the buffer grows with the bytes that arrive.
		grown := min(len(r.block)+r.left, max(need, 2*cap(r.block), minBlockBuffer))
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

func (r *ElementReader) endBlock(ctx context.Context) error {
	block := r.block
	r.block = nil
	if r.stage == stageLayout {
		r.layout, r.stage = block, stageCells
		return nil
	}
	id, err := parseIdentity(block)
	if err != nil {
		return err
	}
	r.stage = stageLayout
	return r.handler.Identity(ctx, id)
}

func invalidPresence(p byte) bool {
	return p&^allPresence != 0 || (p&orderKeyNull != 0 && p&hasOrderKey == 0)
}

func parseIdentity(block []byte) (ElementIdentity, error) {
	var id ElementIdentity
	if len(block) == 0 || invalidPresence(block[0]) {
		return id, fmt.Errorf("%w: element record has no valid presence byte", baseframe.ErrTruncated)
	}
	presence := block[0]
	fixed := len(block) - 8*bits.OnesCount8(presence&fixedIdentityMask)
	hasKeyBytes := presence&(hasOrderKey|orderKeyNull) == hasOrderKey
	if fixed < 1 || (!hasKeyBytes && fixed != 1) {
		return id, fmt.Errorf("%w: element identity of %d bytes does not match its fields", baseframe.ErrTruncated, len(block))
	}
	id.HasOrderKey, id.OrderKeyNull = presence&hasOrderKey != 0, presence&orderKeyNull != 0
	if hasKeyBytes {
		id.OrderKey = block[1:fixed:fixed]
	}
	var vals [len(identityRoles)]int64
	var has [len(identityRoles)]bool
	for i := range identityRoles {
		if presence&(hasTimestamp<<i) != 0 {
			has[i], vals[i] = true, int64(binary.LittleEndian.Uint64(block[fixed:]))
			fixed += 8
		}
	}
	id.Timestamp, id.HasTimestamp = vals[0], has[0]
	id.ElementID, id.HasElementID = vstream.ColumnToElementID(vals[1]), has[1]
	id.SeriesID, id.HasSeriesID = vstream.ColumnToSeriesID(vals[2]), has[2]
	return id, nil
}

// startCell starts the cell of the next column of the layout.
func (r *ElementReader) startCell(ctx context.Context, size int) error {
	def, rest, err := parseColumn(r.layout)
	if err != nil {
		return err
	}
	if def.Type == vectorized.ColumnTypeInt64 && size >= 0 && size != 8 {
		return fmt.Errorf("%w: column %q holds %d bytes, not 8", baseframe.ErrTruncated, def.Name, size)
	}
	r.layout, r.left = rest, max(size, 0)
	return r.handler.Cell(ctx, def, size)
}

// parseColumn reads one column of a layout. The names borrow b.
func parseColumn(b []byte) (def vectorized.ColumnDef, rest []byte, err error) {
	if len(b) < 2 {
		return def, nil, fmt.Errorf("%w: element layout", baseframe.ErrTruncated)
	}
	if def.Role, err = wireToRole(b[0]); err != nil {
		return def, nil, err
	}
	if def.Role != vectorized.RoleTag {
		return def, nil, fmt.Errorf("%w: %d in an element layout", baseframe.ErrUnsupportedColumnRole, b[0])
	}
	if def.Type, err = wireToType(b[1]); err != nil {
		return def, nil, err
	}
	rest = b[2:]
	for _, name := range []*string{&def.Name, &def.TagFamily} {
		length, n := binary.Uvarint(rest)
		if n <= 0 || length > uint64(len(rest)-n) {
			return def, nil, fmt.Errorf("%w: element layout", baseframe.ErrTruncated)
		}
		*name = convert.BytesToString(rest[n : n+int(length)])
		rest = rest[n+int(length):]
	}
	return def, rest, nil
}
