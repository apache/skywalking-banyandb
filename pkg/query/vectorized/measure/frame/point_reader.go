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
	"math/bits"

	"github.com/apache/skywalking-banyandb/api/data"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	baseframe "github.com/apache/skywalking-banyandb/pkg/query/vectorized/frame"
)

const minBlockBuffer = baseframe.MinRowBlockBuffer

var pointRowSpec = baseframe.RowReaderSpec{
	Codec:           &codec,
	CheckLayoutRole: checkPointLayoutRole,
	Name:            "point",
	Kind:            data.RecordKindNativeMeasureDataPoint,
}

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

// PointReader decodes point records from a data.FragmentReceiver, one after another. Of a point it keeps only the
// identity and the layout, reserved through the tracker as their bytes arrive.
type PointReader struct {
	baseframe.RowReader
}

var _ data.SegmentSink = (*PointReader)(nil)

// NewPointReader returns a reader that passes points to handler. The caller closes it.
func NewPointReader(handler PointHandler, tracker *vectorized.MemoryTracker) *PointReader {
	return &PointReader{
		RowReader: baseframe.NewRowReader(&pointRowSpec, pointRowHandler{handler: handler}, tracker),
	}
}

type pointRowHandler struct {
	handler PointHandler
}

func (h pointRowHandler) Identity(ctx context.Context, block []byte) error {
	id, err := parseIdentity(block)
	if err != nil {
		return err
	}
	return h.handler.Identity(ctx, id)
}

func (h pointRowHandler) Cell(ctx context.Context, def vectorized.ColumnDef, size int) error {
	return h.handler.Cell(ctx, def, size)
}

func (h pointRowHandler) CellData(ctx context.Context, p []byte) error {
	return h.handler.CellData(ctx, p)
}

func (h pointRowHandler) EndRow(ctx context.Context) error {
	return h.handler.EndPoint(ctx)
}

func checkPointLayoutRole(role vectorized.ColumnRole, wire uint8) error {
	if !isPointPayloadRole(role) {
		return fmt.Errorf("%w: %d in a point layout", ErrUnsupportedColumnRole, wire)
	}
	return nil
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
