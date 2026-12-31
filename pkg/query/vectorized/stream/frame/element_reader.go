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
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
)

var elementRowSpec = baseframe.RowReaderSpec{
	Codec:           &codec,
	CheckLayoutRole: checkElementLayoutRole,
	Name:            "element",
	Kind:            data.RecordKindNativeStreamElement,
}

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

// ElementReader decodes element records from a data.FragmentReceiver, one after another. Of an element it keeps only
// the identity and the layout, reserved through the tracker as their bytes arrive. An in-record error releases its
// reservation and stays sticky until Close resets the reader.
type ElementReader struct {
	baseframe.RowReader
}

var _ data.SegmentSink = (*ElementReader)(nil)

// NewElementReader returns a reader that passes elements to handler. The caller closes it.
func NewElementReader(handler ElementHandler, tracker *vectorized.MemoryTracker) *ElementReader {
	return &ElementReader{
		RowReader: baseframe.NewRowReader(&elementRowSpec, elementRowHandler{handler: handler}, tracker),
	}
}

type elementRowHandler struct {
	handler ElementHandler
}

func (h elementRowHandler) Identity(ctx context.Context, block []byte) error {
	id, err := parseIdentity(block)
	if err != nil {
		return err
	}
	return h.handler.Identity(ctx, id)
}

func (h elementRowHandler) Cell(ctx context.Context, def vectorized.ColumnDef, size int) error {
	return h.handler.Cell(ctx, def, size)
}

func (h elementRowHandler) CellData(ctx context.Context, p []byte) error {
	return h.handler.CellData(ctx, p)
}

func (h elementRowHandler) EndRow(ctx context.Context) error {
	return h.handler.EndElement(ctx)
}

func checkElementLayoutRole(role vectorized.ColumnRole, wire uint8) error {
	if !isElementPayloadRole(role) {
		return fmt.Errorf("%w: %d in an element layout", baseframe.ErrUnsupportedColumnRole, wire)
	}
	return nil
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
