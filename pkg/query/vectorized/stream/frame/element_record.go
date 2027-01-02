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

	"github.com/apache/skywalking-banyandb/api/data"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	baseframe "github.com/apache/skywalking-banyandb/pkg/query/vectorized/frame"
)

// An element record carries one row that is too large for a columnar frame, in the order the distributed merge reads it:
//
//	identity   uvarint length; a presence byte with one bit per field, the order key (when present and non-null), then
//	           the timestamp, element ID and series ID, 8 bytes each, little-endian
//	layout     uvarint length; per tag its role, type, uvarint length and name, uvarint length and tag family
//	cells      per tag: uvarint 0 for null, else the value's length plus one and the value
//
// Values are encoded as in a columnar frame.
const (
	hasOrderKey = 1 << iota
	orderKeyNull
	hasTimestamp
	hasElementID
	hasSeriesID

	allPresence       = 1<<iota - 1
	fixedIdentityMask = hasTimestamp | hasElementID | hasSeriesID
)

// identityRoles are the fixed-size identity fields in wire order; field i has the presence bit hasTimestamp << i.
var identityRoles = [...]vectorized.ColumnRole{
	vectorized.RoleTimestamp, vectorized.RoleElementID, vectorized.RoleSeriesID,
}

// AppendElement writes a physical row of b as one canonical native stream element record without materializing it in
// memory. When b carries a RoleOrderKey column, its value (including null state) is hoisted into the leading identity
// block ahead of the tags. The caller finishes the record, or aborts it on an error.
func AppendElement(ctx context.Context, a *data.RecordAppender, b *vectorized.RecordBatch, row int) error {
	presence, orderKey, fixed, err := elementIdentity(b, row)
	if err != nil {
		return err
	}
	return codec.AppendRowRecord(ctx, a, b, row, presence, orderKey, fixed, isElementPayloadRole)
}

func isElementPayloadRole(role vectorized.ColumnRole) bool {
	return role == vectorized.RoleTag
}

func elementIdentity(b *vectorized.RecordBatch, row int) (presence byte, orderKey, fixed []byte, err error) {
	if err = baseframe.ValidateRow(b, row); err != nil {
		return 0, nil, nil, err
	}
	var keyPresence, fixedPresence byte
	if orderKey, keyPresence, err = elementOrderKey(b, row); err != nil {
		return 0, nil, nil, err
	}
	if fixedPresence, fixed, err = elementFixedIdentity(b, row); err != nil {
		return 0, nil, nil, err
	}
	return keyPresence | fixedPresence, orderKey, fixed, nil
}

func elementOrderKey(b *vectorized.RecordBatch, row int) (key []byte, presence byte, err error) {
	for i, def := range b.Schema.Columns {
		if def.Role != vectorized.RoleOrderKey {
			continue
		}
		if presence&hasOrderKey != 0 || def.Type != vectorized.ColumnTypeBytes {
			return nil, 0, fmt.Errorf("element record: order key column %q is repeated or not bytes", def.Name)
		}
		val, isNull, ok := bytesCell(b.Columns[i], row)
		if !ok {
			return nil, 0, fmt.Errorf("element record: order key column %q is not bytes", def.Name)
		}
		presence = hasOrderKey
		if isNull {
			presence |= orderKeyNull
			continue
		}
		key = val
	}
	return key, presence, nil
}

func elementFixedIdentity(b *vectorized.RecordBatch, row int) (presence byte, fixed []byte, err error) {
	for i, role := range identityRoles {
		for col, def := range b.Schema.Columns {
			if def.Role != role {
				continue
			}
			value, ok := baseframe.Int64Cell(b.Columns[col], row)
			if !ok || def.Type != vectorized.ColumnTypeInt64 || presence&(hasTimestamp<<i) != 0 {
				return 0, nil, fmt.Errorf("element record: identity column %q is null, repeated or not int64", def.Name)
			}
			presence |= hasTimestamp << i
			fixed = binary.LittleEndian.AppendUint64(fixed, uint64(value))
		}
	}
	return presence, fixed, nil
}

func bytesCell(col vectorized.Column, row int) (value []byte, isNull, ok bool) {
	if col.Type() != vectorized.ColumnTypeBytes {
		return nil, false, false
	}
	if col.IsNull(row) {
		return nil, true, true
	}
	switch c := col.(type) {
	case *vectorized.ConstColumn:
		return c.Bytes(), false, true
	case *vectorized.TypedColumn[[]byte]:
		return c.Data()[row], false, true
	default:
		return nil, false, false
	}
}
