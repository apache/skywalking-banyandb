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

// A point record carries one row that is too large for a columnar frame, in the order the row merge reads it:
//
//	identity   uvarint length; a presence byte with one bit per field, the sort key, then the timestamp, version,
//	           series ID and shard ID, 8 bytes each, little-endian
//	layout     uvarint length; per tag or field its role, type, uvarint length and name, uvarint length and tag family
//	cells      per tag or field: uvarint 0 for null, else the value's length plus one and the value
//
// Values are encoded as in a columnar frame.
const (
	hasSortKey = 1 << iota
	hasTimestamp
	hasVersion
	hasSeriesID
	hasShardID

	allPresence = 1<<iota - 1
)

// identityRoles are the fixed-size identity fields in wire order; field i has the presence bit hasTimestamp << i.
var identityRoles = [...]vectorized.ColumnRole{
	vectorized.RoleTimestamp, vectorized.RoleVersion, vectorized.RoleSeriesID, vectorized.RoleShardID,
}

// AppendPoint writes a physical row of b as one point record, without building the record in memory. sortKey is the
// key the rows are merged by, or nil when they are merged by time. The caller finishes the record, or aborts it on
// an error.
func AppendPoint(ctx context.Context, a *data.RecordAppender, b *vectorized.RecordBatch, row int, sortKey []byte) error {
	presence, fixed, err := pointIdentity(b, row)
	if err != nil {
		return err
	}
	if sortKey != nil {
		presence |= hasSortKey
	}
	return codec.AppendRowRecord(ctx, a, b, row, presence, sortKey, fixed, isPointPayloadRole)
}

func isPointPayloadRole(role vectorized.ColumnRole) bool {
	return role == vectorized.RoleTag || role == vectorized.RoleField
}

func pointIdentity(b *vectorized.RecordBatch, row int) (presence byte, fixed []byte, err error) {
	if err = baseframe.ValidateRow(b, row); err != nil {
		return 0, nil, err
	}
	for i, role := range identityRoles {
		for col, def := range b.Schema.Columns {
			if def.Role != role {
				continue
			}
			value, ok := baseframe.Int64Cell(b.Columns[col], row)
			if !ok || presence&(hasTimestamp<<i) != 0 {
				return 0, nil, fmt.Errorf("point record: identity column %q is null, repeated or not int64", def.Name)
			}
			presence |= hasTimestamp << i
			fixed = binary.LittleEndian.AppendUint64(fixed, uint64(value))
		}
	}
	return presence, fixed, nil
}
