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
	"errors"
	"fmt"
	"math"
	"slices"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/data"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

// A point record carries one row that is too large for a columnar frame, in the order the row merge reads it:
//
//	identity   uvarint length; a presence byte with one bit per field, the sort key, then the timestamp, version,
//	           series ID and shard ID, 8 bytes each, little-endian
//	layout     uvarint length; per tag or field its role, type, uvarint length and name, uvarint length and tag family
//	cells      per tag or field: uvarint 0 for null, else the value's length plus one and the value
//
// Values are encoded as in a columnar frame.
//
// A partial record carries one partial aggregate in the same format. Its identity has the shard ID and, for a
// bucketed query, the timestamp. Its cells are the group key tags, then the aggregate state, which is one or more
// fields, then the other tags.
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
	var columns []int
	for i, def := range b.Schema.Columns {
		if def.Role == vectorized.RoleTag || def.Role == vectorized.RoleField {
			columns = append(columns, i)
		}
	}
	return appendRow(ctx, a, b, row, presence, sortKey, fixed, columns)
}

// AppendPartial is AppendPoint for a row of partial aggregates. keys are the columns of the group key
// tags, without the shard ID and the bucket time.
func AppendPartial(ctx context.Context, a *data.RecordAppender, b *vectorized.RecordBatch, row int, keys []int) error {
	presence, fixed, err := pointIdentity(b, row)
	if err != nil {
		return err
	}
	if !isPartialIdentity(presence) {
		return errPartialIdentity
	}
	columns := slices.Clone(keys)
	var others []int
	for i, def := range b.Schema.Columns {
		switch {
		case def.Role == vectorized.RoleField:
			columns = append(columns, i)
		case def.Role == vectorized.RoleTag && !slices.Contains(keys, i):
			others = append(others, i)
		}
	}
	for i, key := range keys {
		if key < 0 || key >= len(b.Schema.Columns) || b.Schema.Columns[key].Role != vectorized.RoleTag || slices.Contains(keys[:i], key) {
			return fmt.Errorf("partial record: group key column %d is not a tag or is repeated", key)
		}
	}
	if len(columns) == len(keys) {
		return errPartialState
	}
	return appendRow(ctx, a, b, row, presence, nil, fixed, append(columns, others...))
}

var (
	errPartialIdentity = errors.New("partial record: the identity is not a shard ID with an optional timestamp")
	errPartialState    = errors.New("partial record: the aggregate state is missing or split")
)

func isPartialIdentity(presence byte) bool { return presence&^hasTimestamp == hasShardID }

func appendRow(ctx context.Context, a *data.RecordAppender, b *vectorized.RecordBatch, row int, presence byte, sortKey, fixed []byte, columns []int) error {
	layout, err := pointLayout(b, columns)
	if err != nil {
		return err
	}
	head := append(binary.AppendUvarint(nil, uint64(1+len(sortKey)+len(fixed))), presence)
	if keyErr := appendAll(ctx, a, head, sortKey); keyErr != nil {
		return keyErr
	}
	if layoutErr := appendAll(ctx, a, binary.AppendUvarint(fixed, uint64(len(layout))), layout); layoutErr != nil {
		return layoutErr
	}
	for _, i := range columns {
		if cellErr := appendCell(ctx, a, b.Columns[i], row); cellErr != nil {
			return fmt.Errorf("column %q: %w", b.Schema.Columns[i].Name, cellErr)
		}
	}
	return nil
}

func pointIdentity(b *vectorized.RecordBatch, row int) (presence byte, fixed []byte, err error) {
	for i, def := range b.Schema.Columns {
		if row < 0 || row >= b.Columns[i].Len() {
			return 0, nil, fmt.Errorf("point record: column %q has no row %d", def.Name, row)
		}
		if _, err = roleToWire(def.Role); err != nil {
			return 0, nil, err
		}
	}
	for i, role := range identityRoles {
		for col, def := range b.Schema.Columns {
			if def.Role != role {
				continue
			}
			value, ok := int64Cell(b.Columns[col], row)
			if !ok || presence&(hasTimestamp<<i) != 0 {
				return 0, nil, fmt.Errorf("point record: identity column %q is null, repeated or not int64", def.Name)
			}
			presence |= hasTimestamp << i
			fixed = binary.LittleEndian.AppendUint64(fixed, uint64(value))
		}
	}
	return presence, fixed, nil
}

// pointLayout encodes the given columns.
func pointLayout(b *vectorized.RecordBatch, columns []int) ([]byte, error) {
	var layout []byte
	for _, i := range columns {
		def := b.Schema.Columns[i]
		role, roleErr := roleToWire(def.Role)
		if roleErr != nil {
			return nil, roleErr
		}
		wireType, typeErr := typeToWire(def.Type)
		if typeErr != nil {
			return nil, typeErr
		}
		if b.Columns[i].Type() != def.Type {
			return nil, fmt.Errorf("%w: column %q is %s, not %s", ErrUnsupportedColumnType, def.Name, b.Columns[i].Type(), def.Type)
		}
		layout = append(layout, role, wireType)
		layout = protowire.AppendString(layout, def.Name)
		layout = protowire.AppendString(layout, def.TagFamily)
	}
	return layout, nil
}

func int64Cell(col vectorized.Column, row int) (int64, bool) {
	if col.IsNull(row) {
		return 0, false
	}
	switch c := col.(type) {
	case *vectorized.ConstColumn:
		return c.Int64(), c.Type() == vectorized.ColumnTypeInt64
	case *vectorized.TypedColumn[int64]:
		return c.Data()[row], true
	default:
		return 0, false
	}
}

func appendCell(ctx context.Context, a *data.RecordAppender, col vectorized.Column, row int) error {
	if col.IsNull(row) {
		return a.Append(ctx, []byte{0})
	}
	var value []byte
	switch c := col.(type) {
	case *vectorized.ConstColumn:
		switch c.Type() { //nolint:exhaustive // a ConstColumn only stands for these four types
		case vectorized.ColumnTypeInt64:
			value = binary.LittleEndian.AppendUint64(nil, uint64(c.Int64()))
		case vectorized.ColumnTypeFloat64:
			value = binary.LittleEndian.AppendUint64(nil, math.Float64bits(c.Float64()))
		case vectorized.ColumnTypeString:
			value = convert.StringToBytes(c.Str())
		default:
			value = c.Bytes()
		}
	case *vectorized.TypedColumn[int64]:
		value = binary.LittleEndian.AppendUint64(nil, uint64(c.Data()[row]))
	case *vectorized.TypedColumn[float64]:
		value = binary.LittleEndian.AppendUint64(nil, math.Float64bits(c.Data()[row]))
	case *vectorized.TypedColumn[string]:
		value = convert.StringToBytes(c.Data()[row])
	case *vectorized.TypedColumn[[]byte]:
		value = c.Data()[row]
	case *vectorized.TypedColumn[*modelv1.TagValue]:
		return appendTagValue(ctx, a, c.Data()[row])
	case *vectorized.TypedColumn[*modelv1.FieldValue]:
		return appendFieldValue(ctx, a, c.Data()[row])
	default:
		return fmt.Errorf("%w: %T", ErrUnsupportedColumnType, col)
	}
	return appendValue(ctx, a, nil, value)
}

// appendTagValue writes the protobuf encoding of v. Values that can be large are written from where they are; their
// lengths count only what is written, because proto.Size also counts unknown fields.
func appendTagValue(ctx context.Context, a *data.RecordAppender, v *modelv1.TagValue) error {
	switch value := v.GetValue().(type) {
	case *modelv1.TagValue_Str:
		return appendStr(ctx, a, value.Str.GetValue())
	case *modelv1.TagValue_BinaryData:
		return appendValue(ctx, a, appendLenTag(nil, 6, len(value.BinaryData)), value.BinaryData)
	case *modelv1.TagValue_StrArray:
		size := 0
		for _, s := range value.StrArray.GetValue() {
			size += lenFieldSize(len(s))
		}
		if err := startValue(ctx, a, appendLenTag(nil, 3, size), size); err != nil {
			return err
		}
		for _, s := range value.StrArray.GetValue() {
			if !utf8.ValidString(s) {
				return errInvalidUTF8
			}
			if err := appendAll(ctx, a, appendLenTag(nil, 1, len(s)), convert.StringToBytes(s)); err != nil {
				return err
			}
		}
		return nil
	case *modelv1.TagValue_IntArray:
		return appendInts(ctx, a, value.IntArray.GetValue())
	default:
		return appendMessage(ctx, a, v)
	}
}

func appendFieldValue(ctx context.Context, a *data.RecordAppender, v *modelv1.FieldValue) error {
	switch value := v.GetValue().(type) {
	case *modelv1.FieldValue_Str:
		return appendStr(ctx, a, value.Str.GetValue())
	case *modelv1.FieldValue_BinaryData:
		return appendValue(ctx, a, appendLenTag(nil, 4, len(value.BinaryData)), value.BinaryData)
	default:
		return appendMessage(ctx, a, v)
	}
}

var errInvalidUTF8 = errors.New("string value contains invalid UTF-8")

// appendStr writes a string value, which is field 2 of both TagValue and FieldValue.
func appendStr(ctx context.Context, a *data.RecordAppender, s string) error {
	if !utf8.ValidString(s) {
		return errInvalidUTF8
	}
	if s == "" {
		return appendValue(ctx, a, appendLenTag(nil, 2, 0), nil)
	}
	return appendValue(ctx, a, appendLenTag(appendLenTag(nil, 2, lenFieldSize(len(s))), 1, len(s)), convert.StringToBytes(s))
}

func appendInts(ctx context.Context, a *data.RecordAppender, values []int64) error {
	if len(values) == 0 {
		return appendValue(ctx, a, appendLenTag(nil, 5, 0), nil)
	}
	size := 0
	for _, n := range values {
		size += protowire.SizeVarint(uint64(n))
	}
	if err := startValue(ctx, a, appendLenTag(appendLenTag(nil, 5, lenFieldSize(size)), 1, size), size); err != nil {
		return err
	}
	out := make([]byte, 0, 4<<10)
	for _, n := range values {
		if len(out)+binary.MaxVarintLen64 > cap(out) {
			if err := a.Append(ctx, out); err != nil {
				return err
			}
			out = out[:0]
		}
		out = protowire.AppendVarint(out, uint64(n))
	}
	return a.Append(ctx, out)
}

// appendMessage writes a value that is small whatever its type holds.
func appendMessage(ctx context.Context, a *data.RecordAppender, m proto.Message) error {
	value, err := proto.Marshal(m)
	if err != nil {
		return err
	}
	return appendValue(ctx, a, nil, value)
}

func lenFieldSize(n int) int { return protowire.SizeTag(1) + protowire.SizeBytes(n) }

func appendLenTag(out []byte, field protowire.Number, size int) []byte {
	return protowire.AppendVarint(protowire.AppendTag(out, field, protowire.BytesType), uint64(size))
}

// startValue writes the length of a cell and head, its first bytes. The caller writes the other rest bytes.
func startValue(ctx context.Context, a *data.RecordAppender, head []byte, rest int) error {
	size := len(head) + rest
	if size >= math.MaxInt32 {
		return fmt.Errorf("value of %d bytes is too large", size)
	}
	return appendAll(ctx, a, binary.AppendUvarint(nil, uint64(size)+1), head)
}

func appendValue(ctx context.Context, a *data.RecordAppender, head, rest []byte) error {
	if err := startValue(ctx, a, head, len(rest)); err != nil {
		return err
	}
	return a.Append(ctx, rest)
}

func appendAll(ctx context.Context, a *data.RecordAppender, head, rest []byte) error {
	if err := a.Append(ctx, head); err != nil {
		return err
	}
	return a.Append(ctx, rest)
}
