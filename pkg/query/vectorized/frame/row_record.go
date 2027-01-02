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
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/data"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

var errInvalidUTF8 = errors.New("string value contains invalid UTF-8")

// ValidateRow checks that b has a consistent schema and contains physical row.
func ValidateRow(b *vectorized.RecordBatch, row int) error {
	if b == nil || b.Schema == nil || len(b.Columns) != len(b.Schema.Columns) {
		return errors.New("row record: invalid batch or schema")
	}
	if row < 0 || row >= b.Len {
		return fmt.Errorf("row record: row %d out of range [0, %d)", row, b.Len)
	}
	for i, def := range b.Schema.Columns {
		if b.Columns[i] == nil || row >= b.Columns[i].Len() {
			return fmt.Errorf("row record: column %q has no row %d", def.Name, row)
		}
	}
	return nil
}

// Int64Cell returns the non-null int64 value at row, or false if null or not int64.
func Int64Cell(col vectorized.Column, row int) (int64, bool) {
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

// AppendRowRecord writes one physical row of b as a fragmented row record whose identity block is
// (presence, key, fixed) and whose payload columns match allowRole, without materializing the full record.
// Callers validate b and row before computing the model-specific identity.
func (c Codec) AppendRowRecord(
	ctx context.Context,
	a *data.RecordAppender,
	b *vectorized.RecordBatch,
	row int,
	presence byte,
	key, fixed []byte,
	allowRole func(vectorized.ColumnRole) bool,
) error {
	if a == nil {
		return errors.New("row record: nil appender")
	}
	if len(key) > math.MaxInt32-1-len(fixed) {
		return fmt.Errorf("row record: identity of %d bytes is too large", uint64(1)+uint64(len(key))+uint64(len(fixed)))
	}
	layout, columns, err := c.rowLayout(b, allowRole)
	if err != nil {
		return err
	}
	head := append(binary.AppendUvarint(nil, uint64(1+len(key)+len(fixed))), presence)
	if keyErr := appendAll(ctx, a, head, key); keyErr != nil {
		return keyErr
	}
	if layoutErr := appendAll(ctx, a, binary.AppendUvarint(fixed, uint64(len(layout))), layout); layoutErr != nil {
		return layoutErr
	}
	for _, i := range columns {
		if cellErr := appendRowCell(ctx, a, b.Columns[i], row); cellErr != nil {
			return fmt.Errorf("column %q: %w", b.Schema.Columns[i].Name, cellErr)
		}
	}
	return nil
}

func (c Codec) rowLayout(b *vectorized.RecordBatch, allowRole func(vectorized.ColumnRole) bool) (layout []byte, columns []int, err error) {
	for i, def := range b.Schema.Columns {
		role, roleErr := c.RoleToWire(def.Role)
		if roleErr != nil {
			return nil, nil, roleErr
		}
		if !allowRole(def.Role) {
			continue
		}
		wireType, typeErr := c.TypeToWire(def.Type)
		if typeErr != nil {
			return nil, nil, typeErr
		}
		if b.Columns[i].Type() != def.Type {
			return nil, nil, fmt.Errorf("%w: column %q is %s, not %s", ErrUnsupportedColumnType, def.Name, b.Columns[i].Type(), def.Type)
		}
		columns = append(columns, i)
		layout = append(layout, role, wireType)
		layout = protowire.AppendString(layout, def.Name)
		layout = protowire.AppendString(layout, def.TagFamily)
	}
	if len(layout) > math.MaxInt32 {
		return nil, nil, fmt.Errorf("row record: layout of %d bytes is too large", len(layout))
	}
	return layout, columns, nil
}

func appendRowCell(ctx context.Context, a *data.RecordAppender, col vectorized.Column, row int) error {
	if col.IsNull(row) {
		return a.Append(ctx, []byte{0})
	}
	var value []byte
	switch c := col.(type) {
	case *vectorized.ConstColumn:
		return appendConstCell(ctx, a, c)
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

func appendConstCell(ctx context.Context, a *data.RecordAppender, c *vectorized.ConstColumn) error {
	var value []byte
	switch c.Type() { //nolint:exhaustive // a ConstColumn only carries primitive types
	case vectorized.ColumnTypeInt64:
		value = binary.LittleEndian.AppendUint64(nil, uint64(c.Int64()))
	case vectorized.ColumnTypeFloat64:
		value = binary.LittleEndian.AppendUint64(nil, math.Float64bits(c.Float64()))
	case vectorized.ColumnTypeString:
		value = convert.StringToBytes(c.Str())
	case vectorized.ColumnTypeBytes:
		value = c.Bytes()
	default:
		return fmt.Errorf("%w: %s", ErrUnsupportedColumnType, c.Type())
	}
	return appendValue(ctx, a, nil, value)
}

// appendTagValue writes the protobuf encoding of v. Values that can be large are written from where they are; their
// lengths count only what is written, because proto.Size also counts unknown fields.
func appendTagValue(ctx context.Context, a *data.RecordAppender, v *modelv1.TagValue) error {
	switch value := v.GetValue().(type) {
	case *modelv1.TagValue_Str:
		if value == nil {
			return appendValue(ctx, a, nil, nil)
		}
		return appendStr(ctx, a, value.Str.GetValue())
	case *modelv1.TagValue_BinaryData:
		if value == nil {
			return appendValue(ctx, a, nil, nil)
		}
		return appendValue(ctx, a, appendLenTag(nil, 6, len(value.BinaryData)), value.BinaryData)
	case *modelv1.TagValue_StrArray:
		if value == nil {
			return appendValue(ctx, a, nil, nil)
		}
		return appendStrArray(ctx, a, value.StrArray.GetValue())
	case *modelv1.TagValue_IntArray:
		if value == nil {
			return appendValue(ctx, a, nil, nil)
		}
		return appendInts(ctx, a, value.IntArray.GetValue())
	default:
		return appendMessage(ctx, a, v)
	}
}

func appendFieldValue(ctx context.Context, a *data.RecordAppender, v *modelv1.FieldValue) error {
	switch value := v.GetValue().(type) {
	case *modelv1.FieldValue_Str:
		if value == nil {
			return appendValue(ctx, a, nil, nil)
		}
		return appendStr(ctx, a, value.Str.GetValue())
	case *modelv1.FieldValue_BinaryData:
		if value == nil {
			return appendValue(ctx, a, nil, nil)
		}
		return appendValue(ctx, a, appendLenTag(nil, 4, len(value.BinaryData)), value.BinaryData)
	default:
		return appendMessage(ctx, a, v)
	}
}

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

func appendStrArray(ctx context.Context, a *data.RecordAppender, values []string) error {
	size := 0
	for _, s := range values {
		size += lenFieldSize(len(s))
	}
	if err := startValue(ctx, a, appendLenTag(nil, 3, size), size); err != nil {
		return err
	}
	for _, s := range values {
		if !utf8.ValidString(s) {
			return errInvalidUTF8
		}
		if err := appendAll(ctx, a, appendLenTag(nil, 1, len(s)), convert.StringToBytes(s)); err != nil {
			return err
		}
	}
	return nil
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
