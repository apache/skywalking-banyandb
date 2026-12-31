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
	if a == nil {
		return errors.New("element record: nil appender")
	}
	presence, orderKey, fixed, err := elementIdentity(b, row)
	if err != nil {
		return err
	}
	layout, columns, err := elementLayout(b)
	if err != nil {
		return err
	}
	head := append(binary.AppendUvarint(nil, uint64(1+len(orderKey)+len(fixed))), presence)
	if keyErr := appendAll(ctx, a, head, orderKey); keyErr != nil {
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

func elementIdentity(b *vectorized.RecordBatch, row int) (presence byte, orderKey, fixed []byte, err error) {
	if err = validateRow(b, row); err != nil {
		return 0, nil, nil, err
	}
	var keyPresence, fixedPresence byte
	if orderKey, keyPresence, err = elementOrderKey(b, row); err != nil {
		return 0, nil, nil, err
	}
	if fixedPresence, fixed, err = elementFixedIdentity(b, row); err != nil {
		return 0, nil, nil, err
	}
	if len(orderKey) > math.MaxInt32-1-len(fixed) {
		return 0, nil, nil, fmt.Errorf("element record: identity of %d bytes is too large", uint64(1)+uint64(len(orderKey))+uint64(len(fixed)))
	}
	return keyPresence | fixedPresence, orderKey, fixed, nil
}

func validateRow(b *vectorized.RecordBatch, row int) error {
	if b == nil || b.Schema == nil || len(b.Columns) != len(b.Schema.Columns) {
		return errors.New("element record: invalid batch or schema")
	}
	if row < 0 || row >= b.Len {
		return fmt.Errorf("element record: row %d out of range [0, %d)", row, b.Len)
	}
	for i, def := range b.Schema.Columns {
		if b.Columns[i] == nil || row >= b.Columns[i].Len() {
			return fmt.Errorf("element record: column %q has no row %d", def.Name, row)
		}
	}
	return nil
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
			value, ok := int64Cell(b.Columns[col], row)
			if !ok || def.Type != vectorized.ColumnTypeInt64 || presence&(hasTimestamp<<i) != 0 {
				return 0, nil, fmt.Errorf("element record: identity column %q is null, repeated or not int64", def.Name)
			}
			presence |= hasTimestamp << i
			fixed = binary.LittleEndian.AppendUint64(fixed, uint64(value))
		}
	}
	return presence, fixed, nil
}

// elementLayout encodes the tag columns and returns their indexes.
func elementLayout(b *vectorized.RecordBatch) (layout []byte, columns []int, err error) {
	for i, def := range b.Schema.Columns {
		role, roleErr := roleToWire(def.Role)
		if roleErr != nil {
			return nil, nil, roleErr
		}
		if def.Role != vectorized.RoleTag {
			continue
		}
		wireType, typeErr := typeToWire(def.Type)
		if typeErr != nil {
			return nil, nil, typeErr
		}
		if b.Columns[i].Type() != def.Type {
			return nil, nil, fmt.Errorf("%w: column %q is %s, not %s", baseframe.ErrUnsupportedColumnType, def.Name, b.Columns[i].Type(), def.Type)
		}
		columns = append(columns, i)
		layout = append(layout, role, wireType)
		layout = protowire.AppendString(layout, def.Name)
		layout = protowire.AppendString(layout, def.TagFamily)
	}
	if len(layout) > math.MaxInt32 {
		return nil, nil, fmt.Errorf("element record: layout of %d bytes is too large", len(layout))
	}
	return layout, columns, nil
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

func appendCell(ctx context.Context, a *data.RecordAppender, col vectorized.Column, row int) error {
	if col.IsNull(row) {
		return a.Append(ctx, []byte{0})
	}
	var value []byte
	switch c := col.(type) {
	case *vectorized.ConstColumn:
		switch c.Type() { //nolint:exhaustive // stream only uses int64, string and bytes const columns
		case vectorized.ColumnTypeInt64:
			value = binary.LittleEndian.AppendUint64(nil, uint64(c.Int64()))
		case vectorized.ColumnTypeString:
			value = convert.StringToBytes(c.Str())
		case vectorized.ColumnTypeBytes:
			value = c.Bytes()
		default:
			return fmt.Errorf("%w: %s", baseframe.ErrUnsupportedColumnType, c.Type())
		}
	case *vectorized.TypedColumn[int64]:
		value = binary.LittleEndian.AppendUint64(nil, uint64(c.Data()[row]))
	case *vectorized.TypedColumn[string]:
		value = convert.StringToBytes(c.Data()[row])
	case *vectorized.TypedColumn[[]byte]:
		value = c.Data()[row]
	case *vectorized.TypedColumn[*modelv1.TagValue]:
		return appendTagValue(ctx, a, c.Data()[row])
	default:
		return fmt.Errorf("%w: %T", baseframe.ErrUnsupportedColumnType, col)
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

var errInvalidUTF8 = errors.New("string value contains invalid UTF-8")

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
