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

package data

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/convert"
)

var errInvalidUTF8 = errors.New("string value contains invalid UTF-8")

// PreparedTagValue holds the exact protobuf wire length of a TagValue so callers can emit enclosing
// length prefixes before streaming the value without copying large payloads. Callers must not mutate
// the underlying TagValue between PrepareTagValue and AppendTo.
type PreparedTagValue struct {
	value *modelv1.TagValue
	size  int
	inner int
}

// Size returns the exact number of protobuf bytes AppendTo will write.
func (p PreparedTagValue) Size() int { return p.size }

// AppendTo streams the protobuf encoding of the prepared TagValue into a without materializing large values.
func (p PreparedTagValue) AppendTo(ctx context.Context, a *RecordAppender) error {
	if a == nil {
		return errors.New("tag value: nil appender")
	}
	if p.size == 0 {
		return a.check(ctx)
	}
	return appendPreparedTagValue(ctx, a, p.value, p.inner)
}

func appendPreparedTagValue(ctx context.Context, a *RecordAppender, v *modelv1.TagValue, inner int) error {
	var buf [32]byte
	switch value := v.GetValue().(type) {
	case *modelv1.TagValue_Null:
		out := protowire.AppendVarint(protowire.AppendTag(buf[:0], 1, protowire.VarintType), uint64(int64(value.Null)))
		return a.Append(ctx, out)
	case *modelv1.TagValue_Str:
		return appendStrTagBytes(ctx, a, value.Str.GetValue(), buf[:0])
	case *modelv1.TagValue_StrArray:
		return appendStrArrayBytes(ctx, a, value.StrArray.GetValue(), inner, buf[:0])
	case *modelv1.TagValue_Int:
		return appendIntTagBytes(ctx, a, value.Int.GetValue(), inner, buf[:0])
	case *modelv1.TagValue_IntArray:
		return appendIntArrayBytes(ctx, a, value.IntArray.GetValue(), inner, buf[:0])
	case *modelv1.TagValue_BinaryData:
		return appendTwo(ctx, a, appendProtoLenTag(buf[:0], 6, len(value.BinaryData)), value.BinaryData)
	case *modelv1.TagValue_Timestamp:
		out := appendProtoLenTag(buf[:0], 7, inner)
		out = appendTimestampBody(out, value.Timestamp.GetSeconds(), value.Timestamp.GetNanos())
		return a.Append(ctx, out)
	default:
		return fmt.Errorf("tag value: unsupported variant %T", v.GetValue())
	}
}

// PrepareTagValue validates v and computes its exact protobuf wire length without copying large payloads.
// Unknown fields on v and its nested messages are not written and are excluded from Size.
func PrepareTagValue(v *modelv1.TagValue) (PreparedTagValue, error) {
	if v == nil || v.Value == nil {
		return PreparedTagValue{}, nil
	}
	switch value := v.Value.(type) {
	case *modelv1.TagValue_Null:
		return prepareNullTagValue(v, value), nil
	case *modelv1.TagValue_Str:
		return prepareStrTagValue(v, value)
	case *modelv1.TagValue_StrArray:
		return prepareStrArrayTagValue(v, value)
	case *modelv1.TagValue_Int:
		return prepareIntTagValue(v, value), nil
	case *modelv1.TagValue_IntArray:
		return prepareIntArrayTagValue(v, value)
	case *modelv1.TagValue_BinaryData:
		return prepareBinaryTagValue(v, value)
	case *modelv1.TagValue_Timestamp:
		return prepareTimestampTagValue(v, value), nil
	default:
		return PreparedTagValue{}, fmt.Errorf("tag value: unsupported variant %T", v.Value)
	}
}

func prepareNullTagValue(v *modelv1.TagValue, value *modelv1.TagValue_Null) PreparedTagValue {
	if value == nil {
		return PreparedTagValue{}
	}
	size := protowire.SizeTag(1) + protowire.SizeVarint(uint64(int64(value.Null)))
	return PreparedTagValue{value: v, size: size}
}

func prepareStrTagValue(v *modelv1.TagValue, value *modelv1.TagValue_Str) (PreparedTagValue, error) {
	if value == nil {
		return PreparedTagValue{}, nil
	}
	s := value.Str.GetValue()
	if s == "" {
		return PreparedTagValue{value: v, size: protowire.SizeTag(2) + protowire.SizeBytes(0)}, nil
	}
	inner, ok := protoBytesFieldSize(1, len(s))
	if !ok {
		return PreparedTagValue{}, errValueTooLarge(protoBytesFieldTotal(1, len(s)))
	}
	size, ok := protoBytesFieldSize(2, inner)
	if !ok {
		return PreparedTagValue{}, errValueTooLarge(protoBytesFieldTotal(2, inner))
	}
	if !utf8.ValidString(s) {
		return PreparedTagValue{}, errInvalidUTF8
	}
	return PreparedTagValue{value: v, size: size}, nil
}

func prepareStrArrayTagValue(v *modelv1.TagValue, value *modelv1.TagValue_StrArray) (PreparedTagValue, error) {
	if value == nil {
		return PreparedTagValue{}, nil
	}
	values := value.StrArray.GetValue()
	inner := 0
	for _, s := range values {
		add, ok := protoBytesFieldSize(1, len(s))
		if !ok {
			return PreparedTagValue{}, errValueTooLarge(protoBytesFieldTotal(1, len(s)))
		}
		next, ok := protoAddSize(inner, add)
		if !ok {
			return PreparedTagValue{}, errValueTooLarge(uint64(inner) + uint64(add))
		}
		inner = next
	}
	size, ok := protoBytesFieldSize(3, inner)
	if !ok {
		return PreparedTagValue{}, errValueTooLarge(protoBytesFieldTotal(3, inner))
	}
	for _, s := range values {
		if !utf8.ValidString(s) {
			return PreparedTagValue{}, errInvalidUTF8
		}
	}
	return PreparedTagValue{value: v, size: size, inner: inner}, nil
}

func prepareIntTagValue(v *modelv1.TagValue, value *modelv1.TagValue_Int) PreparedTagValue {
	if value == nil {
		return PreparedTagValue{}
	}
	n := value.Int.GetValue()
	inner := 0
	if n != 0 {
		inner = protowire.SizeTag(1) + protowire.SizeVarint(uint64(n))
	}
	size := protowire.SizeTag(4) + protowire.SizeBytes(inner)
	return PreparedTagValue{value: v, size: size, inner: inner}
}

func prepareIntArrayTagValue(v *modelv1.TagValue, value *modelv1.TagValue_IntArray) (PreparedTagValue, error) {
	if value == nil {
		return PreparedTagValue{}, nil
	}
	values := value.IntArray.GetValue()
	if len(values) == 0 {
		return PreparedTagValue{value: v, size: protowire.SizeTag(5) + protowire.SizeBytes(0)}, nil
	}
	inner := 0
	for _, n := range values {
		add := protowire.SizeVarint(uint64(n))
		next, ok := protoAddSize(inner, add)
		if !ok {
			return PreparedTagValue{}, errValueTooLarge(uint64(inner) + uint64(add))
		}
		inner = next
	}
	body, ok := protoBytesFieldSize(1, inner)
	if !ok {
		return PreparedTagValue{}, errValueTooLarge(protoBytesFieldTotal(1, inner))
	}
	size, ok := protoBytesFieldSize(5, body)
	if !ok {
		return PreparedTagValue{}, errValueTooLarge(protoBytesFieldTotal(5, body))
	}
	return PreparedTagValue{value: v, size: size, inner: inner}, nil
}

func prepareBinaryTagValue(v *modelv1.TagValue, value *modelv1.TagValue_BinaryData) (PreparedTagValue, error) {
	if value == nil {
		return PreparedTagValue{}, nil
	}
	size, ok := protoBytesFieldSize(6, len(value.BinaryData))
	if !ok {
		return PreparedTagValue{}, errValueTooLarge(protoBytesFieldTotal(6, len(value.BinaryData)))
	}
	return PreparedTagValue{value: v, size: size}, nil
}

func prepareTimestampTagValue(v *modelv1.TagValue, value *modelv1.TagValue_Timestamp) PreparedTagValue {
	if value == nil {
		return PreparedTagValue{}
	}
	inner := timestampBodySize(value.Timestamp.GetSeconds(), value.Timestamp.GetNanos())
	size := protowire.SizeTag(7) + protowire.SizeBytes(inner)
	return PreparedTagValue{value: v, size: size, inner: inner}
}

func appendStrTagBytes(ctx context.Context, a *RecordAppender, s string, buf []byte) error {
	if s == "" {
		return a.Append(ctx, appendProtoLenTag(buf[:0], 2, 0))
	}
	head := appendProtoLenTag(appendProtoLenTag(buf[:0], 2, lenFieldSize(len(s))), 1, len(s))
	return appendTwo(ctx, a, head, convert.StringToBytes(s))
}

func appendStrArrayBytes(ctx context.Context, a *RecordAppender, values []string, inner int, buf []byte) error {
	if err := a.Append(ctx, appendProtoLenTag(buf[:0], 3, inner)); err != nil {
		return err
	}
	for _, s := range values {
		if err := appendTwo(ctx, a, appendProtoLenTag(buf[:0], 1, len(s)), convert.StringToBytes(s)); err != nil {
			return err
		}
	}
	return nil
}

func appendIntTagBytes(ctx context.Context, a *RecordAppender, n int64, inner int, buf []byte) error {
	out := appendProtoLenTag(buf[:0], 4, inner)
	if n != 0 {
		out = protowire.AppendVarint(protowire.AppendTag(out, 1, protowire.VarintType), uint64(n))
	}
	return a.Append(ctx, out)
}

func appendIntArrayBytes(ctx context.Context, a *RecordAppender, values []int64, inner int, buf []byte) error {
	if len(values) == 0 {
		return a.Append(ctx, appendProtoLenTag(buf[:0], 5, 0))
	}
	head := appendProtoLenTag(appendProtoLenTag(buf[:0], 5, lenFieldSize(inner)), 1, inner)
	if err := a.Append(ctx, head); err != nil {
		return err
	}
	var chunk [4 << 10]byte
	out := chunk[:0]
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

func timestampBodySize(sec int64, nanos int32) int {
	size := 0
	if sec != 0 {
		size += protowire.SizeTag(1) + protowire.SizeVarint(uint64(sec))
	}
	if nanos != 0 {
		size += protowire.SizeTag(2) + protowire.SizeVarint(uint64(int64(nanos)))
	}
	return size
}

func appendTimestampBody(out []byte, sec int64, nanos int32) []byte {
	if sec != 0 {
		out = protowire.AppendVarint(protowire.AppendTag(out, 1, protowire.VarintType), uint64(sec))
	}
	if nanos != 0 {
		out = protowire.AppendVarint(protowire.AppendTag(out, 2, protowire.VarintType), uint64(int64(nanos)))
	}
	return out
}

func lenFieldSize(n int) int { return protowire.SizeTag(1) + protowire.SizeBytes(n) }

func errValueTooLarge(size uint64) error {
	return fmt.Errorf("value of %d bytes is too large", size)
}

func protoBytesFieldTotal(field protowire.Number, n int) uint64 {
	return uint64(protowire.SizeTag(field)) + uint64(protowire.SizeVarint(uint64(n))) + uint64(n)
}

func protoBytesFieldSize(field protowire.Number, n int) (int, bool) {
	if n < 0 || n >= math.MaxInt32 {
		return 0, false
	}
	total := protoBytesFieldTotal(field, n)
	if total >= math.MaxInt32 {
		return 0, false
	}
	return int(total), true
}

func protoAddSize(base, add int) (int, bool) {
	if base < 0 || add < 0 {
		return 0, false
	}
	total := uint64(base) + uint64(add)
	if total >= math.MaxInt32 {
		return 0, false
	}
	return int(total), true
}

func appendProtoLenTag(out []byte, field protowire.Number, size int) []byte {
	return protowire.AppendVarint(protowire.AppendTag(out, field, protowire.BytesType), uint64(size))
}

func appendTwo(ctx context.Context, a *RecordAppender, head, rest []byte) error {
	if err := a.Append(ctx, head); err != nil {
		return err
	}
	return a.Append(ctx, rest)
}
