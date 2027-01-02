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
	"errors"
	"fmt"
	"math"
	"slices"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/pkg/convert"
)

type preparedStreamTag struct {
	key      string
	value    PreparedTagValue
	size     int
	hasValue bool
}

// StreamElementEncoder writes one canonical public stream.v1.Element protobuf record
// (field 1 element_id, field 2 timestamp, then field 3 tag_families in caller order) into a
// RecordAppender without materializing the full message. Callers begin the record with
// RecordKindStreamElement and finish or abort it.
type StreamElementEncoder struct {
	a         *RecordAppender
	scratch   []preparedStreamTag
	totalSize int
}

// Begin validates the element prefix and writes field 1 (element_id) and field 2 (timestamp).
// a must be an active RecordKindStreamElement appender.
func (e *StreamElementEncoder) Begin(ctx context.Context, a *RecordAppender, elementID string, hasTS bool, sec int64, nanos int32) error {
	return e.begin(ctx, a, elementID, true, hasTS, sec, nanos)
}

func (e *StreamElementEncoder) begin(
	ctx context.Context,
	a *RecordAppender,
	elementID string,
	validateID bool,
	hasTS bool,
	sec int64,
	nanos int32,
) error {
	e.a, e.totalSize = nil, 0
	tsBodySize, prefixSize, err := validateBeginPrefix(a, elementID, validateID, hasTS, sec, nanos)
	if err != nil {
		return err
	}
	if err = a.check(ctx); err != nil {
		return err
	}
	var buf [32]byte
	if err = appendStringField1(ctx, a, elementID, buf[:0]); err != nil {
		return err
	}
	if hasTS {
		out := appendTimestampBody(appendProtoLenTag(buf[:0], 2, tsBodySize), sec, nanos)
		if err = a.Append(ctx, out); err != nil {
			return err
		}
	}
	e.a, e.totalSize = a, prefixSize
	return nil
}

func validateBeginPrefix(a *RecordAppender, elementID string, validateID, hasTS bool, sec int64, nanos int32) (tsBodySize, prefixSize int, err error) {
	if err = checkStreamAppenderKind(a); err != nil {
		return 0, 0, err
	}
	if validateID {
		if err = ValidateStreamElementString("element_id", elementID); err != nil {
			return 0, 0, err
		}
	}
	tsFieldSize := 0
	if hasTS {
		tsBodySize = timestampBodySize(sec, nanos)
		tsFieldSize = protowire.SizeTag(2) + protowire.SizeBytes(tsBodySize)
	}
	prefixSize, ok := protoAddSize(stringField1Size(elementID), tsFieldSize)
	if !ok {
		return 0, 0, fmt.Errorf("stream element: encoded size exceeds maximum protobuf size (%d)", math.MaxInt32)
	}
	return tsBodySize, prefixSize, nil
}

// AppendTagFamily writes one model.v1.TagFamily (field 3) to the active element record.
// tagAt is called for i in [0, count); returning hasValue=false omits field 2 (Tag.value).
func (e *StreamElementEncoder) AppendTagFamily(
	ctx context.Context,
	name string,
	count int,
	tagAt func(i int) (key string, val *modelv1.TagValue, hasValue bool, err error),
) error {
	return e.appendTagFamily(ctx, name, count, true, tagAt)
}

func (e *StreamElementEncoder) appendTagFamily(
	ctx context.Context,
	name string,
	count int,
	validateStrings bool,
	tagAt func(i int) (key string, val *modelv1.TagValue, hasValue bool, err error),
) error {
	if err := e.checkFamilyPreconditions(ctx, name, count, validateStrings, tagAt); err != nil {
		return err
	}
	e.scratch = slices.Grow(e.scratch[:0], count)
	defer func() {
		clear(e.scratch)
		e.scratch = e.scratch[:0]
	}()
	familySize, err := e.prepareFamilyTags(name, count, validateStrings, tagAt)
	if err != nil {
		return err
	}
	familyFieldSize, ok := protoBytesFieldSize(3, familySize)
	if !ok {
		return fmt.Errorf("stream element: tag family %q exceeds maximum protobuf size", name)
	}
	if err = e.addSize(familyFieldSize); err != nil {
		return err
	}
	return e.writeTagFamily(ctx, name, familySize)
}

func (e *StreamElementEncoder) checkFamilyPreconditions(
	ctx context.Context,
	name string,
	count int,
	validateStrings bool,
	tagAt func(i int) (key string, val *modelv1.TagValue, hasValue bool, err error),
) error {
	if e.a == nil {
		return errors.New("stream element: encoder not started")
	}
	if count < 0 {
		return fmt.Errorf("stream element: negative tag count %d", count)
	}
	if count > 0 && tagAt == nil {
		return errors.New("stream element: nil tag callback")
	}
	if err := e.a.check(ctx); err != nil {
		return err
	}
	if validateStrings {
		return ValidateStreamElementString("tag_family", name)
	}
	return nil
}

func (e *StreamElementEncoder) prepareFamilyTags(
	name string,
	count int,
	validateStrings bool,
	tagAt func(i int) (key string, val *modelv1.TagValue, hasValue bool, err error),
) (int, error) {
	familySize := stringField1Size(name)
	for i := range count {
		pt, err := prepareStreamTagEntry(tagAt, i, validateStrings)
		if err != nil {
			return 0, err
		}
		tagFieldSize, ok := protoBytesFieldSize(2, pt.size)
		if !ok {
			return 0, fmt.Errorf("stream element: tag family %q exceeds maximum protobuf size", name)
		}
		if familySize, ok = protoAddSize(familySize, tagFieldSize); !ok {
			return 0, fmt.Errorf("stream element: tag family %q exceeds maximum protobuf size", name)
		}
		e.scratch = append(e.scratch, pt)
	}
	return familySize, nil
}

func (e *StreamElementEncoder) writeTagFamily(ctx context.Context, name string, familySize int) error {
	var buf [32]byte
	if err := e.a.Append(ctx, appendProtoLenTag(buf[:0], 3, familySize)); err != nil {
		return err
	}
	if err := appendStringField1(ctx, e.a, name, buf[:0]); err != nil {
		return err
	}
	for i := range e.scratch {
		if err := appendPreparedStreamTag(ctx, e.a, &e.scratch[i], buf[:0]); err != nil {
			return err
		}
	}
	return nil
}

func (e *StreamElementEncoder) addSize(n int) error {
	total, ok := protoAddSize(e.totalSize, n)
	if !ok {
		return fmt.Errorf("stream element: encoded size exceeds maximum protobuf size (%d)", math.MaxInt32)
	}
	e.totalSize = total
	return nil
}

// AppendStreamElement writes elem into a as a canonical public stream.v1.Element protobuf record
// without materializing the full message. Callers begin the record with RecordKindStreamElement and
// finish or abort it. Unknown fields on elem and its nested messages are not written.
func AppendStreamElement(ctx context.Context, a *RecordAppender, elem *streamv1.Element) error {
	if err := checkStreamAppender(ctx, a); err != nil {
		return err
	}
	if elem == nil {
		return errors.New("stream element: nil element")
	}
	if err := validateStreamElementMetadata(elem); err != nil {
		return err
	}
	var enc StreamElementEncoder
	var sec int64
	var nanos int32
	hasTS := elem.Timestamp != nil
	if hasTS {
		sec, nanos = elem.Timestamp.Seconds, elem.Timestamp.Nanos
	}
	if err := enc.begin(ctx, a, elem.ElementId, false, hasTS, sec, nanos); err != nil {
		return err
	}
	for _, tf := range elem.TagFamilies {
		if err := appendProtoTagFamily(ctx, &enc, tf); err != nil {
			return err
		}
	}
	return nil
}

func checkStreamAppenderKind(a *RecordAppender) error {
	if a == nil {
		return errors.New("stream element: nil appender")
	}
	if a.kind != RecordKindStreamElement {
		return fmt.Errorf("stream element: expected %v record, got %v", RecordKindStreamElement, a.kind)
	}
	return nil
}

func checkStreamAppender(ctx context.Context, a *RecordAppender) error {
	if err := checkStreamAppenderKind(a); err != nil {
		return err
	}
	return a.check(ctx)
}

func appendProtoTagFamily(ctx context.Context, enc *StreamElementEncoder, tf *modelv1.TagFamily) error {
	if tf == nil {
		return enc.appendTagFamily(ctx, "", 0, false, nil)
	}
	return enc.appendTagFamily(ctx, tf.Name, len(tf.Tags), false, func(i int) (string, *modelv1.TagValue, bool, error) {
		tag := tf.Tags[i]
		if tag == nil {
			return "", nil, false, nil
		}
		return tag.Key, tag.Value, tag.Value != nil, nil
	})
}

func validateStreamElementMetadata(elem *streamv1.Element) error {
	if err := ValidateStreamElementString("element_id", elem.ElementId); err != nil {
		return err
	}
	for _, tf := range elem.TagFamilies {
		if tf == nil {
			continue
		}
		if err := ValidateStreamElementString("tag_family", tf.Name); err != nil {
			return err
		}
		for _, tag := range tf.Tags {
			if tag == nil {
				continue
			}
			if err := ValidateStreamElementString("tag", tag.Key); err != nil {
				return err
			}
		}
	}
	return nil
}

func prepareStreamTagEntry(
	tagAt func(i int) (key string, val *modelv1.TagValue, hasValue bool, err error),
	i int,
	validateKey bool,
) (preparedStreamTag, error) {
	key, val, hasValue, err := tagAt(i)
	if err != nil {
		return preparedStreamTag{}, err
	}
	if validateKey {
		if err = ValidateStreamElementString("tag", key); err != nil {
			return preparedStreamTag{}, err
		}
	}
	size := stringField1Size(key)
	var tv PreparedTagValue
	if hasValue {
		if tv, err = PrepareTagValue(val); err != nil {
			return preparedStreamTag{}, fmt.Errorf("tag %q: %w", key, err)
		}
		valFieldSize, ok := protoBytesFieldSize(2, tv.Size())
		if !ok {
			return preparedStreamTag{}, fmt.Errorf("stream element: tag %q exceeds maximum protobuf size", key)
		}
		if size, ok = protoAddSize(size, valFieldSize); !ok {
			return preparedStreamTag{}, fmt.Errorf("stream element: tag %q exceeds maximum protobuf size", key)
		}
	}
	return preparedStreamTag{value: tv, key: key, size: size, hasValue: hasValue}, nil
}

func appendPreparedStreamTag(ctx context.Context, a *RecordAppender, pt *preparedStreamTag, buf []byte) error {
	if err := a.Append(ctx, appendProtoLenTag(buf[:0], 2, pt.size)); err != nil {
		return err
	}
	if err := appendStringField1(ctx, a, pt.key, buf[:0]); err != nil {
		return err
	}
	if !pt.hasValue {
		return nil
	}
	if err := a.Append(ctx, appendProtoLenTag(buf[:0], 2, pt.value.Size())); err != nil {
		return err
	}
	return pt.value.AppendTo(ctx, a)
}

// ValidateStreamElementString checks that s fits in a protobuf field-1 string and is valid UTF-8.
func ValidateStreamElementString(field, s string) error {
	if _, ok := protoBytesFieldSize(1, len(s)); !ok {
		return fmt.Errorf("stream element: %s of %d bytes is too large", field, len(s))
	}
	if !utf8.ValidString(s) {
		return fmt.Errorf("stream element: %s contains invalid UTF-8", field)
	}
	return nil
}

func stringField1Size(s string) int {
	if s == "" {
		return 0
	}
	return lenFieldSize(len(s))
}

func appendStringField1(ctx context.Context, a *RecordAppender, s string, buf []byte) error {
	if s == "" {
		return nil
	}
	return appendTwo(ctx, a, appendProtoLenTag(buf[:0], 1, len(s)), convert.StringToBytes(s))
}
