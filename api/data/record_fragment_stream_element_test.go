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
	"bytes"
	"context"
	"errors"
	"math"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

const streamElemCeiling = 256 << 10

type rawStreamElementSink struct {
	buf     []byte
	records [][]byte
}

func (s *rawStreamElementSink) WriteSegment(_ context.Context, _ uint64, kind RecordKind, _ uint64, p []byte) error {
	if kind != RecordKindStreamElement {
		return ErrFragmentUnknownKind
	}
	s.buf = append(s.buf, p...)
	return nil
}

func (s *rawStreamElementSink) EndRecord(_ context.Context, _ uint64, kind RecordKind, _ uint64) error {
	if kind != RecordKindStreamElement {
		return ErrFragmentUnknownKind
	}
	s.records = append(s.records, bytes.Clone(s.buf))
	s.buf = s.buf[:0]
	return nil
}

type streamElemLease struct {
	used  uint64
	limit uint64
}

func (l *streamElemLease) Charge(n uint64) error {
	if l.limit > 0 && l.used+n > l.limit {
		return errors.New("budget exceeded")
	}
	l.used += n
	return nil
}

func (l *streamElemLease) Refund(n uint64) {
	if n >= l.used {
		l.used = 0
		return
	}
	l.used -= n
}

func (l *streamElemLease) Limit() uint64 { return l.limit }
func (l *streamElemLease) Used() uint64  { return l.used }
func (l *streamElemLease) Owner() any    { return l }

func newStreamElemWriter(t *testing.T) *FragmentWriter {
	t.Helper()
	w, err := NewFragmentWriter(FragmentWriterConfig{MaxMessageBytes: streamElemCeiling})
	require.NoError(t, err)
	return w
}

func sendStreamElem(
	t *testing.T,
	ctx context.Context,
	w *FragmentWriter,
	write func(context.Context, *RecordAppender) error,
	receive func(RecordFragment) error,
) error {
	t.Helper()
	a, err := w.BeginRecord(ctx, RecordKindStreamElement, func(_ context.Context, f RecordFragment) error {
		return receive(f)
	})
	if err != nil {
		return err
	}
	defer a.Abort()
	if err = write(ctx, a); err != nil {
		return err
	}
	return a.Finish(ctx)
}

func encodeStreamElemBytes(t *testing.T, elem *streamv1.Element) ([]byte, int) {
	t.Helper()
	sink := &rawStreamElementSink{}
	receiver, err := NewFragmentReceiver(t.Context(), FragmentValidatorConfig{
		MaxActiveRecords: 1,
		MaxDataBytes:     streamElemCeiling,
	}, sink)
	require.NoError(t, err)
	defer receiver.Close()
	messages := 0
	require.NoError(t, sendStreamElem(t, t.Context(), newStreamElemWriter(t), func(ctx context.Context, a *RecordAppender) error {
		return AppendStreamElement(ctx, a, elem)
	}, func(f RecordFragment) error {
		envelope, encodeErr := f.AppendEncoded(nil)
		require.NoError(t, encodeErr)
		require.LessOrEqual(t, len(envelope), streamElemCeiling)
		messages++
		return receiver.Receive(t.Context(), envelope)
	}))
	require.NoError(t, receiver.Finish())
	require.Len(t, sink.records, 1)
	return sink.records[0], messages
}

func TestPrepareTagValueAllVariantsAndEdgeCases(t *testing.T) {
	values := []*modelv1.TagValue{
		nil,
		{},
		{Value: &modelv1.TagValue_Null{Null: structpb.NullValue_NULL_VALUE}},
		{Value: &modelv1.TagValue_Null{Null: structpb.NullValue(-1)}},
		{Value: (*modelv1.TagValue_Null)(nil)},
		{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "svc"}}},
		{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: ""}}},
		{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: strings.Repeat("é", 128)}}},
		{Value: &modelv1.TagValue_Str{Str: nil}},
		{Value: (*modelv1.TagValue_Str)(nil)},
		{Value: &modelv1.TagValue_StrArray{StrArray: &modelv1.StrArray{Value: []string{"a", "", "b"}}}},
		{Value: &modelv1.TagValue_StrArray{StrArray: &modelv1.StrArray{}}},
		{Value: &modelv1.TagValue_StrArray{StrArray: nil}},
		{Value: (*modelv1.TagValue_StrArray)(nil)},
		{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: 0}}},
		{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: -7}}},
		{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: math.MinInt64}}},
		{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: math.MaxInt64}}},
		{Value: &modelv1.TagValue_Int{Int: nil}},
		{Value: (*modelv1.TagValue_Int)(nil)},
		{Value: &modelv1.TagValue_IntArray{IntArray: &modelv1.IntArray{Value: []int64{0, -1, math.MinInt64, math.MaxInt64, 128}}}},
		{Value: &modelv1.TagValue_IntArray{IntArray: &modelv1.IntArray{Value: make([]int64, 9000)}}},
		{Value: &modelv1.TagValue_IntArray{IntArray: &modelv1.IntArray{}}},
		{Value: &modelv1.TagValue_IntArray{IntArray: nil}},
		{Value: (*modelv1.TagValue_IntArray)(nil)},
		{Value: &modelv1.TagValue_BinaryData{BinaryData: []byte{0, 1, 2}}},
		{Value: &modelv1.TagValue_BinaryData{BinaryData: []byte{}}},
		{Value: &modelv1.TagValue_BinaryData{}},
		{Value: (*modelv1.TagValue_BinaryData)(nil)},
		{Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(time.Unix(0, 0))}},
		{Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(time.Unix(0, -1))}},
		{Value: &modelv1.TagValue_Timestamp{Timestamp: &timestamppb.Timestamp{Seconds: -1, Nanos: -1}}},
		{Value: &modelv1.TagValue_Timestamp{Timestamp: &timestamppb.Timestamp{Seconds: math.MinInt64, Nanos: math.MinInt32}}},
		{Value: &modelv1.TagValue_Timestamp{Timestamp: nil}},
		{Value: (*modelv1.TagValue_Timestamp)(nil)},
	}
	w := newStreamElemWriter(t)
	for i, v := range values {
		tv, err := PrepareTagValue(v)
		require.NoError(t, err, "case %d", i)
		var raw []byte
		require.NoError(t, sendStreamElem(t, t.Context(), w, tv.AppendTo, func(f RecordFragment) error {
			raw = append(raw, f.Data...)
			return nil
		}), "case %d", i)
		require.Len(t, raw, tv.Size(), "case %d", i)

		wantWire, err := proto.Marshal(v)
		require.NoError(t, err, "case %d", i)
		require.True(t, bytes.Equal(wantWire, raw), "case %d: got %x want %x", i, raw, wantWire)
	}

	var zero PreparedTagValue
	require.Zero(t, zero.Size())
	require.Error(t, zero.AppendTo(t.Context(), nil))

	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	a, err := w.BeginRecord(t.Context(), RecordKindStreamElement, func(context.Context, RecordFragment) error { return nil })
	require.NoError(t, err)
	require.ErrorIs(t, zero.AppendTo(canceledCtx, a), context.Canceled)
	require.ErrorIs(t, zero.AppendTo(t.Context(), a), context.Canceled)
	a.Abort()

	a2, err := w.BeginRecord(t.Context(), RecordKindStreamElement, func(context.Context, RecordFragment) error { return nil })
	require.NoError(t, err)
	a2.Abort()
	require.ErrorIs(t, zero.AppendTo(t.Context(), a2), ErrRecordClosed)
}

func TestStreamElementDropsUnknownFieldsUniformly(t *testing.T) {
	unknown := []byte{0xf8, 0x07, 1}
	hugeUnknown := protowire.AppendTag(nil, 100, protowire.BytesType)
	hugeUnknown = protowire.AppendBytes(hugeUnknown, bytes.Repeat([]byte("u"), 4<<20))

	strVal := &modelv1.Str{Value: "abc"}
	strVal.ProtoReflect().SetUnknown(unknown)
	strArr := &modelv1.StrArray{Value: []string{"x", "y"}}
	strArr.ProtoReflect().SetUnknown(unknown)
	intVal := &modelv1.Int{Value: 42}
	intVal.ProtoReflect().SetUnknown(hugeUnknown)
	intArr := &modelv1.IntArray{Value: []int64{1, -2}}
	intArr.ProtoReflect().SetUnknown(unknown)
	tsVal := timestamppb.New(time.Unix(10, 5))
	tsVal.ProtoReflect().SetUnknown(unknown)

	tagValues := []*modelv1.TagValue{
		{Value: &modelv1.TagValue_Null{Null: structpb.NullValue_NULL_VALUE}},
		{Value: &modelv1.TagValue_Str{Str: strVal}},
		{Value: &modelv1.TagValue_StrArray{StrArray: strArr}},
		{Value: &modelv1.TagValue_Int{Int: intVal}},
		{Value: &modelv1.TagValue_IntArray{IntArray: intArr}},
		{Value: &modelv1.TagValue_BinaryData{BinaryData: []byte("bin")}},
		{Value: &modelv1.TagValue_Timestamp{Timestamp: tsVal}},
	}
	tags := make([]*modelv1.Tag, 0, len(tagValues))
	for i, tv := range tagValues {
		tv.ProtoReflect().SetUnknown(unknown)
		tag := &modelv1.Tag{Key: string(rune('a' + i)), Value: tv}
		tag.ProtoReflect().SetUnknown(unknown)
		tags = append(tags, tag)
	}
	tf := &modelv1.TagFamily{Name: "fam", Tags: tags}
	tf.ProtoReflect().SetUnknown(unknown)
	elemTS := timestamppb.New(time.Unix(100, 200))
	elemTS.ProtoReflect().SetUnknown(unknown)
	elem := &streamv1.Element{
		ElementId:   "000000000000002a",
		Timestamp:   elemTS,
		TagFamilies: []*modelv1.TagFamily{tf},
	}
	elem.ProtoReflect().SetUnknown(unknown)

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	raw, _ := encodeStreamElemBytes(t, elem)
	runtime.ReadMemStats(&after)
	require.Less(t, len(raw), 1024)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(2*streamElemCeiling))

	got := &streamv1.Element{}
	require.NoError(t, proto.Unmarshal(raw, got))
	require.Empty(t, got.ProtoReflect().GetUnknown())
	require.Equal(t, elem.ElementId, got.ElementId)
	require.Equal(t, int64(100), got.Timestamp.Seconds)
	require.Equal(t, int32(200), got.Timestamp.Nanos)
	require.Equal(t, "abc", got.TagFamilies[0].Tags[1].Value.GetStr().GetValue())
	require.Equal(t, []string{"x", "y"}, got.TagFamilies[0].Tags[2].Value.GetStrArray().GetValue())
	require.Equal(t, int64(42), got.TagFamilies[0].Tags[3].Value.GetInt().GetValue())
	require.Equal(t, []int64{1, -2}, got.TagFamilies[0].Tags[4].Value.GetIntArray().GetValue())
	require.Equal(t, []byte("bin"), got.TagFamilies[0].Tags[5].Value.GetBinaryData())
	require.Equal(t, int64(10), got.TagFamilies[0].Tags[6].Value.GetTimestamp().GetSeconds())
}

func TestAppendStreamElementProtoEdgeCasesAndWireOrder(t *testing.T) {
	cases := map[string]*streamv1.Element{
		"empty element": {},
		"nil timestamp and nil or empty entries": {
			ElementId: "abc",
			TagFamilies: []*modelv1.TagFamily{
				nil,
				{},
				{Name: "f", Tags: []*modelv1.Tag{nil, {}, {Key: "no_val"}, {Key: "empty_val", Value: &modelv1.TagValue{}}}},
			},
		},
		"zero timestamp": {
			ElementId: "0000000000000001",
			Timestamp: &timestamppb.Timestamp{},
		},
		"negative timestamp nanos": {
			ElementId: "0000000000000002",
			Timestamp: &timestamppb.Timestamp{Seconds: -1, Nanos: -1},
			TagFamilies: []*modelv1.TagFamily{
				{Name: "f1", Tags: []*modelv1.Tag{{Key: "k1", Value: &modelv1.TagValue{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: 1}}}}}},
				{Name: "f2", Tags: []*modelv1.Tag{{Key: "k2", Value: &modelv1.TagValue{Value: &modelv1.TagValue_Null{}}}}},
			},
		},
	}
	for name, elem := range cases {
		t.Run(name, func(t *testing.T) {
			raw, _ := encodeStreamElemBytes(t, elem)
			got := &streamv1.Element{}
			require.NoError(t, proto.Unmarshal(raw, got))
			wantWire, err := proto.Marshal(elem)
			require.NoError(t, err)
			want := &streamv1.Element{}
			require.NoError(t, proto.Unmarshal(wantWire, want))
			require.True(t, proto.Equal(want, got))

			if name == "negative timestamp nanos" {
				var fields []protowire.Number
				for rem := raw; len(rem) > 0; {
					num, typ, n := protowire.ConsumeTag(rem)
					require.Greater(t, n, 0)
					fields = append(fields, num)
					m := protowire.ConsumeFieldValue(num, typ, rem[n:])
					require.Greater(t, m, 0)
					rem = rem[n+m:]
				}
				require.Equal(t, []protowire.Number{1, 2, 3, 3}, fields)
			}
		})
	}
}

func TestAppendStreamElementLargeAndBoundedAllocations(t *testing.T) {
	const largeSize = 8 << 20
	ints := make([]int64, largeSize/10)
	for i := range ints {
		ints[i] = -1
	}
	manyStrings := slices.Repeat([]string{strings.Repeat("s", 80)}, 100_000)

	smallTags := make([]*modelv1.Tag, 0, 51)
	for i := range 50 {
		smallTags = append(smallTags, &modelv1.Tag{
			Key:   string(rune('A' + i)),
			Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "small"}}},
		})
	}
	cases := map[string]*streamv1.Element{
		"8MiB string": {
			ElementId: "0000000000000001",
			Timestamp: timestamppb.New(time.Unix(1, 0)),
			TagFamilies: []*modelv1.TagFamily{{
				Name: "t",
				Tags: append(slices.Clone(smallTags), &modelv1.Tag{
					Key:   "big",
					Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: strings.Repeat("x", largeSize)}}},
				}),
			}},
		},
		"8MiB binary": {
			ElementId: "0000000000000002",
			Timestamp: timestamppb.New(time.Unix(1, 0)),
			TagFamilies: []*modelv1.TagFamily{{
				Name: "t",
				Tags: []*modelv1.Tag{{Key: "big", Value: &modelv1.TagValue{Value: &modelv1.TagValue_BinaryData{BinaryData: make([]byte, largeSize)}}}},
			}},
		},
		"100k str array": {
			ElementId: "0000000000000003",
			Timestamp: timestamppb.New(time.Unix(1, 0)),
			TagFamilies: []*modelv1.TagFamily{{
				Name: "t",
				Tags: []*modelv1.Tag{{Key: "arr", Value: &modelv1.TagValue{Value: &modelv1.TagValue_StrArray{StrArray: &modelv1.StrArray{Value: manyStrings}}}}},
			}},
		},
		"800k int array": {
			ElementId: "0000000000000004",
			Timestamp: timestamppb.New(time.Unix(1, 0)),
			TagFamilies: []*modelv1.TagFamily{{
				Name: "t",
				Tags: []*modelv1.Tag{{Key: "arr", Value: &modelv1.TagValue{Value: &modelv1.TagValue_IntArray{IntArray: &modelv1.IntArray{Value: ints}}}}},
			}},
		},
		"oversized element ID and metadata": {
			ElementId: strings.Repeat("e", streamElemCeiling+4096),
			Timestamp: timestamppb.New(time.Unix(10, 5)),
			TagFamilies: []*modelv1.TagFamily{{
				Name: strings.Repeat("f", streamElemCeiling+4096),
				Tags: []*modelv1.Tag{{Key: strings.Repeat("k", streamElemCeiling+4096), Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "v"}}}}},
			}},
		},
	}

	w := newStreamElemWriter(t)
	for name, elem := range cases {
		t.Run(name, func(t *testing.T) {
			raw, messages := encodeStreamElemBytes(t, elem)
			if name == "8MiB string" {
				require.LessOrEqual(t, messages, largeSize/streamElemCeiling+2)
			}
			got := &streamv1.Element{}
			require.NoError(t, proto.Unmarshal(raw, got))
			require.True(t, proto.Equal(elem, got))

			sent := 0
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			require.NoError(t, sendStreamElem(t, t.Context(), w, func(ctx context.Context, a *RecordAppender) error {
				return AppendStreamElement(ctx, a, elem)
			}, func(f RecordFragment) error {
				sent += len(f.Data)
				return nil
			}))
			runtime.ReadMemStats(&after)
			require.Equal(t, len(raw), sent)
			require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(2*streamElemCeiling))
		})
	}

	t.Run("20k small tags zero per-tag value allocs", func(t *testing.T) {
		tags := make([]*modelv1.Tag, 20_000)
		for i := range tags {
			switch i % 3 {
			case 0:
				tags[i] = &modelv1.Tag{Key: "n", Value: &modelv1.TagValue{Value: &modelv1.TagValue_Null{}}}
			case 1:
				tags[i] = &modelv1.Tag{Key: "i", Value: &modelv1.TagValue{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: int64(i)}}}}
			default:
				tags[i] = &modelv1.Tag{Key: "t", Value: &modelv1.TagValue{Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(time.Unix(int64(i), 1))}}}
			}
		}
		elem := &streamv1.Element{
			ElementId:   "0000000000000099",
			Timestamp:   timestamppb.New(time.Unix(1, 0)),
			TagFamilies: []*modelv1.TagFamily{{Name: "f", Tags: tags}},
		}
		// Measure allocations across 20k small tags; per-tag heap allocations must stay near zero.
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		require.NoError(t, sendStreamElem(t, t.Context(), w, func(ctx context.Context, a *RecordAppender) error {
			return AppendStreamElement(ctx, a, elem)
		}, func(RecordFragment) error { return nil }))
		runtime.ReadMemStats(&after)
		// Only one scratch slice allocation (~20k * 56B) + small writer overhead; no per-tag proto.Marshal allocs.
		require.Less(t, after.Mallocs-before.Mallocs, uint64(200))
	})
}

func TestAppendStreamElementErrorsAndLifecycle(t *testing.T) {
	require.Error(t, AppendStreamElement(t.Context(), nil, &streamv1.Element{}))
	var unstarted StreamElementEncoder
	require.Error(t, unstarted.AppendTagFamily(t.Context(), "f", 0, nil))

	for name, elem := range map[string]*streamv1.Element{
		"nil element":         nil,
		"invalid element_id":  {ElementId: "\xff"},
		"invalid family name": {TagFamilies: []*modelv1.TagFamily{{Name: "\xff"}}},
		"invalid tag key":     {TagFamilies: []*modelv1.TagFamily{{Name: "f", Tags: []*modelv1.Tag{{Key: "\xff"}}}}},
	} {
		t.Run("pre-write "+name, func(t *testing.T) {
			require.Error(t, sendStreamElem(t, t.Context(), newStreamElemWriter(t), func(ctx context.Context, a *RecordAppender) error {
				return AppendStreamElement(ctx, a, elem)
			}, func(RecordFragment) error {
				t.Fatal("nothing may be sent")
				return nil
			}))
		})
	}

	badStr := &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "\xff"}}}
	badArr := &modelv1.TagValue{Value: &modelv1.TagValue_StrArray{StrArray: &modelv1.StrArray{Value: []string{"\xff"}}}}
	hugeArr := &modelv1.TagValue{Value: &modelv1.TagValue_StrArray{StrArray: &modelv1.StrArray{
		Value: slices.Repeat([]string{strings.Repeat("x", 1<<20)}, 2048),
	}}}
	for name, tc := range map[string]struct {
		val     *modelv1.TagValue
		wantErr string
	}{
		"invalid str value":   {val: badStr, wantErr: "invalid UTF-8"},
		"invalid str array":   {val: badArr, wantErr: "invalid UTF-8"},
		"oversized str array": {val: hugeArr, wantErr: "value of 2147491840 bytes is too large"},
	} {
		t.Run("payload "+name, func(t *testing.T) {
			elem := &streamv1.Element{TagFamilies: []*modelv1.TagFamily{{Name: "f", Tags: []*modelv1.Tag{{Key: "k", Value: tc.val}}}}}
			err := sendStreamElem(t, t.Context(), newStreamElemWriter(t), func(ctx context.Context, a *RecordAppender) error {
				return AppendStreamElement(ctx, a, elem)
			}, func(RecordFragment) error { return nil })
			require.ErrorContains(t, err, tc.wantErr)
		})
	}

	t.Run("encoder preconditions, reuse, scratch clearing, and cumulative element size", func(t *testing.T) {
		w := newStreamElemWriter(t)
		var enc StreamElementEncoder

		wrongKind, err := w.BeginRecord(t.Context(), RecordKindNativeStreamElement, func(context.Context, RecordFragment) error { return nil })
		require.NoError(t, err)
		defer wrongKind.Abort()
		require.ErrorContains(t, enc.Begin(t.Context(), wrongKind, "id", false, 0, 0), "expected")
		require.ErrorContains(t, AppendStreamElement(t.Context(), wrongKind, &streamv1.Element{}), "expected")

		a, err := w.BeginRecord(t.Context(), RecordKindStreamElement, func(context.Context, RecordFragment) error { return nil })
		require.NoError(t, err)
		defer a.Abort()
		require.Error(t, enc.AppendTagFamily(t.Context(), "family", 0, nil))
		require.NoError(t, enc.Begin(t.Context(), a, "id", false, 0, 0))
		require.ErrorContains(t, enc.AppendTagFamily(t.Context(), "family", -1, nil), "negative tag count")
		require.ErrorContains(t, enc.AppendTagFamily(t.Context(), "family", 1, nil), "nil tag callback")

		// Write a large family then a small family and verify all backing scratch slots are cleared for GC.
		val := &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "payload"}}}
		require.NoError(t, enc.AppendTagFamily(t.Context(), "large", 16, func(int) (string, *modelv1.TagValue, bool, error) {
			return "k", val, true, nil
		}))
		require.NoError(t, enc.AppendTagFamily(t.Context(), "small", 1, func(int) (string, *modelv1.TagValue, bool, error) {
			return "k0", val, true, nil
		}))
		require.Empty(t, enc.scratch)
		for _, slot := range enc.scratch[:cap(enc.scratch)] {
			require.Zero(t, slot)
		}

		// A failed Begin on a reused encoder must clear prior appender state.
		require.Error(t, enc.Begin(t.Context(), nil, "id", false, 0, 0))
		require.ErrorContains(t, enc.AppendTagFamily(t.Context(), "family", 0, nil), "encoder not started")

		// Re-begin and verify cumulative MaxInt32 guard + overflow-free size helper boundary.
		require.NoError(t, enc.Begin(t.Context(), a, "id", false, 0, 0))
		enc.totalSize = math.MaxInt32 - 4
		err = enc.AppendTagFamily(t.Context(), "family", 0, nil)
		require.ErrorContains(t, err, "exceeds maximum protobuf size")
		_, ok := protoBytesFieldSize(1, math.MaxInt32-4)
		require.False(t, ok)
		_, ok = protoAddSize(math.MaxInt32-4, 4)
		require.False(t, ok)
	})

	t.Run("canceled context and closed appender fail even for empty element", func(t *testing.T) {
		w := newStreamElemWriter(t)
		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()
		a, err := w.BeginRecord(t.Context(), RecordKindStreamElement, func(context.Context, RecordFragment) error { return nil })
		require.NoError(t, err)
		require.ErrorIs(t, AppendStreamElement(canceledCtx, a, &streamv1.Element{}), context.Canceled)
		a.Abort()

		a2, err := w.BeginRecord(t.Context(), RecordKindStreamElement, func(context.Context, RecordFragment) error { return nil })
		require.NoError(t, err)
		a2.Abort()
		require.ErrorIs(t, AppendStreamElement(t.Context(), a2, &streamv1.Element{}), ErrRecordClosed)
	})

	t.Run("emit error mid-record releases budget on abort", func(t *testing.T) {
		lease := &streamElemLease{limit: 2 << 20}
		ctx := query.WithBudgetLease(t.Context(), lease)
		wantErr := errors.New("emit boom")
		elem := &streamv1.Element{
			ElementId: "0000000000000001",
			TagFamilies: []*modelv1.TagFamily{{
				Name: "t",
				Tags: []*modelv1.Tag{{Key: "big", Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: strings.Repeat("x", streamElemCeiling*3)}}}}},
			}},
		}
		calls := 0
		err := sendStreamElem(t, ctx, newStreamElemWriter(t), func(c context.Context, a *RecordAppender) error {
			return AppendStreamElement(c, a, elem)
		}, func(RecordFragment) error {
			calls++
			if calls == 2 {
				return wantErr
			}
			return nil
		})
		require.ErrorIs(t, err, wantErr)
		require.Zero(t, lease.Used())
	})
}
