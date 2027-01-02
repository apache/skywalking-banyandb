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
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/data"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	baseframe "github.com/apache/skywalking-banyandb/pkg/query/vectorized/frame"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
)

const elementCeiling = 256 << 10

// elementRow is one reassembled element. A nil cell is null.
type elementRow struct {
	columns []vectorized.ColumnDef
	cells   [][]byte
	id      ElementIdentity
}

// elementCollector copies the elements it receives. fail names the call that returns an error.
type elementCollector struct {
	fail       string
	rows       []elementRow
	cur        elementRow
	identities int
	discard    bool
}

var errHandler = errors.New("handler failed")

func (c *elementCollector) Identity(_ context.Context, id ElementIdentity) error {
	c.identities++
	if id.OrderKey != nil {
		id.OrderKey = append([]byte{}, id.OrderKey...)
	}
	c.cur = elementRow{id: id}
	return c.errAt("identity")
}

func (c *elementCollector) Cell(_ context.Context, def vectorized.ColumnDef, size int) error {
	var cell []byte
	if size >= 0 {
		cell = []byte{}
	}
	def.Name, def.TagFamily = strings.Clone(def.Name), strings.Clone(def.TagFamily)
	c.cur.columns = append(c.cur.columns, def)
	c.cur.cells = append(c.cur.cells, cell)
	return c.errAt("cell")
}

func (c *elementCollector) CellData(_ context.Context, p []byte) error {
	if c.discard {
		return nil
	}
	last := len(c.cur.cells) - 1
	c.cur.cells[last] = append(c.cur.cells[last], p...)
	return c.errAt("data")
}

func (c *elementCollector) EndElement(context.Context) error {
	c.rows = append(c.rows, c.cur)
	return c.errAt("end")
}

func (c *elementCollector) errAt(call string) error {
	if c.fail == call {
		return errHandler
	}
	return nil
}

// sendElement fragments one row under the ceiling and passes each fragment to receive.
func sendElement(t *testing.T, w *data.FragmentWriter, b *vectorized.RecordBatch, row int, receive func(data.RecordFragment) error) error {
	t.Helper()
	a, err := w.BeginRecord(t.Context(), data.RecordKindNativeStreamElement, func(_ context.Context, f data.RecordFragment) error {
		return receive(f)
	})
	require.NoError(t, err)
	defer a.Abort()
	if err = AppendElement(t.Context(), a, b, row); err != nil {
		return err
	}
	return a.Finish(t.Context())
}

func newElementWriter(t *testing.T) *data.FragmentWriter {
	t.Helper()
	w, err := data.NewFragmentWriter(data.FragmentWriterConfig{MaxMessageBytes: elementCeiling})
	require.NoError(t, err)
	return w
}

// encodeElement returns the whole record of a row.
func encodeElement(t *testing.T, b *vectorized.RecordBatch, row int) []byte {
	t.Helper()
	var out []byte
	require.NoError(t, sendElement(t, newElementWriter(t), b, row, func(f data.RecordFragment) error {
		out = append(out, f.Data...)
		return nil
	}))
	return out
}

func readElement(ctx context.Context, r *ElementReader, record []byte, segment int) error {
	for offset := 0; offset < len(record); offset += segment {
		p := record[offset:min(offset+segment, len(record))]
		if err := r.WriteSegment(ctx, 1, data.RecordKindNativeStreamElement, uint64(offset), p); err != nil {
			return err
		}
	}
	return r.EndRecord(ctx, 1, data.RecordKindNativeStreamElement, uint64(len(record)))
}

func elementTagValues() []*modelv1.TagValue {
	return []*modelv1.TagValue{
		strTagValue("svc"), strTagValue(""), strTagValue(strings.Repeat("é", 300)),
		{Value: &modelv1.TagValue_Str{Str: nil}},
		{Value: (*modelv1.TagValue_Str)(nil)},
		{Value: &modelv1.TagValue_BinaryData{BinaryData: []byte{0, 1, 2}}},
		{Value: &modelv1.TagValue_BinaryData{}},
		{Value: (*modelv1.TagValue_BinaryData)(nil)},
		{Value: &modelv1.TagValue_StrArray{StrArray: &modelv1.StrArray{Value: []string{"a", "", "a"}}}},
		{Value: &modelv1.TagValue_StrArray{StrArray: &modelv1.StrArray{}}},
		{Value: (*modelv1.TagValue_StrArray)(nil)},
		{Value: &modelv1.TagValue_IntArray{IntArray: &modelv1.IntArray{Value: []int64{0, -1, math.MaxInt64, 128}}}},
		{Value: &modelv1.TagValue_IntArray{IntArray: &modelv1.IntArray{Value: make([]int64, 9000)}}},
		{Value: &modelv1.TagValue_IntArray{IntArray: &modelv1.IntArray{}}},
		{Value: (*modelv1.TagValue_IntArray)(nil)},
		{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: -7}}},
		{Value: &modelv1.TagValue_Timestamp{Timestamp: &timestamppb.Timestamp{Seconds: 5, Nanos: 6}}},
		{Value: &modelv1.TagValue_Null{Null: structpb.NullValue_NULL_VALUE}},
		{},
	}
}

// elementBatch has one row per tag value and every stream column type, plain and constant. The last row has null tags and order key.
func elementBatch() *vectorized.RecordBatch {
	tags := elementTagValues()
	n := len(tags) + 1
	b := vectorized.NewRecordBatch(vectorized.NewBatchSchema([]vectorized.ColumnDef{
		{Role: vectorized.RoleTimestamp, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleElementID, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleSeriesID, Type: vectorized.ColumnTypeInt64},
		{Name: "any", TagFamily: "a", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeTagValue},
		{Name: "s", TagFamily: "a", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeString},
		{Name: "b", TagFamily: "b", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeBytes},
		{Name: "i", TagFamily: "b", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeInt64},
		{Name: "cs", TagFamily: "b", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeString},
		{Name: "cb", TagFamily: "b", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeBytes},
		{Name: "ci", TagFamily: "b", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeInt64},
		{Name: "cn", TagFamily: "b", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeString},
		{Name: "ord", Role: vectorized.RoleOrderKey, Type: vectorized.ColumnTypeBytes},
	}), n)
	for i := range n {
		b.Columns[0].(*vectorized.TypedColumn[int64]).Append(int64(100 + i))
		b.Columns[1].(*vectorized.TypedColumn[int64]).Append(vstream.ElementIDToColumn(uint64(math.MaxUint64) - uint64(i)))
		b.Columns[2].(*vectorized.TypedColumn[int64]).Append(vstream.SeriesIDToColumn(uint64(math.MaxInt64) + uint64(i)))
		if i == n-1 {
			for _, col := range []int{3, 4, 5, 6, 11} {
				b.Columns[col].AppendNull()
			}
			continue
		}
		b.Columns[3].(*vectorized.TypedColumn[*modelv1.TagValue]).Append(tags[i])
		b.Columns[4].(*vectorized.TypedColumn[string]).Append(strings.Repeat("s", i))
		b.Columns[5].(*vectorized.TypedColumn[[]byte]).Append(bytes.Repeat([]byte{7}, i))
		b.Columns[6].(*vectorized.TypedColumn[int64]).Append(int64(-i))
		b.Columns[11].(*vectorized.TypedColumn[[]byte]).Append(bytes.Repeat([]byte{byte(i + 1)}, i))
	}
	b.Columns[7] = vectorized.NewConstString("const", n)
	b.Columns[8] = vectorized.NewConstBytes([]byte("cb"), n)
	b.Columns[9] = vectorized.NewConstInt64(-4, n)
	b.Columns[10] = vectorized.NewConstNull(vectorized.ColumnTypeString, n)
	b.Len = n
	return b
}

// wantCell encodes a cell of a decoded columnar frame without the element writer.
func wantCell(t *testing.T, col vectorized.Column, row int) []byte {
	t.Helper()
	if col.IsNull(row) {
		return nil
	}
	switch c := col.(type) {
	case *vectorized.TypedColumn[int64]:
		return binary.LittleEndian.AppendUint64(nil, uint64(c.Data()[row]))
	case *vectorized.TypedColumn[string]:
		return []byte(c.Data()[row])
	case *vectorized.TypedColumn[[]byte]:
		return append([]byte{}, c.Data()[row]...)
	case *vectorized.TypedColumn[*modelv1.TagValue]:
		want, err := proto.Marshal(c.Data()[row])
		require.NoError(t, err)
		return want
	default:
		t.Fatalf("unexpected column %T", col)
		return nil
	}
}

// TestElementRecordMatchesTheColumnarFrame checks that a row reads the same from an element record, wherever its bytes
// are split, as from the columnar frame that carries small rows.
func TestElementRecordMatchesTheColumnarFrame(t *testing.T) {
	b := elementBatch()
	body, err := Encode(b)
	require.NoError(t, err)
	want, err := Decode(body)
	require.NoError(t, err)
	defer want.ReleaseOwners()
	var layout []int
	for i, def := range want.Schema.Columns {
		if def.Role == vectorized.RoleTag {
			layout = append(layout, i)
		}
	}
	for row := range b.Len {
		record := encodeElement(t, b, row)
		for _, segment := range []int{1, 2, 7, 513, len(record)} {
			tracker := vectorized.NewMemoryTracker(1 << 20)
			c := &elementCollector{}
			r := NewElementReader(c, tracker)
			defer r.Close()
			require.NoError(t, readElement(t.Context(), r, record, segment))
			require.Zero(t, tracker.Used())
			require.Len(t, c.rows, 1)
			got := c.rows[0]
			wantID := ElementIdentity{
				Timestamp: int64(100 + row), ElementID: uint64(math.MaxUint64) - uint64(row),
				SeriesID:    uint64(math.MaxInt64) + uint64(row),
				HasOrderKey: true, OrderKeyNull: row == b.Len-1,
				HasTimestamp: true, HasElementID: true, HasSeriesID: true,
			}
			if row < b.Len-1 {
				wantID.OrderKey = bytes.Repeat([]byte{byte(row + 1)}, row)
			}
			require.Equal(t, wantID, got.id)
			require.Len(t, got.columns, len(layout))
			for i, col := range layout {
				require.Equal(t, want.Schema.Columns[col], got.columns[i])
				require.Equal(t, wantCell(t, want.Columns[col], row), got.cells[i], "row %d, column %s", row, got.columns[i].Name)
			}
		}
	}
}

func TestElementRecordOrderKey(t *testing.T) {
	ts := vectorized.ColumnDef{Role: vectorized.RoleTimestamp, Type: vectorized.ColumnTypeInt64}
	ord := vectorized.ColumnDef{Name: "ord", Role: vectorized.RoleOrderKey, Type: vectorized.ColumnTypeBytes}
	makeBatch := func(col vectorized.Column) *vectorized.RecordBatch {
		defs := []vectorized.ColumnDef{ts}
		cols := []vectorized.Column{vectorized.NewConstInt64(9, 1)}
		if col != nil {
			defs = append(defs, ord)
			cols = append(cols, col)
		}
		return &vectorized.RecordBatch{Schema: vectorized.NewBatchSchema(defs), Columns: cols, Len: 1}
	}
	multi := append([]byte{1}, bytes.Repeat([]byte("k"), 5000)...)
	for name, tc := range map[string]struct {
		col  vectorized.Column
		want ElementIdentity
	}{
		"absent": {want: ElementIdentity{Timestamp: 9, HasTimestamp: true}},
		"null": {
			col:  vectorized.NewConstNull(vectorized.ColumnTypeBytes, 1),
			want: ElementIdentity{Timestamp: 9, HasTimestamp: true, HasOrderKey: true, OrderKeyNull: true},
		},
		"empty non-null": {
			col:  vectorized.NewColumnFromSlice(vectorized.ColumnTypeBytes, [][]byte{{}}),
			want: ElementIdentity{Timestamp: 9, HasTimestamp: true, HasOrderKey: true, OrderKey: []byte{}},
		},
		"const key": {
			col:  vectorized.NewConstBytes([]byte{1, 'a'}, 1),
			want: ElementIdentity{Timestamp: 9, HasTimestamp: true, HasOrderKey: true, OrderKey: []byte{1, 'a'}},
		},
		"multi-fragment": {
			col:  vectorized.NewColumnFromSlice(vectorized.ColumnTypeBytes, [][]byte{multi}),
			want: ElementIdentity{Timestamp: 9, HasTimestamp: true, HasOrderKey: true, OrderKey: multi},
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := &elementCollector{}
			r := NewElementReader(c, vectorized.NewMemoryTracker(1<<20))
			defer r.Close()
			require.NoError(t, readElement(t.Context(), r, encodeElement(t, makeBatch(tc.col), 0), 700))
			require.Equal(t, tc.want, c.rows[0].id)
		})
	}
}

// largeElement has fifty small tags before one large tag, plus timestamp, element ID and optional order key.
func largeElement(large *modelv1.TagValue, orderKey []byte) *vectorized.RecordBatch {
	defs := []vectorized.ColumnDef{
		{Role: vectorized.RoleTimestamp, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleElementID, Type: vectorized.ColumnTypeInt64},
	}
	for i := range 51 {
		defs = append(defs, vectorized.ColumnDef{Name: string(rune('A' + i)), TagFamily: "t", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeTagValue})
	}
	if orderKey != nil {
		defs = append(defs, vectorized.ColumnDef{Name: "ord", Role: vectorized.RoleOrderKey, Type: vectorized.ColumnTypeBytes})
	}
	b := vectorized.NewRecordBatch(vectorized.NewBatchSchema(defs), 1)
	b.Columns[0].(*vectorized.TypedColumn[int64]).Append(9)
	b.Columns[1].(*vectorized.TypedColumn[int64]).Append(vstream.ElementIDToColumn(42))
	for i := range 51 {
		v := strTagValue("small")
		if i == 50 {
			v = large
		}
		b.Columns[2+i].(*vectorized.TypedColumn[*modelv1.TagValue]).Append(v)
	}
	if orderKey != nil {
		b.Columns[53].(*vectorized.TypedColumn[[]byte]).Append(orderKey)
	}
	b.Len = 1
	return b
}

const largeSize = 8 << 20

func largeValues() map[string]*modelv1.TagValue {
	ints := make([]int64, largeSize/10)
	for i := range ints {
		ints[i] = -1
	}
	return map[string]*modelv1.TagValue{
		"string": strTagValue(strings.Repeat("x", largeSize)),
		"binary": {Value: &modelv1.TagValue_BinaryData{BinaryData: make([]byte, largeSize)}},
		"string array": {Value: &modelv1.TagValue_StrArray{StrArray: &modelv1.StrArray{
			Value: []string{strings.Repeat("y", largeSize/2), "", strings.Repeat("z", largeSize/2)},
		}}},
		"int array": {Value: &modelv1.TagValue_IntArray{IntArray: &modelv1.IntArray{Value: ints}}},
	}
}

// TestLargeElementIsReadWhileItArrives sends 8 MiB values in 256 KiB messages. The identity and the small tags must be
// read from the first message, and neither side may hold the value.
func TestLargeElementIsReadWhileItArrives(t *testing.T) {
	for name, value := range largeValues() {
		t.Run(name, func(t *testing.T) {
			tracker := vectorized.NewMemoryTracker(32 << 10)
			c := &elementCollector{}
			reader := NewElementReader(c, tracker)
			defer reader.Close()
			receiver, err := data.NewFragmentReceiver(t.Context(), data.FragmentValidatorConfig{MaxActiveRecords: 1, MaxDataBytes: elementCeiling}, reader)
			require.NoError(t, err)
			defer receiver.Close()
			messages := 0
			b := largeElement(value, []byte{1})
			require.NoError(t, sendElement(t, newElementWriter(t), b, 0, func(f data.RecordFragment) error {
				envelope, encodeErr := f.AppendEncoded(nil)
				require.NoError(t, encodeErr)
				require.LessOrEqual(t, len(envelope), elementCeiling)
				require.NoError(t, receiver.Receive(t.Context(), envelope))
				messages++
				if messages == 1 {
					require.Equal(t, []byte{1}, c.cur.id.OrderKey)
					require.Equal(t, uint64(42), c.cur.id.ElementID)
					require.Len(t, c.cur.cells, 51)
				}
				return nil
			}))
			require.NoError(t, receiver.Finish())
			require.LessOrEqual(t, messages, largeSize/elementCeiling+2)
			require.Zero(t, tracker.Used())
			got := &modelv1.TagValue{}
			require.NoError(t, proto.Unmarshal(c.rows[0].cells[50], got))
			require.True(t, proto.Equal(value, got))
		})
	}
	t.Run("oversized order key", func(t *testing.T) {
		bigKey := bytes.Repeat([]byte("k"), elementCeiling+4096)
		tracker := vectorized.NewMemoryTracker(2 << 20)
		c := &elementCollector{}
		reader := NewElementReader(c, tracker)
		defer reader.Close()
		receiver, err := data.NewFragmentReceiver(t.Context(), data.FragmentValidatorConfig{MaxActiveRecords: 1, MaxDataBytes: elementCeiling}, reader)
		require.NoError(t, err)
		defer receiver.Close()
		messages := 0
		require.NoError(t, sendElement(t, newElementWriter(t), largeElement(strTagValue("ok"), bigKey), 0, func(f data.RecordFragment) error {
			envelope, encodeErr := f.AppendEncoded(nil)
			require.NoError(t, encodeErr)
			require.LessOrEqual(t, len(envelope), elementCeiling)
			messages++
			return receiver.Receive(t.Context(), envelope)
		}))
		require.NoError(t, receiver.Finish())
		require.Greater(t, messages, 1)
		require.Equal(t, bigKey, c.rows[0].id.OrderKey)
		require.Zero(t, tracker.Used())
	})
}

func TestLargeElementIsNotCopied(t *testing.T) {
	text := strings.Repeat("x", largeSize)
	batches := map[string]*vectorized.RecordBatch{}
	for name, value := range largeValues() {
		batches["tag "+name] = largeElement(value, nil)
	}
	for name, col := range map[string]vectorized.Column{
		"plain string": vectorized.NewColumnFromSlice(vectorized.ColumnTypeString, []string{text}),
		"plain bytes":  vectorized.NewColumnFromSlice(vectorized.ColumnTypeBytes, [][]byte{[]byte(text)}),
		"const string": vectorized.NewConstString(text, 1),
	} {
		batches[name] = &vectorized.RecordBatch{
			Schema:  vectorized.NewBatchSchema([]vectorized.ColumnDef{{Name: "v", Role: vectorized.RoleTag, Type: col.Type()}}),
			Columns: []vectorized.Column{col}, Len: 1,
		}
	}
	w := newElementWriter(t)
	for name, b := range batches {
		r := NewElementReader(&elementCollector{discard: true}, vectorized.NewMemoryTracker(32<<10))
		var recordID uint64
		sent := 0
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		require.NoError(t, sendElement(t, w, b, 0, func(f data.RecordFragment) error {
			recordID = f.RecordID
			sent += len(f.Data)
			return r.WriteSegment(t.Context(), f.RecordID, f.Kind, f.ByteOffset, f.Data)
		}))
		runtime.ReadMemStats(&after)
		require.NoError(t, r.EndRecord(t.Context(), recordID, data.RecordKindNativeStreamElement, 0))
		r.Close()
		require.Greater(t, sent, largeSize, name)
		require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(2*elementCeiling), name)
	}
}

// The wire format, byte by byte: the round trips cannot tell when both sides change together.
func TestElementRecordBytes(t *testing.T) {
	b := vectorized.NewRecordBatch(vectorized.NewBatchSchema([]vectorized.ColumnDef{
		{Role: vectorized.RoleTimestamp, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleElementID, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleSeriesID, Type: vectorized.ColumnTypeInt64},
		{Name: "svc", TagFamily: "d", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeTagValue},
		{Name: "i", TagFamily: "d", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeInt64},
		{Name: "n", TagFamily: "d", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeString},
		{Name: "ord", Role: vectorized.RoleOrderKey, Type: vectorized.ColumnTypeBytes},
	}), 1)
	b.Columns[0].(*vectorized.TypedColumn[int64]).Append(0x0102)
	b.Columns[1].(*vectorized.TypedColumn[int64]).Append(3)
	b.Columns[2].(*vectorized.TypedColumn[int64]).Append(4)
	b.Columns[3].(*vectorized.TypedColumn[*modelv1.TagValue]).Append(strTagValue("ab"))
	b.Columns[4].(*vectorized.TypedColumn[int64]).Append(-2)
	b.Columns[5].AppendNull()
	b.Columns[6].(*vectorized.TypedColumn[[]byte]).Append([]byte{1, 'k'})
	b.Len = 1
	require.Equal(t, []byte{
		27, hasOrderKey | hasTimestamp | hasElementID | hasSeriesID, 1, 'k', // identity and order key
		2, 1, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, // timestamp, element ID, series ID
		20, wireRoleTag, wireTypeTagValue, 3, 's', 'v', 'c', 1, 'd',
		wireRoleTag, wireTypeInt64, 1, 'i', 1, 'd',
		wireRoleTag, wireTypeString, 1, 'n', 1, 'd', // layout
		7, 0x12, 4, 0x0a, 2, 'a', 'b', // TagValue{str: Str{value: "ab"}}
		9, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
		0,
	}, encodeElement(t, b, 0))
}

// proto.Size counts unknown fields, which the writer leaves out of strings and arrays.
func TestElementRecordDropsUnknownFields(t *testing.T) {
	unknown := []byte{0xf8, 0x07, 1}
	str, ints := &modelv1.Str{Value: "abc"}, &modelv1.IntArray{Value: []int64{1}}
	str.ProtoReflect().SetUnknown(unknown)
	ints.ProtoReflect().SetUnknown(unknown)
	for _, value := range []*modelv1.TagValue{
		{Value: &modelv1.TagValue_Str{Str: str}}, {Value: &modelv1.TagValue_IntArray{IntArray: ints}},
	} {
		value.ProtoReflect().SetUnknown(unknown)
		b := largeElement(strTagValue("next"), nil)
		b.Columns[2].(*vectorized.TypedColumn[*modelv1.TagValue]).SetAt(0, value)
		c := &elementCollector{}
		r := NewElementReader(c, vectorized.NewMemoryTracker(1<<20))
		defer r.Close()
		require.NoError(t, readElement(t.Context(), r, encodeElement(t, b, 0), 64))
		got := &modelv1.TagValue{}
		require.NoError(t, proto.Unmarshal(c.rows[0].cells[0], got))
		require.Equal(t, value.GetStr().GetValue(), got.GetStr().GetValue())
		require.Equal(t, value.GetIntArray().GetValue(), got.GetIntArray().GetValue())
		require.Equal(t, wantCell(t, b.Columns[52], 0), c.rows[0].cells[50])
	}
}

func TestAppendElementRejectsBadRows(t *testing.T) {
	require.Error(t, AppendElement(t.Context(), nil, elementBatch(), 0))
	batch := func(def vectorized.ColumnDef, col vectorized.Column) *vectorized.RecordBatch {
		return &vectorized.RecordBatch{Schema: vectorized.NewBatchSchema([]vectorized.ColumnDef{def}), Columns: []vectorized.Column{col}, Len: 1}
	}
	tag := vectorized.ColumnDef{Name: "t", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeString}
	for name, tc := range map[string]struct {
		batch *vectorized.RecordBatch
		row   int
	}{
		"nil batch":        {},
		"negative row":     {batch: elementBatch(), row: -1},
		"row out of range": {batch: elementBatch(), row: 99},
		"null timestamp": {batch: batch(vectorized.ColumnDef{Role: vectorized.RoleTimestamp, Type: vectorized.ColumnTypeInt64},
			vectorized.NewConstNull(vectorized.ColumnTypeInt64, 1))},
		"null element ID": {batch: batch(vectorized.ColumnDef{Role: vectorized.RoleElementID, Type: vectorized.ColumnTypeInt64},
			vectorized.NewConstNull(vectorized.ColumnTypeInt64, 1))},
		"repeated timestamp": {batch: &vectorized.RecordBatch{
			Schema: vectorized.NewBatchSchema([]vectorized.ColumnDef{
				{Role: vectorized.RoleTimestamp, Type: vectorized.ColumnTypeInt64}, {Role: vectorized.RoleTimestamp, Type: vectorized.ColumnTypeInt64},
			}),
			Columns: []vectorized.Column{vectorized.NewConstInt64(1, 1), vectorized.NewConstInt64(1, 1)}, Len: 1,
		}},
		"repeated order key": {batch: &vectorized.RecordBatch{
			Schema: vectorized.NewBatchSchema([]vectorized.ColumnDef{
				{Role: vectorized.RoleOrderKey, Type: vectorized.ColumnTypeBytes}, {Role: vectorized.RoleOrderKey, Type: vectorized.ColumnTypeBytes},
			}),
			Columns: []vectorized.Column{vectorized.NewConstBytes([]byte{1}, 1), vectorized.NewConstBytes([]byte{1}, 1)}, Len: 1,
		}},
		"order key wrong type": {batch: batch(vectorized.ColumnDef{Role: vectorized.RoleOrderKey, Type: vectorized.ColumnTypeString},
			vectorized.NewConstString("k", 1))},
		"column shorter than the batch": {batch: batch(tag, vectorized.NewStringColumn(0))},
		"wrong column type":             {batch: batch(tag, vectorized.NewConstInt64(1, 1))},
		"unsupported role": {batch: batch(vectorized.ColumnDef{Role: vectorized.RoleField, Type: vectorized.ColumnTypeInt64},
			vectorized.NewConstInt64(1, 1))},
		"unsupported type": {batch: batch(vectorized.ColumnDef{Role: vectorized.RoleTag, Type: vectorized.ColumnTypeFloat64},
			vectorized.NewConstFloat64(1.5, 1))},
	} {
		t.Run(name, func(t *testing.T) {
			require.Error(t, sendElement(t, newElementWriter(t), tc.batch, tc.row, func(data.RecordFragment) error {
				t.Fatal("nothing may be sent")
				return nil
			}))
		})
	}
	mib := strings.Repeat("x", 1<<20)
	for want, value := range map[string]*modelv1.TagValue{
		"invalid UTF-8":          strTagValue("\xff"),
		"contains invalid UTF-8": {Value: &modelv1.TagValue_StrArray{StrArray: &modelv1.StrArray{Value: []string{"\xff"}}}},
		"too large":              {Value: &modelv1.TagValue_StrArray{StrArray: &modelv1.StrArray{Value: slices.Repeat([]string{mib}, 2048)}}},
	} {
		require.ErrorContains(t, sendElement(t, newElementWriter(t), largeElement(value, nil), 0, func(data.RecordFragment) error { return nil }), want)
	}
}

func TestElementReaderRejectsBrokenRecords(t *testing.T) {
	record := encodeElement(t, largeElement(strTagValue("last"), []byte{1}), 0)
	for cut := range record {
		tracker := vectorized.NewMemoryTracker(1 << 20)
		r := NewElementReader(&elementCollector{}, tracker)
		require.ErrorIs(t, readElement(t.Context(), r, record[:cut], 64), baseframe.ErrTruncated, "cut at %d", cut)
		require.Zero(t, tracker.Used())
		r.Close()
	}
	oneColumn := func(role, typ byte, rest ...byte) []byte {
		return append([]byte{1, 0, 4, role, typ, 0, 0}, rest...)
	}
	for name, tc := range map[string]struct {
		want   string
		record []byte
	}{
		"extra bytes":                {record: append(bytes.Clone(record), 0), want: "after its last cell"},
		"empty identity":             {record: []byte{0}, want: "presence byte"},
		"unknown presence":           {record: append([]byte{9, 0x20}, make([]byte, 8)...), want: "presence byte"},
		"null order key without bit": {record: []byte{1, orderKeyNull}, want: "presence byte"},
		"null order key with bytes":  {record: []byte{2, hasOrderKey | orderKeyNull, 'k'}, want: "does not match its fields"},
		"no room for the order key":  {record: append([]byte{8, hasOrderKey | hasTimestamp}, make([]byte, 7)...), want: "does not match its fields"},
		"overflowing name":           {record: append(append([]byte{1, 0, 12, wireRoleTag, wireTypeString}, bytes.Repeat([]byte{0xff}, 9)...), 1, 1), want: "element layout"},
		"short identity":             {record: []byte{8, hasTimestamp, 0, 0, 0, 0, 0, 0, 0}, want: "does not match its fields"},
		"order key without bit":      {record: []byte{2, 0, 0}, want: "does not match its fields"},
		"huge block":                 {record: binary.AppendUvarint(nil, 1<<31), want: "length out of range"},
		"huge cell":                  {record: oneColumn(wireRoleTag, wireTypeString, 0xff, 0xff, 0xff, 0xff, 0x7f), want: "length out of range"},
		"endless length":             {record: oneColumn(wireRoleTag, wireTypeString, 0x80, 0x80, 0x80, 0x80, 0x80), want: "length out of range"},
		"identity in layout":         {record: oneColumn(wireRoleTimestamp, wireTypeInt64, 0), want: "in an element layout"},
		"order key in layout":        {record: oneColumn(wireRoleOrderKey, wireTypeBytes, 0), want: "in an element layout"},
		"unknown role":               {record: oneColumn(99, wireTypeInt64, 0), want: baseframe.ErrUnsupportedColumnRole.Error()},
		"unknown type":               {record: oneColumn(wireRoleTag, 99, 0), want: baseframe.ErrUnsupportedColumnType.Error()},
		"short layout":               {record: []byte{1, 0, 1, wireRoleTag, 0}, want: "element layout"},
		"name past the layout":       {record: []byte{1, 0, 3, wireRoleTag, wireTypeString, 1, 0}, want: "element layout"},
		"short int64":                {record: oneColumn(wireRoleTag, wireTypeInt64, 5), want: "holds 4 bytes, not 8"},
		"zero-byte int64":            {record: oneColumn(wireRoleTag, wireTypeInt64, 1), want: "holds 0 bytes, not 8"},
	} {
		t.Run(name, func(t *testing.T) {
			tracker := vectorized.NewMemoryTracker(1 << 20)
			r := NewElementReader(&elementCollector{}, tracker)
			require.ErrorContains(t, readElement(t.Context(), r, tc.record, 3), tc.want)
			require.Zero(t, tracker.Used())
			r.Close()
		})
	}
	t.Run("error poisons reader until Close", func(t *testing.T) {
		c := &elementCollector{}
		tracker := vectorized.NewMemoryTracker(1 << 20)
		r := NewElementReader(c, tracker)
		defer r.Close()
		require.ErrorIs(t, r.WriteSegment(t.Context(), 1, data.RecordKindNativeStreamElement, 0, []byte{1, 0x20}), baseframe.ErrTruncated)
		require.Zero(t, tracker.Used())
		require.ErrorIs(t, r.WriteSegment(t.Context(), 1, data.RecordKindNativeStreamElement, 2, []byte{0}), baseframe.ErrTruncated)
		r.Close()
		require.NoError(t, readElement(t.Context(), r, record, 64))
		require.Len(t, c.rows, 1)
	})
}

func TestElementReaderRejectsMixedRecords(t *testing.T) {
	record := encodeElement(t, elementBatch(), 0)
	c := &elementCollector{}
	r := NewElementReader(c, nil)
	defer r.Close()
	require.Error(t, r.WriteSegment(t.Context(), 1, data.RecordKindNativeMeasureDataPoint, 0, record))
	require.Error(t, r.EndRecord(t.Context(), 1, data.RecordKindNativeMeasureDataPoint, 0))
	require.NoError(t, readElement(t.Context(), r, record, 100))
	require.NoError(t, readElement(t.Context(), r, record, 100))
	require.Len(t, c.rows, 2)
	require.Equal(t, c.rows[0], c.rows[1])
	require.NoError(t, r.WriteSegment(t.Context(), 3, data.RecordKindNativeStreamElement, 0, record))
	require.ErrorContains(t, r.WriteSegment(t.Context(), 4, data.RecordKindNativeStreamElement, 0, record), "record 4 starts before record 3 ends")
	require.ErrorContains(t, r.EndRecord(t.Context(), 4, data.RecordKindNativeStreamElement, 0), "record 4 ends before record 3 ends")
	require.Error(t, r.EndRecord(t.Context(), 3, data.RecordKindNativeMeasureDataPoint, uint64(len(record))))
	require.Len(t, c.rows, 2)
	require.NoError(t, r.EndRecord(t.Context(), 3, data.RecordKindNativeStreamElement, uint64(len(record))))
	require.Len(t, c.rows, 3)

	// FragmentReceiver skips WriteSegment for an empty final fragment, so EndRecord must reject an interleaved record.
	rc := &elementCollector{}
	rr := NewElementReader(rc, nil)
	defer rr.Close()
	receiver, err := data.NewFragmentReceiver(t.Context(), data.FragmentValidatorConfig{MaxActiveRecords: 2, MaxDataBytes: elementCeiling}, rr)
	require.NoError(t, err)
	defer receiver.Close()
	first, err := (data.RecordFragment{RecordID: 1, Kind: data.RecordKindNativeStreamElement, Data: []byte{1, 0, 0}}).AppendEncoded(nil)
	require.NoError(t, err)
	require.NoError(t, receiver.Receive(t.Context(), first))
	empty, err := (data.RecordFragment{RecordID: 2, Kind: data.RecordKindNativeStreamElement, IsLast: true}).AppendEncoded(nil)
	require.NoError(t, err)
	require.ErrorContains(t, receiver.Receive(t.Context(), empty), "record 2 ends before record 1 ends")
	require.Empty(t, rc.rows)
}

func TestElementReaderReturnsHandlerErrors(t *testing.T) {
	record := encodeElement(t, elementBatch(), 0)
	for _, call := range []string{"identity", "cell", "data", "end"} {
		c := &elementCollector{fail: call}
		tracker := vectorized.NewMemoryTracker(1 << 20)
		r := NewElementReader(c, tracker)
		require.ErrorIs(t, readElement(t.Context(), r, record, 100), errHandler, call)
		require.Zero(t, tracker.Used(), call)
		require.ErrorIs(t, r.WriteSegment(t.Context(), 2, data.RecordKindNativeStreamElement, 0, record), errHandler, call)
		require.ErrorIs(t, r.EndRecord(t.Context(), 2, data.RecordKindNativeStreamElement, uint64(len(record))), errHandler, call)
		require.Equal(t, 1, c.identities, call)
		r.Close()
	}
}

// TestElementReaderReservesWhatArrives checks that a length reserves nothing by itself, that a finished block holds
// exactly its size, and that both blocks are reserved.
func TestElementReaderReservesWhatArrives(t *testing.T) {
	const size = 6 << 10
	b := largeElement(strTagValue("x"), make([]byte, size))
	b.Schema.Columns[2].Name = strings.Repeat("n", size)
	record := encodeElement(t, b, 0)
	write := func(r *ElementReader, p []byte) error {
		return r.WriteSegment(t.Context(), 1, data.RecordKindNativeStreamElement, 0, p)
	}

	tracker := vectorized.NewMemoryTracker(1 << 20)
	r := NewElementReader(&elementCollector{}, tracker)
	defer r.Close()
	require.NoError(t, write(r, record[:3]))
	require.Equal(t, int64(baseframe.MinRowBlockBuffer), tracker.Used())
	const identity = 1 + size + 16
	for i := 3; i < 2+identity; i += 100 {
		require.NoError(t, write(r, record[i:min(i+100, 2+identity)]))
	}
	require.Equal(t, int64(identity), tracker.Used())
	require.NoError(t, write(r, record[2+identity:len(record)-1]))
	// 51 columns: role, type, two length bytes and "t" each, 50 one-letter names, and a second byte for the long name's length.
	require.Equal(t, int64(identity+51*5+50+size+1), tracker.Used())

	smallTracker := vectorized.NewMemoryTracker(size)
	small := NewElementReader(&elementCollector{}, smallTracker)
	defer small.Close()
	require.ErrorIs(t, write(small, record), vectorized.ErrMemoryBudgetExceeded)
	require.Zero(t, smallTracker.Used())
}
