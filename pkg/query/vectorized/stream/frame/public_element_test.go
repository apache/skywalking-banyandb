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
	"math"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/data"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	baseframe "github.com/apache/skywalking-banyandb/pkg/query/vectorized/frame"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
)

type rawElementSink struct {
	buf     []byte
	records [][]byte
}

func (s *rawElementSink) WriteSegment(_ context.Context, _ uint64, kind data.RecordKind, _ uint64, p []byte) error {
	if kind != data.RecordKindStreamElement {
		return baseframe.ErrUnsupportedColumnRole
	}
	s.buf = append(s.buf, p...)
	return nil
}

func (s *rawElementSink) EndRecord(_ context.Context, _ uint64, kind data.RecordKind, _ uint64) error {
	if kind != data.RecordKindStreamElement {
		return baseframe.ErrUnsupportedColumnRole
	}
	s.records = append(s.records, bytes.Clone(s.buf))
	s.buf = s.buf[:0]
	return nil
}

// customTagValueCol implements vectorized.Column with ColumnTypeTagValue without being *TypedColumn[*modelv1.TagValue].
type customTagValueCol struct {
	vectorized.Column
}

func (customTagValueCol) IsNull(int) bool { return false }

func sendPublicElement(
	t *testing.T,
	w *data.FragmentWriter,
	write func(context.Context, *data.RecordAppender) error,
	receive func(data.RecordFragment) error,
) error {
	t.Helper()
	a, err := w.BeginRecord(t.Context(), data.RecordKindStreamElement, func(_ context.Context, f data.RecordFragment) error {
		return receive(f)
	})
	require.NoError(t, err)
	defer a.Abort()
	if err = write(t.Context(), a); err != nil {
		return err
	}
	return a.Finish(t.Context())
}

func encodePublicElementBytes(t *testing.T, write func(context.Context, *data.RecordAppender) error) ([]byte, int) {
	t.Helper()
	sink := &rawElementSink{}
	receiver, err := data.NewFragmentReceiver(t.Context(), data.FragmentValidatorConfig{
		MaxActiveRecords: 1,
		MaxDataBytes:     elementCeiling,
	}, sink)
	require.NoError(t, err)
	defer receiver.Close()
	messages := 0
	require.NoError(t, sendPublicElement(t, newElementWriter(t), write, func(f data.RecordFragment) error {
		envelope, encodeErr := f.AppendEncoded(nil)
		require.NoError(t, encodeErr)
		require.LessOrEqual(t, len(envelope), elementCeiling)
		messages++
		return receiver.Receive(t.Context(), envelope)
	}))
	require.NoError(t, receiver.Finish())
	require.Len(t, sink.records, 1)
	return sink.records[0], messages
}

func TestPublicElementFromBatchRoundTrip(t *testing.T) {
	tags := append(elementTagValues(),
		&modelv1.TagValue{Value: &modelv1.TagValue_StrArray{StrArray: nil}},
		&modelv1.TagValue{Value: &modelv1.TagValue_IntArray{IntArray: nil}},
		&modelv1.TagValue{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: 0}}},
		&modelv1.TagValue{Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(time.Unix(0, -1))}},
		&modelv1.TagValue{Value: &modelv1.TagValue_Timestamp{Timestamp: timestamppb.New(time.Unix(0, 0))}},
		nil,
	)
	n := len(tags) + 1
	// Place tags ahead of identity and include hidden order key, series ID and an unprojected tag.
	b := vectorized.NewRecordBatch(vectorized.NewBatchSchema([]vectorized.ColumnDef{
		{Name: "any", TagFamily: "a", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeTagValue},
		{Name: "hidden", TagFamily: "secret", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeTagValue},
		{Name: "const_null", TagFamily: "b", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeTagValue},
		{Name: "ord", Role: vectorized.RoleOrderKey, Type: vectorized.ColumnTypeBytes},
		{Role: vectorized.RoleSeriesID, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleElementID, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleTimestamp, Type: vectorized.ColumnTypeInt64},
	}), n)
	tagCol := b.Columns[0].(*vectorized.TypedColumn[*modelv1.TagValue])
	hiddenCol := b.Columns[1].(*vectorized.TypedColumn[*modelv1.TagValue])
	ordCol := b.Columns[3].(*vectorized.TypedColumn[[]byte])
	sidCol := b.Columns[4].(*vectorized.TypedColumn[int64])
	elemCol := b.Columns[5].(*vectorized.TypedColumn[int64])
	tsCol := b.Columns[6].(*vectorized.TypedColumn[int64])
	for i := range n {
		if i < len(tags) {
			tagCol.Append(tags[i])
		} else {
			// Stale non-nil pointer behind a null validity bit must encode as NullTagValue.
			tagCol.Append(strTagValue("stale"))
			tagCol.MarkNullAt(i)
		}
		hiddenCol.Append(strTagValue("do-not-leak"))
		ordCol.Append([]byte{1, byte(i)})
		sidCol.Append(int64(100 + i))
		switch i {
		case 0:
			elemCol.Append(vstream.ElementIDToColumn(0))
			tsCol.Append(0)
		case 1:
			elemCol.Append(vstream.ElementIDToColumn(math.MaxUint64))
			tsCol.Append(-1)
		default:
			elemCol.Append(vstream.ElementIDToColumn(uint64(i)))
			tsCol.Append(int64(1_700_000_000_000_000_000) + int64(i))
		}
	}
	b.Columns[2] = vectorized.NewConstNull(vectorized.ColumnTypeTagValue, n)
	b.Len = n

	projection := []model.TagProjection{
		{Family: "b", Names: []string{"missing", "const_null"}},
		{Family: "a", Names: []string{"any"}},
	}

	oracle := *b
	oracleCols := slices.Clone(b.Columns)
	nullTyped := vectorized.NewTagValueColumn(n)
	for range n {
		nullTyped.AppendNull()
	}
	oracleCols[2] = nullTyped
	oracle.Columns = oracleCols

	for row := range n {
		raw, _ := encodePublicElementBytes(t, func(ctx context.Context, a *data.RecordAppender) error {
			return AppendPublicElementFromBatch(ctx, a, b, projection, row)
		})
		got := &streamv1.Element{}
		require.NoError(t, proto.Unmarshal(raw, got), "row %d", row)

		want, err := vstream.BuildElementFromBatchRow(&oracle, projection, row)
		require.NoError(t, err)
		wantWire, err := proto.Marshal(want)
		require.NoError(t, err)
		wantDecoded := &streamv1.Element{}
		require.NoError(t, proto.Unmarshal(wantWire, wantDecoded))
		require.True(t, proto.Equal(wantDecoded, got), "row %d: want %v, got %v", row, wantDecoded, got)
		if row == 1 {
			require.Equal(t, "ffffffffffffffff", got.ElementId)
		}
	}

	t.Run("const identity, selection physical row, and projection edge cases", func(t *testing.T) {
		cb := &vectorized.RecordBatch{
			Schema: vectorized.NewBatchSchema([]vectorized.ColumnDef{
				{Role: vectorized.RoleTimestamp, Type: vectorized.ColumnTypeInt64},
				{Role: vectorized.RoleElementID, Type: vectorized.ColumnTypeInt64},
				{Name: "t", TagFamily: "f", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeTagValue},
			}),
			Columns: []vectorized.Column{
				vectorized.NewConstInt64(-1, 2),
				vectorized.NewConstInt64(vstream.ElementIDToColumn(math.MaxUint64), 2),
				vectorized.NewColumnFromSlice(vectorized.ColumnTypeTagValue, []*modelv1.TagValue{strTagValue("r0"), strTagValue("r1")}),
			},
			Selection: []uint16{1},
			Len:       2,
		}
		// Empty projection omits all tags even when batch has tag columns.
		rawEmpty, _ := encodePublicElementBytes(t, func(ctx context.Context, a *data.RecordAppender) error {
			return AppendPublicElementFromBatch(ctx, a, cb, nil, 0)
		})
		gotEmpty := &streamv1.Element{}
		require.NoError(t, proto.Unmarshal(rawEmpty, gotEmpty))
		require.Equal(t, "ffffffffffffffff", gotEmpty.ElementId)
		require.True(t, proto.Equal(timestamppb.New(time.Unix(0, -1)), gotEmpty.Timestamp))
		require.Empty(t, gotEmpty.TagFamilies)

		// Physical row 0 is still addressable even when Selection selects row 1; empty/duplicate projections preserve order.
		proj := []model.TagProjection{{Family: ""}, {Family: "f", Names: []string{"t", "t"}}}
		raw, _ := encodePublicElementBytes(t, func(ctx context.Context, a *data.RecordAppender) error {
			return AppendPublicElementFromBatch(ctx, a, cb, proj, 0)
		})
		got := &streamv1.Element{}
		require.NoError(t, proto.Unmarshal(raw, got))
		require.Len(t, got.TagFamilies, 2)
		require.Empty(t, got.TagFamilies[0].Name)
		require.Empty(t, got.TagFamilies[0].Tags)
		require.Len(t, got.TagFamilies[1].Tags, 2)
		require.Equal(t, "r0", got.TagFamilies[1].Tags[0].Value.GetStr().GetValue())
		require.Equal(t, "r0", got.TagFamilies[1].Tags[1].Value.GetStr().GetValue())
	})
}

// TestPublicElementWireOrderIdentityFirst verifies element_id (field 1) and timestamp (field 2)
// precede tag_families (field 3) in projection order even when identity columns trail tags.
func TestPublicElementWireOrderIdentityFirst(t *testing.T) {
	b := vectorized.NewRecordBatch(vectorized.NewBatchSchema([]vectorized.ColumnDef{
		{Name: "t1", TagFamily: "fam1", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeTagValue},
		{Name: "t2", TagFamily: "fam2", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeTagValue},
		{Name: "ord", Role: vectorized.RoleOrderKey, Type: vectorized.ColumnTypeBytes},
		{Role: vectorized.RoleTimestamp, Type: vectorized.ColumnTypeInt64},
		{Role: vectorized.RoleElementID, Type: vectorized.ColumnTypeInt64},
	}), 1)
	b.Columns[0].(*vectorized.TypedColumn[*modelv1.TagValue]).Append(strTagValue("v1"))
	b.Columns[1].(*vectorized.TypedColumn[*modelv1.TagValue]).Append(strTagValue("v2"))
	b.Columns[2].(*vectorized.TypedColumn[[]byte]).Append([]byte{9, 9})
	b.Columns[3].(*vectorized.TypedColumn[int64]).Append(123456789)
	b.Columns[4].(*vectorized.TypedColumn[int64]).Append(vstream.ElementIDToColumn(7))
	b.Len = 1

	proj := []model.TagProjection{
		{Family: "fam2", Names: []string{"t2"}},
		{Family: "fam1", Names: []string{"t1"}},
	}
	raw, _ := encodePublicElementBytes(t, func(ctx context.Context, a *data.RecordAppender) error {
		return AppendPublicElementFromBatch(ctx, a, b, proj, 0)
	})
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

	got := &streamv1.Element{}
	require.NoError(t, proto.Unmarshal(raw, got))
	require.Equal(t, []string{"fam2", "fam1"}, []string{got.TagFamilies[0].Name, got.TagFamilies[1].Name})
}

func TestLargePublicElementFromBatchFragmentedAndNotCopied(t *testing.T) {
	w := newElementWriter(t)
	for name, value := range largeValues() {
		t.Run(name, func(t *testing.T) {
			b := largeElement(value, []byte{1, 2, 3})
			proj := vstream.ProjectionFromBatchSchema(b)
			want, err := vstream.BuildElementFromBatchRow(b, proj, 0)
			require.NoError(t, err)

			raw, messages := encodePublicElementBytes(t, func(ctx context.Context, a *data.RecordAppender) error {
				return AppendPublicElementFromBatch(ctx, a, b, proj, 0)
			})
			require.LessOrEqual(t, messages, largeSize/elementCeiling+2)
			got := &streamv1.Element{}
			require.NoError(t, proto.Unmarshal(raw, got))
			require.True(t, proto.Equal(want, got))

			sent := 0
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			require.NoError(t, sendPublicElement(t, w, func(ctx context.Context, a *data.RecordAppender) error {
				return AppendPublicElementFromBatch(ctx, a, b, proj, 0)
			}, func(f data.RecordFragment) error {
				sent += len(f.Data)
				return nil
			}))
			runtime.ReadMemStats(&after)
			require.Equal(t, len(raw), sent)
			require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(2*elementCeiling))
		})
	}
}

func TestPublicElementFromBatchRejectsBadInput(t *testing.T) {
	require.Error(t, AppendPublicElementFromBatch(t.Context(), nil, elementBatch(), nil, 0))

	tsDef := vectorized.ColumnDef{Role: vectorized.RoleTimestamp, Type: vectorized.ColumnTypeInt64}
	elemDef := vectorized.ColumnDef{Role: vectorized.RoleElementID, Type: vectorized.ColumnTypeInt64}
	tagDef := vectorized.ColumnDef{Name: "t", TagFamily: "f", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeTagValue}
	validBatch := &vectorized.RecordBatch{
		Schema:  vectorized.NewBatchSchema([]vectorized.ColumnDef{tsDef, elemDef}),
		Columns: []vectorized.Column{vectorized.NewConstInt64(1, 1), vectorized.NewConstInt64(2, 1)},
		Len:     1,
	}
	for name, tc := range map[string]struct {
		batch   *vectorized.RecordBatch
		wantErr string
		proj    []model.TagProjection
		row     int
	}{
		"nil batch":        {},
		"nil schema":       {batch: &vectorized.RecordBatch{Len: 1}},
		"negative row":     {batch: validBatch, row: -1},
		"row out of range": {batch: validBatch, row: 2},
		"missing timestamp": {
			batch: &vectorized.RecordBatch{
				Schema:  vectorized.NewBatchSchema([]vectorized.ColumnDef{elemDef}),
				Columns: []vectorized.Column{vectorized.NewConstInt64(2, 1)},
				Len:     1,
			},
		},
		"missing element ID": {
			batch: &vectorized.RecordBatch{
				Schema:  vectorized.NewBatchSchema([]vectorized.ColumnDef{tsDef}),
				Columns: []vectorized.Column{vectorized.NewConstInt64(1, 1)},
				Len:     1,
			},
		},
		"null timestamp": {
			batch: &vectorized.RecordBatch{
				Schema:  vectorized.NewBatchSchema([]vectorized.ColumnDef{tsDef, elemDef}),
				Columns: []vectorized.Column{vectorized.NewConstNull(vectorized.ColumnTypeInt64, 1), vectorized.NewConstInt64(2, 1)},
				Len:     1,
			},
		},
		"null element ID": {
			batch: &vectorized.RecordBatch{
				Schema:  vectorized.NewBatchSchema([]vectorized.ColumnDef{tsDef, elemDef}),
				Columns: []vectorized.Column{vectorized.NewConstInt64(1, 1), vectorized.NewConstNull(vectorized.ColumnTypeInt64, 1)},
				Len:     1,
			},
		},
		"repeated timestamp": {
			batch: &vectorized.RecordBatch{
				Schema:  vectorized.NewBatchSchema([]vectorized.ColumnDef{tsDef, tsDef, elemDef}),
				Columns: []vectorized.Column{vectorized.NewConstInt64(1, 1), vectorized.NewConstInt64(1, 1), vectorized.NewConstInt64(2, 1)},
				Len:     1,
			},
		},
		"repeated element ID": {
			batch: &vectorized.RecordBatch{
				Schema:  vectorized.NewBatchSchema([]vectorized.ColumnDef{tsDef, elemDef, elemDef}),
				Columns: []vectorized.Column{vectorized.NewConstInt64(1, 1), vectorized.NewConstInt64(2, 1), vectorized.NewConstInt64(2, 1)},
				Len:     1,
			},
		},
		"wrong schema type with tagvalue column": {
			batch: &vectorized.RecordBatch{
				Schema: vectorized.NewBatchSchema([]vectorized.ColumnDef{
					tsDef, elemDef, {Name: "t", TagFamily: "f", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeString},
				}),
				Columns: []vectorized.Column{
					vectorized.NewConstInt64(1, 1),
					vectorized.NewConstInt64(2, 1),
					vectorized.NewColumnFromSlice(vectorized.ColumnTypeTagValue, []*modelv1.TagValue{strTagValue("x")}),
				},
				Len: 1,
			},
			proj:    []model.TagProjection{{Family: "f", Names: []string{"t"}}},
			wantErr: "schema type string, not tagvalue",
		},
		"mismatched runtime tag column": {
			batch: &vectorized.RecordBatch{
				Schema:  vectorized.NewBatchSchema([]vectorized.ColumnDef{tsDef, elemDef, tagDef}),
				Columns: []vectorized.Column{vectorized.NewConstInt64(1, 1), vectorized.NewConstInt64(2, 1), vectorized.NewConstInt64(1, 1)},
				Len:     1,
			},
			proj:    []model.TagProjection{{Family: "f", Names: []string{"t"}}},
			wantErr: "column type int64, not tagvalue",
		},
		"unsupported tag column storage behind large family": {
			batch: &vectorized.RecordBatch{
				Schema: vectorized.NewBatchSchema([]vectorized.ColumnDef{
					tsDef, elemDef,
					{Name: "big", TagFamily: "f1", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeTagValue},
					{Name: "bad", TagFamily: "f2", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeTagValue},
				}),
				Columns: []vectorized.Column{
					vectorized.NewConstInt64(1, 1),
					vectorized.NewConstInt64(2, 1),
					vectorized.NewColumnFromSlice(vectorized.ColumnTypeTagValue, []*modelv1.TagValue{strTagValue(string(bytes.Repeat([]byte("x"), elementCeiling*2)))}),
					customTagValueCol{Column: vectorized.NewConstNull(vectorized.ColumnTypeTagValue, 1)},
				},
				Len: 1,
			},
			proj: []model.TagProjection{
				{Family: "f1", Names: []string{"big"}},
				{Family: "f2", Names: []string{"bad"}},
			},
			wantErr: "unsupported storage",
		},
		"invalid projection family UTF-8": {
			batch: validBatch,
			proj:  []model.TagProjection{{Family: "\xff", Names: []string{"t"}}},
		},
		"invalid projection tag UTF-8": {
			batch: validBatch,
			proj:  []model.TagProjection{{Family: "f", Names: []string{"\xff"}}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := sendPublicElement(t, newElementWriter(t), func(ctx context.Context, a *data.RecordAppender) error {
				return AppendPublicElementFromBatch(ctx, a, tc.batch, tc.proj, tc.row)
			}, func(data.RecordFragment) error {
				t.Fatal("nothing may be sent")
				return nil
			})
			require.Error(t, err)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			}
		})
	}

	t.Run("invalid tag value UTF-8 in batch", func(t *testing.T) {
		b := &vectorized.RecordBatch{
			Schema: vectorized.NewBatchSchema([]vectorized.ColumnDef{tsDef, elemDef, tagDef}),
			Columns: []vectorized.Column{
				vectorized.NewConstInt64(1, 1),
				vectorized.NewConstInt64(2, 1),
				vectorized.NewColumnFromSlice(vectorized.ColumnTypeTagValue, []*modelv1.TagValue{strTagValue("\xff")}),
			},
			Len: 1,
		}
		err := sendPublicElement(t, newElementWriter(t), func(ctx context.Context, a *data.RecordAppender) error {
			return AppendPublicElementFromBatch(ctx, a, b, []model.TagProjection{{Family: "f", Names: []string{"t"}}}, 0)
		}, func(data.RecordFragment) error { return nil })
		require.ErrorContains(t, err, "invalid UTF-8")
	})
}
