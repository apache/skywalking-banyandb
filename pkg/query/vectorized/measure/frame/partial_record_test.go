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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/data"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

const partialKind = data.RecordKindNativeMeasurePartialAggregate

// partialBatch is one MEAN partial grouped by the tags key and region, whose other tag stands between them.
func partialBatch(bucketed bool, key string) *vectorized.RecordBatch {
	defs := []vectorized.ColumnDef{{Role: vectorized.RoleShardID, Type: vectorized.ColumnTypeInt64}}
	columns := []vectorized.Column{vectorized.NewConstInt64(3, 1)}
	add := func(def vectorized.ColumnDef, col vectorized.Column) {
		defs, columns = append(defs, def), append(columns, col)
	}
	if bucketed {
		add(vectorized.ColumnDef{Role: vectorized.RoleTimestamp, Type: vectorized.ColumnTypeInt64}, vectorized.NewConstInt64(60, 1))
	}
	add(vectorized.ColumnDef{Name: "key", TagFamily: "t", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeTagValue},
		vectorized.NewColumnFromSlice(vectorized.ColumnTypeTagValue, []*modelv1.TagValue{strTag(key)}))
	add(vectorized.ColumnDef{Name: "other", TagFamily: "t", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeString}, vectorized.NewConstString("o", 1))
	add(vectorized.ColumnDef{Name: "region", TagFamily: "t", Role: vectorized.RoleTag, Type: vectorized.ColumnTypeString},
		vectorized.NewConstNull(vectorized.ColumnTypeString, 1))
	add(vectorized.ColumnDef{Name: "mean", Role: vectorized.RoleField, Type: vectorized.ColumnTypeFloat64}, vectorized.NewConstFloat64(1.5, 1))
	add(vectorized.ColumnDef{Name: "mean__agg_count", Role: vectorized.RoleField, Type: vectorized.ColumnTypeFloat64}, vectorized.NewConstFloat64(2, 1))
	return &vectorized.RecordBatch{Schema: vectorized.NewBatchSchema(defs), Columns: columns, Len: 1}
}

func appendPartial(t *testing.T, b *vectorized.RecordBatch, keys []int, receive func(data.RecordFragment) error) error {
	t.Helper()
	return sendRecord(t, newPointWriter(t), partialKind, func(a *data.RecordAppender) error {
		return AppendPartial(t.Context(), a, b, 0, keys)
	}, receive)
}

func encodePartial(t *testing.T, b *vectorized.RecordBatch, keys ...int) []byte {
	t.Helper()
	var out []byte
	require.NoError(t, appendPartial(t, b, keys, func(f data.RecordFragment) error {
		out = append(out, f.Data...)
		return nil
	}))
	return out
}

// TestPartialRecordOrder checks that the state follows the whole group key and comes before the other tags.
func TestPartialRecordOrder(t *testing.T) {
	for _, tc := range []struct {
		name     string
		keys     []int
		want     []string
		bucketed bool
	}{
		{name: "scalar", want: []string{"mean", "mean__agg_count", "key", "other", "region"}},
		{name: "grouped", keys: []int{1, 3}, want: []string{"key", "region", "mean", "mean__agg_count", "other"}},
		{name: "bucketed", bucketed: true, keys: []int{4, 2}, want: []string{"region", "key", "mean", "mean__agg_count", "other"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := partialBatch(tc.bucketed, "svc")
			record := encodePartial(t, b, tc.keys...)
			for _, segment := range []int{1, 7, len(record)} {
				tracker := vectorized.NewMemoryTracker(1 << 20)
				c := &pointCollector{}
				r := NewPartialReader(c, tracker)
				require.NoError(t, readRecord(t.Context(), r, partialKind, record, segment))
				require.NoError(t, readRecord(t.Context(), r, partialKind, record, segment), "the reader takes the next record")
				require.Zero(t, tracker.Used())
				require.Len(t, c.rows, 2)
				require.Equal(t, c.rows[0], c.rows[1])
				want := PointIdentity{Values: [4]int64{0, 0, 0, 3}, Has: [4]bool{false, false, false, true}}
				if tc.bucketed {
					want.Values[0], want.Has[0] = 60, true
				}
				require.Equal(t, want, c.rows[0].id)
				var names []string
				for i, def := range c.rows[0].columns {
					names = append(names, def.Name)
					for col, from := range b.Schema.Columns {
						if from.Name == def.Name {
							require.Equal(t, from, def)
							require.Equal(t, wantPartialCell(t, b, col), c.rows[0].cells[i], def.Name)
						}
					}
				}
				require.Equal(t, tc.want, names)
			}
		})
	}
}

func wantPartialCell(t *testing.T, b *vectorized.RecordBatch, col int) []byte {
	t.Helper()
	body, err := Encode(b)
	require.NoError(t, err)
	decoded, err := Decode(body)
	require.NoError(t, err)
	defer decoded.ReleaseOwners()
	return wantCell(t, decoded.Columns[col], 0)
}

func TestLargeGroupKeyIsSplit(t *testing.T) {
	tracker := vectorized.NewMemoryTracker(4 << 10)
	receiver, err := data.NewFragmentReceiver(t.Context(), data.FragmentValidatorConfig{MaxActiveRecords: 1, MaxDataBytes: pointCeiling},
		NewPartialReader(&pointCollector{discard: true}, tracker))
	require.NoError(t, err)
	defer receiver.Close()
	messages := 0
	require.NoError(t, appendPartial(t, partialBatch(false, strings.Repeat("k", largeSize)), []int{1}, func(f data.RecordFragment) error {
		envelope, encodeErr := f.AppendEncoded(nil)
		require.NoError(t, encodeErr)
		require.LessOrEqual(t, len(envelope), pointCeiling)
		messages++
		return receiver.Receive(t.Context(), envelope)
	}))
	require.NoError(t, receiver.Finish())
	require.LessOrEqual(t, messages, largeSize/pointCeiling+2)
	require.Zero(t, tracker.Used())
}

func TestAppendPartialRejectsBadRows(t *testing.T) {
	without := func(col int) *vectorized.RecordBatch {
		b := partialBatch(false, "svc")
		return &vectorized.RecordBatch{
			Schema:  vectorized.NewBatchSchema(append(b.Schema.Columns[:col:col], b.Schema.Columns[col+1:]...)),
			Columns: append(b.Columns[:col:col], b.Columns[col+1:]...), Len: 1,
		}
	}
	versioned := partialBatch(true, "svc")
	versioned.Schema.Columns[1].Role = vectorized.RoleVersion
	noState := partialBatch(false, "svc")
	noState.Schema = vectorized.NewBatchSchema(noState.Schema.Columns[:4])
	noState.Columns = noState.Columns[:4]
	for name, tc := range map[string]struct {
		batch *vectorized.RecordBatch
		want  string
		keys  []int
	}{
		"no shard ID":       {batch: without(0), want: errPartialIdentity.Error()},
		"version":           {batch: versioned, want: errPartialIdentity.Error()},
		"no state":          {batch: noState, keys: []int{1}, want: errPartialState.Error()},
		"field as key":      {batch: partialBatch(false, "svc"), keys: []int{4}, want: "column 4 is not a tag"},
		"negative key":      {batch: partialBatch(false, "svc"), keys: []int{-1}, want: "column -1 is not a tag"},
		"key out of range":  {batch: partialBatch(false, "svc"), keys: []int{6}, want: "column 6 is not a tag"},
		"repeated key":      {batch: partialBatch(false, "svc"), keys: []int{1, 1}, want: "column 1 is not a tag or is repeated"},
		"invalid group key": {batch: partialBatch(false, "\xff"), keys: []int{1}, want: "invalid UTF-8"},
	} {
		t.Run(name, func(t *testing.T) {
			require.ErrorContains(t, appendPartial(t, tc.batch, tc.keys, func(data.RecordFragment) error { return nil }), tc.want)
		})
	}
}

func TestPartialReaderRejectsBrokenRecords(t *testing.T) {
	record := encodePartial(t, partialBatch(true, "svc"), 2)
	for cut := range record {
		r := NewPartialReader(&pointCollector{}, vectorized.NewMemoryTracker(1<<20))
		require.ErrorIs(t, readRecord(t.Context(), r, partialKind, record[:cut], 64), ErrTruncated, "cut at %d", cut)
		r.Close()
	}
	shard := append([]byte{9, hasShardID}, make([]byte, 8)...)
	columns := func(roles ...byte) []byte {
		out := append(bytes.Clone(shard), byte(4*len(roles)))
		for _, role := range roles {
			out = append(out, role, wireTypeString, 0, 0)
		}
		return append(out, make([]byte, len(roles))...)
	}
	for name, tc := range map[string]struct {
		want   error
		record []byte
	}{
		"no shard ID":     {record: append([]byte{9, hasTimestamp}, make([]byte, 8)...), want: errPartialIdentity},
		"sort key":        {record: append([]byte{10, hasSortKey | hasShardID}, make([]byte, 9)...), want: errPartialIdentity},
		"series ID":       {record: append([]byte{17, hasSeriesID | hasShardID}, make([]byte, 16)...), want: errPartialIdentity},
		"no columns":      {record: append(bytes.Clone(shard), 0), want: errPartialState},
		"only tags":       {record: columns(wireRoleTag), want: errPartialState},
		"state is split":  {record: columns(wireRoleField, wireRoleTag, wireRoleField), want: errPartialState},
		"split after two": {record: columns(wireRoleField, wireRoleTag, wireRoleTag, wireRoleField), want: errPartialState},
	} {
		t.Run(name, func(t *testing.T) {
			r := NewPartialReader(&pointCollector{}, vectorized.NewMemoryTracker(1<<20))
			defer r.Close()
			require.ErrorIs(t, readRecord(t.Context(), r, partialKind, tc.record, 3), tc.want)
		})
	}
	require.NoError(t, readRecord(t.Context(), NewPartialReader(&pointCollector{}, vectorized.NewMemoryTracker(1<<20)), partialKind,
		columns(wireRoleTag, wireRoleField, wireRoleField, wireRoleTag, wireRoleTag), 3))
}

func TestPartialReaderRejectsPoints(t *testing.T) {
	r := NewPartialReader(&pointCollector{}, vectorized.NewMemoryTracker(1<<20))
	defer r.Close()
	for range 2 { // Close must keep the kind.
		require.ErrorContains(t, readPoint(context.Background(), r, encodePoint(t, pointBatch(), 0, nil), 64), "unexpected record kind")
		r.Close()
	}
}
