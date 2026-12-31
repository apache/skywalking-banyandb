// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package measure

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
)

// recreatedFieldPart describes one part of series 1 whose field "v" is stored as valueType.
type recreatedFieldPart struct {
	first, step int64
	rows        int
	valueType   pbv1.ValueType
}

func recreatedFieldValue(valueType pbv1.ValueType, ts int64) []byte {
	switch valueType {
	case pbv1.ValueTypeInt64:
		return convert.Int64ToBytes(ts * 3)
	case pbv1.ValueTypeFloat64:
		return convert.Float64ToBytes(float64(ts) + 0.5)
	default:
		return []byte(fmt.Sprintf("text-%d", ts))
	}
}

func openRecreatedFieldPart(t *testing.T, fileSystem fs.FileSystem, root string, id uint64, spec recreatedFieldPart) *partWrapper {
	t.Helper()
	points := &dataPoints{}
	for i := range spec.rows {
		ts := spec.first + int64(i)*spec.step
		points.seriesIDs = append(points.seriesIDs, 1)
		points.timestamps = append(points.timestamps, ts)
		points.versions = append(points.versions, int64(id))
		points.tagFamilies = append(points.tagFamilies, []nameValues{{name: "default", values: []*nameValue{
			{name: "tag", valueType: pbv1.ValueTypeStr, value: []byte("tag")},
		}}})
		points.fields = append(points.fields, nameValues{values: []*nameValue{
			{name: "total", valueType: pbv1.ValueTypeInt64, value: convert.Int64ToBytes(ts)},
			{name: "v", valueType: spec.valueType, value: recreatedFieldValue(spec.valueType, ts)},
		}})
	}
	mp := generateMemPart()
	defer releaseMemPart(mp)
	mp.mustInitFromDataPoints(points)
	mp.mustFlush(fileSystem, partPath(root, id))
	pw := newPartWrapper(nil, mustOpenFilePart(id, root, fileSystem))
	t.Cleanup(pw.decRef)
	return pw
}

// TestMergePartsKeepsValuesOfRecreatedField pins that merging parts written before and after a field was
// recreated with another type keeps every value with the type it was written with. The values used to be
// appended to one column and read back with the type of the first part, and a string next to a number made
// the merge panic, which stops the server.
func TestMergePartsKeepsValuesOfRecreatedField(t *testing.T) {
	const (
		intType    = pbv1.ValueTypeInt64
		floatType  = pbv1.ValueTypeFloat64
		stringType = pbv1.ValueTypeStr
	)
	tests := []struct {
		name  string
		parts []recreatedFieldPart
	}{
		{name: "int to float", parts: []recreatedFieldPart{{1, 1, 3, intType}, {10, 1, 3, floatType}}},
		{name: "float to int", parts: []recreatedFieldPart{{1, 1, 3, floatType}, {10, 1, 3, intType}}},
		{name: "int to string", parts: []recreatedFieldPart{{1, 1, 3, intType}, {10, 1, 3, stringType}}},
		{name: "string to int", parts: []recreatedFieldPart{{1, 1, 3, stringType}, {10, 1, 3, intType}}},
		{name: "overlapping times", parts: []recreatedFieldPart{{1, 2, 50, intType}, {2, 2, 50, stringType}, {30, 1, 50, stringType}}},
		{name: "older block after a split", parts: []recreatedFieldPart{
			{1, 4, maxBlockLength, intType},
			{2, 4, maxBlockLength, intType},
			{3, 4, 100, stringType},
			{4, 4, 100, intType},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			fileSystem := fs.NewLocalFileSystem()
			type rowKey struct{ ts, version int64 }
			want := make(map[rowKey]pbv1.ValueType)
			newest := make(map[int64]int64)
			var inputs []*partWrapper
			for i, spec := range tt.parts {
				id := uint64(i + 1)
				inputs = append(inputs, openRecreatedFieldPart(t, fileSystem, root, id, spec))
				for row := range spec.rows {
					ts := spec.first + int64(row)*spec.step
					want[rowKey{ts, int64(id)}] = spec.valueType
					newest[ts] = int64(id)
				}
			}
			merged, err := (&tsTable{pm: protector.Nop{}}).mergeParts(fileSystem, make(chan struct{}), inputs, 100, root)
			require.NoError(t, err)
			t.Cleanup(merged.decRef)

			found := make(map[int64]struct{})
			previousMin := int64(-1)
			walkMergeTestPart(t, merged.p, func(b *blockPointer) {
				require.GreaterOrEqual(t, b.timestamps[0], previousMin, "blocks must be ordered by their first timestamp")
				previousMin = b.timestamps[0]
				require.Len(t, b.field.columns, 2)
				require.Equal(t, "v", b.field.columns[1].name)
				for row, ts := range b.timestamps {
					version := b.versions[row]
					valueType, exists := want[rowKey{ts, version}]
					require.True(t, exists, "unexpected row at %d with version %d", ts, version)
					require.Equal(t, valueType, b.field.columns[1].valueType)
					require.Equal(t, recreatedFieldValue(valueType, ts), b.field.columns[1].rowBytes(row))
					require.Equal(t, convert.Int64ToBytes(ts), b.field.columns[0].rowBytes(row))
					if version == newest[ts] {
						found[ts] = struct{}{}
					}
				}
			})
			require.Len(t, found, len(newest), "the newest version of every row must survive the merge")
		})
	}
}

// TestLoadDataReadsRecreatedFieldAsNull pins that a query reads a field stored with another type than the
// schema has now as null, as it does for tags, instead of failing the whole query.
func TestLoadDataReadsRecreatedFieldAsNull(t *testing.T) {
	pw := openRecreatedFieldPart(t, fs.NewLocalFileSystem(), t.TempDir(), 1, recreatedFieldPart{1, 1, 3, pbv1.ValueTypeInt64})
	for _, typedNumeric := range []bool{true, false} {
		for _, schemaType := range []pbv1.ValueType{pbv1.ValueTypeInt64, pbv1.ValueTypeFloat64, pbv1.ValueTypeStr} {
			iterator := &partMergeIter{}
			iterator.mustInitFromPart(pw.p)
			reader := &blockReader{}
			reader.init([]*partMergeIter{iterator})
			require.True(t, reader.nextBlockMetadata())

			bc := generateBlockCursor()
			bc.p = pw.p
			bc.bm.copyFrom(&reader.block.bm)
			bc.minTimestamp, bc.maxTimestamp = 1, 3
			bc.fieldProjection = []string{"v", "total"}
			bc.schemaFieldTypes = map[string]pbv1.ValueType{"v": schemaType, "total": pbv1.ValueTypeInt64}
			tmpBlock := generateBlock()
			require.True(t, bc.loadData(tmpBlock, typedNumeric))
			for row, ts := range bc.timestamps {
				if schemaType != pbv1.ValueTypeInt64 {
					require.Nil(t, bc.findFieldColumn("v").rowBytes(row))
				} else {
					require.Equal(t, recreatedFieldValue(pbv1.ValueTypeInt64, ts), bc.findFieldColumn("v").rowBytes(row))
				}
				require.Equal(t, convert.Int64ToBytes(ts), bc.findFieldColumn("total").rowBytes(row))
			}
			releaseBlock(tmpBlock)
			releaseBlockCursor(bc)
		}
	}
}
