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
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/encoding"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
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

// largestPooledDecoder empties the decoder pool and returns the size of the largest buffer in it.
func largestPooledDecoder() int {
	largest := 0
	var decoders []*encoding.BytesBlockDecoder
	for {
		decoder := generateColumnValuesDecoder()
		decoders = append(decoders, decoder)
		if decoder.BackingCap() == 0 {
			break
		}
		largest = max(largest, decoder.BackingCap())
		decoder.DetachBacking()
	}
	for _, decoder := range decoders {
		releaseColumnValuesDecoder(decoder)
	}
	return largest
}

// TestMergeReleasesDecoderAfterSeparateBlocks pins that blocks written ahead of the tail of a split block do not
// pile up in the decoder, so the memory of a merge does not grow with the number of such blocks.
func TestMergeReleasesDecoderAfterSeparateBlocks(t *testing.T) {
	const textBlocks = 12
	root := t.TempDir()
	fileSystem := fs.NewLocalFileSystem()
	inputs := []*partWrapper{
		// The first two parts are merged and split. The tail starts after every block of the third part.
		openRecreatedFieldPart(t, fileSystem, root, 1, recreatedFieldPart{1, 32, maxBlockLength, pbv1.ValueTypeInt64}),
		openRecreatedFieldPart(t, fileSystem, root, 2, recreatedFieldPart{2, 32, maxBlockLength, pbv1.ValueTypeInt64}),
		openRecreatedFieldPart(t, fileSystem, root, 3, recreatedFieldPart{3, 1, textBlocks * maxBlockLength, pbv1.ValueTypeStr}),
	}
	textSize := 0
	for ts := range textBlocks * maxBlockLength {
		textSize += len(recreatedFieldValue(pbv1.ValueTypeStr, int64(ts+3)))
	}
	largestPooledDecoder()
	merged, err := (&tsTable{pm: protector.Nop{}}).mergeParts(fileSystem, make(chan struct{}), inputs, 100, root)
	require.NoError(t, err)
	t.Cleanup(merged.decRef)
	require.Less(t, largestPooledDecoder(), textSize/2, "the decoder must not hold all separate blocks together")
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

// TestMigrationCopyKeepsValuesOfRecreatedField pins that the row-level copy of a merged part, whose blocks store
// a field with different types, keeps every value with the type it was written with. The rows of all blocks used
// to go into one column of the last row's type.
func TestMigrationCopyKeepsValuesOfRecreatedField(t *testing.T) {
	const (
		intType    = pbv1.ValueTypeInt64
		floatType  = pbv1.ValueTypeFloat64
		stringType = pbv1.ValueTypeStr
	)
	for _, tt := range []struct {
		name          string
		before, after pbv1.ValueType
	}{
		{name: "int to string", before: intType, after: stringType},
		{name: "string to int", before: stringType, after: intType},
		{name: "int to float", before: intType, after: floatType},
		{name: "float to int", before: floatType, after: intType},
	} {
		t.Run(tt.name, func(t *testing.T) {
			root, target := t.TempDir(), t.TempDir()
			fileSystem := fs.NewLocalFileSystem()
			day := time.Date(2026, 1, 1, 0, 0, 0, 0, time.Local)
			hour := int64(time.Hour)
			// The last row belongs to the next day, so the copy has to split the part.
			inputs := []*partWrapper{
				openRecreatedFieldPart(t, fileSystem, root, 1, recreatedFieldPart{day.UnixNano(), hour, 3, tt.before}),
				openRecreatedFieldPart(t, fileSystem, root, 2, recreatedFieldPart{day.UnixNano() + 10*hour, 14 * hour, 2, tt.after}),
			}
			merged, err := (&tsTable{pm: protector.Nop{}}).mergeParts(fileSystem, make(chan struct{}), inputs, 100, root)
			require.NoError(t, err)
			t.Cleanup(merged.decRef)

			flushCh := make(chan flushJob)
			go runFlushWorker(flushCh, fileSystem)
			defer close(flushCh)
			decoder := generateColumnValuesDecoder()
			defer releaseColumnValuesDecoder(decoder)
			result, err := slowCopyOnePart(processPartInput{
				decoder:       decoder,
				fileSystem:    fileSystem,
				segStates:     newSegStateRegistry(),
				partIDGen:     &atomic.Uint64{},
				flushCh:       flushCh,
				tagProjection: []model.TagProjection{{Family: "default", Names: []string{"tag"}}},
				shardName:     "shard-0",
				shardDir:      root,
				dstGroupRoot:  target,
				ir:            storage.IntervalRule{Unit: storage.DAY, Num: 1},
			}, 100)
			require.NoError(t, err)
			require.Equal(t, int64(5), result.rows)

			copies, err := filepath.Glob(filepath.Join(target, "*", "shard-0", "*"))
			require.NoError(t, err)
			require.Len(t, copies, 2)
			rows := 0
			for _, dir := range copies {
				id, parseErr := strconv.ParseUint(filepath.Base(dir), 16, 64)
				require.NoError(t, parseErr)
				copied := newPartWrapper(nil, mustOpenFilePart(id, filepath.Dir(dir), fileSystem))
				t.Cleanup(copied.decRef)
				walkMergeTestPart(t, copied.p, func(b *blockPointer) {
					require.Len(t, b.field.columns, 2)
					for row, ts := range b.timestamps {
						valueType := tt.before
						if b.versions[row] == 2 {
							valueType = tt.after
						}
						require.Equal(t, valueType, b.field.columns[1].valueType)
						require.Equal(t, recreatedFieldValue(valueType, ts), b.field.columns[1].rowBytes(row))
						require.Equal(t, convert.Int64ToBytes(ts), b.field.columns[0].rowBytes(row))
						rows++
					}
				})
			}
			require.Equal(t, 5, rows)
		})
	}
}

// TestOrderOfSeparateBlocks pins which blocks of a merge stay apart and which of the two is written first.
func TestOrderOfSeparateBlocks(t *testing.T) {
	block := func(sid common.SeriesID, first int64, valueType pbv1.ValueType) *blockPointer {
		b := &blockPointer{}
		b.timestamps = []int64{first}
		b.field.columns = []column{{name: "v", valueType: valueType}}
		b.bm.seriesID = sid
		b.bm.count = 1
		b.bm.timestamps.min, b.bm.timestamps.max = first, first
		b.bm.field.columnMetadata = []columnMetadata{{name: "v", valueType: valueType}}
		return b
	}
	pending := block(1, 10, pbv1.ValueTypeInt64)
	require.Equal(t, mergeable, orderOfSeparateBlocks(pending, block(1, 5, pbv1.ValueTypeInt64)))
	require.Equal(t, pendingBlockFirst, orderOfSeparateBlocks(pending, block(2, 5, pbv1.ValueTypeInt64)))
	require.Equal(t, pendingBlockFirst, orderOfSeparateBlocks(pending, block(1, 10, pbv1.ValueTypeStr)))
	require.Equal(t, nextBlockFirst, orderOfSeparateBlocks(pending, block(1, 5, pbv1.ValueTypeStr)))
	pending.bm.count = maxBlockLength
	require.Equal(t, pendingBlockFirst, orderOfSeparateBlocks(pending, block(1, 11, pbv1.ValueTypeInt64)))
}

// TestProjectFieldColumns pins that a field the block lacks, or stores with another type, reads as null.
func TestProjectFieldColumns(t *testing.T) {
	stored := []columnMetadata{
		{name: "total", valueType: pbv1.ValueTypeInt64, dataBlock: dataBlock{offset: 1, size: 2}},
		{name: "v", valueType: pbv1.ValueTypeInt64, dataBlock: dataBlock{offset: 3, size: 4}},
	}
	schemaTypes := map[string]pbv1.ValueType{"total": pbv1.ValueTypeInt64, "v": pbv1.ValueTypeStr}
	require.Equal(t, []columnMetadata{
		{name: "v", valueType: pbv1.ValueTypeUnknown},
		stored[0],
		{name: "missing", valueType: pbv1.ValueTypeUnknown},
	}, projectFieldColumns([]string{"v", "total", "missing"}, stored, schemaTypes))
	require.Equal(t, []columnMetadata{stored[1]}, projectFieldColumns([]string{"v"}, stored, nil))
}
