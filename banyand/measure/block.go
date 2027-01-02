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
	"math"
	"os"
	"slices"
	"sort"
	"sync/atomic"

	"github.com/apache/skywalking-banyandb/api/common"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/bytes"
	"github.com/apache/skywalking-banyandb/pkg/encoding"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/pool"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

type block struct {
	timestamps []int64

	versions []int64

	tagFamilies []columnFamily

	field columnFamily
}

func (b *block) reset() {
	b.timestamps = b.timestamps[:0]
	b.versions = b.versions[:0]

	tff := b.tagFamilies
	for i := range tff {
		tff[i].reset()
	}
	b.tagFamilies = tff[:0]
	b.field.reset()
}

func (b *block) mustInitFromDataPoints(timestamps []int64, versions []int64, tagFamilies [][]nameValues, fields []nameValues) {
	b.reset()
	size := len(timestamps)
	if size == 0 {
		return
	}
	if size != len(tagFamilies) {
		logger.Panicf("the number of timestamps %d must match the number of tagFamilies %d", size, len(tagFamilies))
	}
	if size != len(fields) {
		logger.Panicf("the number of timestamps %d must match the number of fields %d", size, len(fields))
	}

	assertTimestampsSorted(timestamps)
	b.timestamps = append(b.timestamps, timestamps...)
	b.versions = append(b.versions, versions...)
	b.mustInitFromTagsAndFields(tagFamilies, fields)
}

func assertTimestampsSorted(timestamps []int64) {
	for i := range timestamps {
		if i > 0 && timestamps[i-1] > timestamps[i] {
			logger.Panicf("data points must be sorted by timestamp; got the previous data point with bigger timestamp %d than the current data point with timestamp %d",
				timestamps[i-1], timestamps[i])
		}
	}
}

func (b *block) mustInitFromTagsAndFields(tagFamilies [][]nameValues, fields []nameValues) {
	dataPointsLen := len(tagFamilies)
	if dataPointsLen == 0 {
		return
	}
	for i, tff := range tagFamilies {
		b.processTagFamilies(tff, i, dataPointsLen)
	}
	for i, f := range fields {
		columns := b.field.resizeColumns(len(f.values))
		for j, t := range f.values {
			columns[j].name = t.name
			columns[j].resizeValues(dataPointsLen)
			columns[j].valueType = t.valueType
			columns[j].values[i] = t.marshal()
		}
	}
}

func (b *block) processTagFamilies(tff []nameValues, i int, dataPointsLen int) {
	tagFamilies := b.resizeTagFamilies(len(tff))
	for j, tf := range tff {
		tagFamilies[j].name = tf.name
		b.processTags(tf, j, i, dataPointsLen)
	}
}

func (b *block) processTags(tf nameValues, columnFamilyIdx, i int, dataPointsLen int) {
	columns := b.tagFamilies[columnFamilyIdx].resizeColumns(len(tf.values))
	for j, t := range tf.values {
		columns[j].name = t.name
		columns[j].resizeValues(dataPointsLen)
		columns[j].valueType = t.valueType
		columns[j].values[i] = t.marshal()
	}
}

func (b *block) resizeTagFamilies(tagFamiliesLen int) []columnFamily {
	tff := b.tagFamilies[:0]
	if n := tagFamiliesLen - cap(tff); n > 0 {
		tff = append(tff[:cap(tff)], make([]columnFamily, n)...)
	}
	tff = tff[:tagFamiliesLen]
	b.tagFamilies = tff
	return tff
}

func (b *block) Len() int {
	return len(b.timestamps)
}

func (b *block) mustWriteTo(sid common.SeriesID, bm *blockMetadata, ww *writers) {
	b.validate()
	bm.reset()

	bm.seriesID = sid
	bm.uncompressedSizeBytes = b.uncompressedSizeBytes()
	bm.count = uint64(b.Len())

	mustWriteTimestampsTo(&bm.timestamps, b.timestamps, b.versions, &ww.timestampsWriter)

	for ti := range b.tagFamilies {
		b.marshalTagFamily(b.tagFamilies[ti], bm, ww)
	}

	f := b.field
	cc := f.columns
	cmm := bm.field.resizeColumnMetadata(len(cc))
	for i := range cc {
		cc[i].mustWriteTo(&cmm[i], &ww.fieldValuesWriter)
	}
}

func (b *block) validate() {
	timestamps := b.timestamps
	for i := 1; i < len(timestamps); i++ {
		if timestamps[i-1] > timestamps[i] {
			logger.Panicf("log entries must be sorted by timestamp; got the previous entry with bigger timestamp %d than the current entry with timestamp %d",
				timestamps[i-1], timestamps[i])
		}
	}

	itemsCount := len(timestamps)
	tff := b.tagFamilies
	for _, tf := range tff {
		for _, c := range tf.columns {
			if c.rowCount() != itemsCount {
				logger.Panicf("unexpected number of values for tags %q: got %d; want %d", c.name, c.rowCount(), itemsCount)
			}
		}
	}
	ff := b.field
	for _, f := range ff.columns {
		if f.rowCount() != itemsCount {
			logger.Panicf("unexpected number of values for fields %q: got %d; want %d", f.name, f.rowCount(), itemsCount)
		}
	}
}

func (b *block) marshalTagFamily(tf columnFamily, bm *blockMetadata, ww *writers) {
	hw, w := ww.getColumnMetadataWriterAndColumnWriter(tf.name)
	cc := tf.columns
	if bm.tagType == nil {
		bm.tagType = make(tagType)
	}
	tagTypes := bm.tagType[tf.name]
	if tagTypes == nil {
		tagTypes = make(map[string]pbv1.ValueType, len(cc))
		bm.tagType[tf.name] = tagTypes
	}
	cfm := generateColumnFamilyMetadata()
	cmm := cfm.resizeColumnMetadata(len(cc))
	for i := range cc {
		cc[i].mustWriteTo(&cmm[i], w)
		tagTypes[cc[i].name] = cc[i].valueType
	}
	bb := bigValuePool.Generate()
	defer bigValuePool.Release(bb)
	bb.Buf = cfm.marshal(bb.Buf)
	releaseColumnFamilyMetadata(cfm)
	tfm := bm.getTagFamilyMetadata(tf.name)
	tfm.offset = hw.bytesWritten
	tfm.size = uint64(len(bb.Buf))
	if tfm.size > maxTagFamiliesMetadataSize {
		logger.Panicf("too big columnFamilyMetadataSize: %d bytes; mustn't exceed %d bytes", tfm.size, maxTagFamiliesMetadataSize)
	}
	hw.MustWrite(bb.Buf)
}

func (b *block) unmarshalTagFamily(decoder *encoding.BytesBlockDecoder, tfIndex int, name string,
	columnFamilyMetadataBlock *dataBlock, tagProjection []string, metaReader, valueReader fs.Reader, count int,
	schemaTagTypes map[string]pbv1.ValueType, typedNumeric bool,
) {
	if len(tagProjection) < 1 {
		return
	}
	bb := bigValuePool.Generate()
	bb.Buf = bytes.ResizeExact(bb.Buf, int(columnFamilyMetadataBlock.size))
	fs.MustReadData(metaReader, int64(columnFamilyMetadataBlock.offset), bb.Buf)
	cfm := generateColumnFamilyMetadata()
	defer releaseColumnFamilyMetadata(cfm)
	_, err := cfm.unmarshal(bb.Buf)
	if err != nil {
		logger.Panicf("%s: cannot unmarshal columnFamilyMetadata: %v", metaReader.Path(), err)
	}
	bigValuePool.Release(bb)
	b.tagFamilies[tfIndex].name = name
	cc := b.tagFamilies[tfIndex].resizeColumns(len(tagProjection))
NEXT:
	for j := range tagProjection {
		tp := tagProjection[j]
		schemaType, hasSchemaType := schemaTagTypes[tp]
		if hasSchemaType {
			typedName := encodeTypedColumn(tp, schemaType)
			for i := range cfm.columnMetadata {
				if cfm.columnMetadata[i].name == typedName {
					cc[j].mustReadValues(decoder, valueReader, cfm.columnMetadata[i], uint64(b.Len()), typedNumeric)
					cc[j].name = tp
					continue NEXT
				}
			}
		}
		for i := range cfm.columnMetadata {
			if cfm.columnMetadata[i].name == tp {
				if hasSchemaType && cfm.columnMetadata[i].valueType != schemaType {
					continue
				}
				cc[j].mustReadValues(decoder, valueReader, cfm.columnMetadata[i], uint64(b.Len()), typedNumeric)
				continue NEXT
			}
		}
		cc[j].name = tp
		cc[j].valueType = pbv1.ValueTypeUnknown
		cc[j].resizeValues(count)
		for k := range cc[j].values {
			cc[j].values[k] = nil
		}
	}
}

func (b *block) unmarshalTagFamilyFromSeqReaders(decoder *encoding.BytesBlockDecoder, tfIndex int, name string,
	columnFamilyMetadataBlock *dataBlock, metaReader, valueReader *seqReader, typedNumeric bool,
) {
	if columnFamilyMetadataBlock.offset != metaReader.bytesRead {
		logger.Panicf("offset %d must be equal to bytesRead %d", columnFamilyMetadataBlock.offset, metaReader.bytesRead)
	}
	bb := bigValuePool.Generate()
	bb.Buf = bytes.ResizeExact(bb.Buf, int(columnFamilyMetadataBlock.size))
	metaReader.mustReadFull(bb.Buf)
	cfm := generateColumnFamilyMetadata()
	defer releaseColumnFamilyMetadata(cfm)
	_, err := cfm.unmarshal(bb.Buf)
	if err != nil {
		logger.Panicf("%s: cannot unmarshal columnFamilyMetadata: %v", metaReader.Path(), err)
	}
	bigValuePool.Release(bb)
	b.tagFamilies[tfIndex].name = name

	cc := b.tagFamilies[tfIndex].resizeColumns(len(cfm.columnMetadata))
	for i := range cfm.columnMetadata {
		cc[i].mustSeqReadValues(decoder, valueReader, cfm.columnMetadata[i], uint64(b.Len()), typedNumeric)
	}
}

func (b *block) uncompressedSizeBytes() uint64 {
	dataPointsCount := uint64(b.Len())

	n := dataPointsCount * (8 + 8) // 8 bytes for timestamp and 8 bytes for version

	tff := b.tagFamilies
	for i := range tff {
		tf := tff[i]
		n += uint64(len(tf.name))
		for _, c := range tf.columns {
			n += uint64(len(c.name))
			n += c.bytesSize()
		}
	}

	ff := b.field
	for i := range ff.columns {
		c := ff.columns[i]
		nameLen := uint64(len(c.name))
		switch c.form {
		case numericFormInt64, numericFormFloat64:
			n += uint64(c.rowCount()) * (nameLen + 8)
		default:
			for _, v := range c.values {
				if len(v) > 0 {
					n += nameLen + uint64(len(v))
				}
			}
		}
	}
	return n
}

// mustReadFrom loads the block bm describes. typedNumeric lets null-free
// int64/float64 columns load in their typed form (see column.mustReadValues);
// callers must pass true only if every reader of the block understands it.
func (b *block) mustReadFrom(decoder *encoding.BytesBlockDecoder, p *part, bm blockMetadata,
	schemaTagTypes map[string]pbv1.ValueType, typedNumeric bool,
) {
	b.reset()

	b.timestamps, b.versions = mustReadTimestampsFrom(b.timestamps, b.versions, &bm.timestamps, int(bm.count), p.timestamps)

	cc := b.field.resizeColumns(len(bm.field.columnMetadata))
	for i := range cc {
		cc[i].mustReadValues(decoder, p.fieldValues, bm.field.columnMetadata[i], bm.count, typedNumeric)
	}

	_ = b.resizeTagFamilies(len(bm.tagProjection))
	for i := range bm.tagProjection {
		name := bm.tagProjection[i].Family
		block, ok := bm.tagFamilies[name]
		if !ok {
			b.tagFamilies[i].name = name
			b.tagFamilies[i].resizeColumns(len(bm.tagProjection[i].Names))
			for j := range bm.tagProjection[i].Names {
				b.tagFamilies[i].columns[j].name = bm.tagProjection[i].Names[j]
				b.tagFamilies[i].columns[j].valueType = pbv1.ValueTypeUnknown
				b.tagFamilies[i].columns[j].resizeValues(int(bm.count))
				for k := range bm.count {
					b.tagFamilies[i].columns[j].values[k] = nil
				}
			}
			continue
		}
		b.unmarshalTagFamily(decoder, i, name, block,
			bm.tagProjection[i].Names, p.tagFamilyMetadata[name],
			p.tagFamilies[name], int(bm.count), schemaTagTypes, typedNumeric)
	}
}

func (b *block) mustSeqReadFrom(decoder *encoding.BytesBlockDecoder, seqReaders *seqReaders, bm blockMetadata, typedNumeric bool) {
	b.reset()

	b.timestamps, b.versions = mustSeqReadTimestampsFrom(b.timestamps, b.versions, &bm.timestamps, int(bm.count), &seqReaders.timestamps)

	cc := b.field.resizeColumns(len(bm.field.columnMetadata))
	for i := range cc {
		cc[i].mustSeqReadValues(decoder, &seqReaders.fieldValues, bm.field.columnMetadata[i], bm.count, typedNumeric)
	}
	_ = b.resizeTagFamilies(len(bm.tagFamilies))
	keys := make([]string, 0, len(bm.tagFamilies))
	for k := range bm.tagFamilies {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for i, name := range keys {
		block := bm.tagFamilies[name]
		b.unmarshalTagFamilyFromSeqReaders(decoder, i, name, block,
			seqReaders.tagFamilyMetadata[name], seqReaders.tagFamilies[name], typedNumeric)
	}
}

// For testing purpose only.
func (b *block) sortTagFamilies() {
	sort.Slice(b.tagFamilies, func(i, j int) bool {
		return b.tagFamilies[i].name < b.tagFamilies[j].name
	})
}

func mustWriteTimestampsTo(tm *timestampsMetadata, timestamps, versions []int64, timestampsWriter *writer) {
	tm.reset()

	bb := bigValuePool.Generate()
	defer bigValuePool.Release(bb)
	bb.Buf, tm.encodeType, tm.min = encoding.Int64ListToBytes(bb.Buf[:0], timestamps)
	tm.encodeType = encoding.GetVersionType(tm.encodeType)
	if tm.encodeType == encoding.EncodeTypeUnknown {
		logger.Panicf("unexpected encodeType %d", tm.encodeType)
		return
	}
	tm.max = timestamps[len(timestamps)-1]
	tm.offset = timestampsWriter.bytesWritten
	tm.versionOffset = uint64(len(bb.Buf))
	timestampsWriter.MustWrite(bb.Buf)
	bb.Buf, tm.versionEncodeType, tm.versionFirst = encoding.Int64ListToBytes(bb.Buf[:0], versions)
	tm.size = tm.versionOffset + uint64(len(bb.Buf))
	timestampsWriter.MustWrite(bb.Buf)
}

func mustReadTimestampsFrom(timestamps, versions []int64, tm *timestampsMetadata, count int, reader fs.Reader) ([]int64, []int64) {
	bb := bigValuePool.GenerateBounded(2 * max(int(tm.size), 64*1024))
	defer bigValuePool.Release(bb)
	bb.Buf = bytes.ResizeExact(bb.Buf, int(tm.size))
	fs.MustReadData(reader, int64(tm.offset), bb.Buf)
	return mustDecodeTimestampsWithVersions(timestamps, versions, tm, count, reader.Path(), bb.Buf)
}

func mustSeqReadTimestampsFrom(timestamps, versions []int64, tm *timestampsMetadata, count int, reader *seqReader) ([]int64, []int64) {
	if tm.offset != reader.bytesRead {
		logger.Panicf("offset %d must be equal to bytesRead %d", tm.offset, reader.bytesRead)
	}
	bb := bigValuePool.Generate()
	defer bigValuePool.Release(bb)
	bb.Buf = bytes.ResizeExact(bb.Buf, int(tm.size))
	reader.mustReadFull(bb.Buf)
	return mustDecodeTimestampsWithVersions(timestamps, versions, tm, count, reader.Path(), bb.Buf)
}

func mustDecodeTimestampsWithVersions(timestamps, versions []int64, tm *timestampsMetadata, count int, path string, src []byte) ([]int64, []int64) {
	var err error
	t := encoding.GetCommonType(tm.encodeType)
	if t == encoding.EncodeTypeUnknown {
		logger.Panicf("unexpected encodeType %d", tm.encodeType)
	}
	if tm.size < tm.versionOffset {
		logger.Panicf("size %d must be greater than versionOffset %d", tm.size, tm.versionOffset)
	}
	timestamps, err = encoding.BytesToInt64List(timestamps, src[:tm.versionOffset], t, tm.min, count)
	if err != nil {
		logger.Panicf("%s: cannot unmarshal timestamps with versions: %v", path, err)
	}
	versions, err = encoding.BytesToInt64List(versions, src[tm.versionOffset:], tm.versionEncodeType, tm.versionFirst, count)
	if err != nil {
		logger.Panicf("%s: cannot unmarshal versions: %v", path, err)
	}
	return timestamps, versions
}

func generateBlock() *block {
	v := blockPool.Get()
	if v == nil {
		return &block{}
	}
	return v
}

func releaseBlock(b *block) {
	b.reset()
	blockPool.Put(b)
}

var blockPool = pool.Register[*block]("measure-block")

// blockCursor is one decoded block of one series, read by a query.
//
// It is reference-counted. The query holds one reference from generateBlockCursor
// until it calls releaseBlockCursor; every batch whose string, bytes or
// string-array cells borrow from the cursor's decoded buffers (see
// borrowTagRows) holds one more through vectorized.Owners. The cursor is reset
// and pooled only when the count reaches zero, so a borrowed cell stays valid
// until the last batch that holds it is released.
type blockCursor struct {
	schemaTagTypes map[string]pbv1.ValueType
	// schemaFieldTypes holds the current type of each field. A block that stores a field with another type
	// was written before the field was recreated, and its values read as null.
	schemaFieldTypes map[string]pbv1.ValueType
	// res is the scan's memory reservation for this cursor, released when the
	// last reference goes (see releaseBlockCursor). It is nil outside a window scan.
	res *scanReservation
	// sliceTracker is the query tracker a time-slice clone's own memory (sliceCharge bytes) is
	// charged to, released with the cursor's last reference (see sliceMergeUnit). It is nil for a
	// cursor that is not a slice clone.
	sliceTracker *vectorized.MemoryTracker
	p            *part
	fields       columnFamily
	timestamps   []int64
	versions     []int64
	tagFamilies  []columnFamily
	// spareBacking is the decoder's backing array detached by compactValues; releaseLoadBlock
	// returns it to decodeBackingPool once the temporary block that views it is released.
	spareBacking        []byte
	tagProjection       []model.TagProjection
	fieldProjection     []string
	columnValuesDecoder encoding.BytesBlockDecoder
	bm                  blockMetadata
	idx                 int
	sliceCharge         int64
	minTimestamp        int64
	maxTimestamp        int64
	// compactedBytes is the size of the buffer compactValues copied the cell values into.
	compactedBytes uint64
	refs           atomic.Int32
	shardID        common.ShardID
	// compacted is set when compactValues released the decoded block.
	compacted bool
}

// Retain adds one reference. The caller must already hold one.
func (bc *blockCursor) Retain() { bc.refs.Add(1) }

// Release drops one reference; at zero the cursor is recycled. It implements
// vectorized.Owner.
func (bc *blockCursor) Release() { releaseBlockCursor(bc) }

func (bc *blockCursor) reset() {
	bc.idx = 0
	bc.p = nil
	bc.res = nil
	bc.shardID = 0
	bc.bm.reset()
	bc.minTimestamp = 0
	bc.maxTimestamp = 0
	bc.spareBacking = nil
	bc.compacted = false
	bc.compactedBytes = 0
	bc.tagProjection = bc.tagProjection[:0]
	bc.fieldProjection = bc.fieldProjection[:0]
	bc.schemaTagTypes = nil
	bc.schemaFieldTypes = nil

	bc.timestamps = bc.timestamps[:0]
	bc.versions = bc.versions[:0]

	tff := bc.tagFamilies
	for i := range tff {
		tff[i].reset()
	}
	bc.tagFamilies = tff[:0]
	bc.fields.reset()
}

func (bc *blockCursor) init(p *part, bm *blockMetadata, queryOpts queryOptions) {
	bc.reset()
	bc.p = p
	bc.bm.copyFrom(bm)
	bc.minTimestamp = queryOpts.minTimestamp
	bc.maxTimestamp = queryOpts.maxTimestamp
	bc.tagProjection = queryOpts.TagProjection
	bc.fieldProjection = queryOpts.FieldProjection
	bc.schemaTagTypes = queryOpts.schemaTagTypes
	bc.schemaFieldTypes = queryOpts.schemaFieldTypes
}

func (bc *blockCursor) copyAllTo(r *model.MeasureResult, storedIndexValue map[common.SeriesID]map[string]*modelv1.TagValue,
	tagProjection []model.TagProjection, desc bool,
) {
	var idx, offset int
	if desc {
		idx = 0
		offset = bc.idx + 1
	} else {
		idx = bc.idx
		offset = len(bc.timestamps)
	}
	if offset <= idx {
		return
	}
	size := offset - idx
	r.SID = bc.bm.seriesID
	r.Timestamps = append(r.Timestamps, bc.timestamps[idx:offset]...)
	r.Versions = append(r.Versions, bc.versions[idx:offset]...)
	for i := 0; i < size; i++ {
		r.ShardIDs = append(r.ShardIDs, bc.shardID)
	}
	if desc {
		slices.Reverse(r.Timestamps)
		slices.Reverse(r.Versions)
	}
	var indexValue map[string]*modelv1.TagValue
	if storedIndexValue != nil {
		indexValue = storedIndexValue[r.SID]
	}
OUTER:
	for _, tp := range tagProjection {
		tf := model.TagFamily{
			Name: tp.Family,
		}
		var cf *columnFamily
		for _, tagName := range tp.Names {
			t := model.Tag{
				Name: tagName,
			}
			if indexValue != nil && indexValue[tagName] != nil {
				t.Values = make([]*modelv1.TagValue, size)
				for i := 0; i < size; i++ {
					t.Values[i] = indexValue[tagName]
				}
				tf.Tags = append(tf.Tags, t)
				continue
			}
			if cf == nil {
				for i := range bc.tagFamilies {
					if bc.tagFamilies[i].name == tp.Family {
						cf = &bc.tagFamilies[i]
						break
					}
				}
			}
			if cf == nil {
				for _, n := range tp.Names {
					t = model.Tag{
						Name:   n,
						Values: make([]*modelv1.TagValue, size),
					}
					for i := 0; i < size; i++ {
						t.Values[i] = pbv1.NullTagValue
					}
					tf.Tags = append(tf.Tags, t)
				}
				r.TagFamilies = append(r.TagFamilies, tf)
				continue OUTER
			}
			var foundTag bool
			for i := range cf.columns {
				if cf.columns[i].name == tagName {
					schemaType, hasSchemaType := bc.schemaTagTypes[tagName]
					if hasSchemaType && cf.columns[i].valueType == schemaType {
						for _, v := range cf.columns[i].values[idx:offset] {
							t.Values = append(t.Values, mustDecodeTagValue(cf.columns[i].valueType, v))
						}
					} else {
						t.Values = make([]*modelv1.TagValue, len(cf.columns[i].values[idx:offset]))
						for j := range t.Values {
							t.Values[j] = pbv1.NullTagValue
						}
					}
					foundTag = true
					break
				}
			}
			if !foundTag {
				t.Values = make([]*modelv1.TagValue, size)
				for i := 0; i < size; i++ {
					t.Values[i] = pbv1.NullTagValue
				}
			} else if desc {
				slices.Reverse(t.Values)
			}
			tf.Tags = append(tf.Tags, t)
		}
		r.TagFamilies = append(r.TagFamilies, tf)
	}
	for _, c := range bc.fields.columns {
		f := model.Field{
			Name: c.name,
		}
		for _, v := range c.values[idx:offset] {
			f.Values = append(f.Values, mustDecodeFieldValue(c.valueType, v))
		}
		if desc {
			slices.Reverse(f.Values)
		}
		r.Fields = append(r.Fields, f)
	}
}

func (bc *blockCursor) copyTo(r *model.MeasureResult, storedIndexValue map[common.SeriesID]map[string]*modelv1.TagValue,
	tagProjection []model.TagProjection,
) {
	r.SID = bc.bm.seriesID
	r.Timestamps = append(r.Timestamps, bc.timestamps[bc.idx])
	r.Versions = append(r.Versions, bc.versions[bc.idx])
	r.ShardIDs = append(r.ShardIDs, bc.shardID)
	var indexValue map[string]*modelv1.TagValue
	if storedIndexValue != nil {
		indexValue = storedIndexValue[r.SID]
	}
	if len(r.TagFamilies) == 0 {
		for _, tp := range tagProjection {
			tf := model.TagFamily{
				Name: tp.Family,
			}
			for _, n := range tp.Names {
				t := model.Tag{
					Name: n,
				}
				tf.Tags = append(tf.Tags, t)
			}
			r.TagFamilies = append(r.TagFamilies, tf)
		}
	}
	for i := range r.TagFamilies {
		tfName := r.TagFamilies[i].Name
		var cf *columnFamily
		for j := range r.TagFamilies[i].Tags {
			tagName := r.TagFamilies[i].Tags[j].Name
			if indexValue != nil && indexValue[tagName] != nil {
				r.TagFamilies[i].Tags[j].Values = append(r.TagFamilies[i].Tags[j].Values, indexValue[tagName])
				continue
			}
			if cf == nil {
				for i := range bc.tagFamilies {
					if bc.tagFamilies[i].name == tfName {
						cf = &bc.tagFamilies[i]
						break
					}
				}
			}
			if cf == nil {
				r.TagFamilies[i].Tags[j].Values = append(r.TagFamilies[i].Tags[j].Values, pbv1.NullTagValue)
				continue
			}
			var foundTag bool
			for _, c := range cf.columns {
				if c.name == tagName {
					schemaType, hasSchemaType := bc.schemaTagTypes[tagName]
					if hasSchemaType && c.valueType == schemaType {
						r.TagFamilies[i].Tags[j].Values = append(r.TagFamilies[i].Tags[j].Values, mustDecodeTagValue(c.valueType, c.values[bc.idx]))
					} else {
						r.TagFamilies[i].Tags[j].Values = append(r.TagFamilies[i].Tags[j].Values, pbv1.NullTagValue)
					}
					foundTag = true
					break
				}
			}
			if !foundTag {
				r.TagFamilies[i].Tags[j].Values = append(r.TagFamilies[i].Tags[j].Values, pbv1.NullTagValue)
			}
		}
	}

	if len(r.Fields) == 0 {
		for _, n := range bc.fieldProjection {
			f := model.Field{
				Name: n,
			}
			r.Fields = append(r.Fields, f)
		}
	}
	for i, c := range bc.fields.columns {
		r.Fields[i].Values = append(r.Fields[i].Values, mustDecodeFieldValue(c.valueType, c.values[bc.idx]))
	}
}

// topNRankings returns the rankings of the current row of a TopN result, which only its block has: the series index has
// the parameters all the rows share.
func (bc *blockCursor) topNRankings() []TopNRanking {
	for i := range bc.tagFamilies {
		if bc.tagFamilies[i].name != TopNTagFamily {
			continue
		}
		for _, c := range bc.tagFamilies[i].columns {
			if c.name == topNParametersTag {
				return parseTopNRankings(c.values[bc.idx])
			}
		}
	}
	return nil
}

// mergeTopNResult merges the current row into the last one of r. rankings are the ones of that row, and it returns the
// ones of the merged row.
func (bc *blockCursor) mergeTopNResult(r *model.MeasureResult, storedIndexValue map[common.SeriesID]map[string]*modelv1.TagValue,
	topN int32, sort modelv1.Sort, fieldType databasev1.FieldType, rankings []TopNRanking,
) []TopNRanking {
	r.SID = bc.bm.seriesID
	var indexValue map[string]*modelv1.TagValue
	if storedIndexValue != nil {
		indexValue = storedIndexValue[r.SID]
	}
	for i := range r.TagFamilies {
		tfName := r.TagFamilies[i].Name
		var cf *columnFamily
		for j := range r.TagFamilies[i].Tags {
			tagName := r.TagFamilies[i].Tags[j].Name
			if indexValue != nil && indexValue[tagName] != nil {
				r.TagFamilies[i].Tags[j].Values[len(r.TagFamilies[i].Tags[j].Values)-1] = indexValue[tagName]
				continue
			}
			if cf == nil {
				for i := range bc.tagFamilies {
					if bc.tagFamilies[i].name == tfName {
						cf = &bc.tagFamilies[i]
						break
					}
				}
			}
			for _, c := range cf.columns {
				if c.name == tagName {
					schemaType, hasSchemaType := bc.schemaTagTypes[tagName]
					if hasSchemaType && c.valueType == schemaType {
						r.TagFamilies[i].Tags[j].Values[len(r.TagFamilies[i].Tags[j].Values)-1] = mustDecodeTagValue(c.valueType, c.values[bc.idx])
					} else {
						r.TagFamilies[i].Tags[j].Values[len(r.TagFamilies[i].Tags[j].Values)-1] = pbv1.NullTagValue
					}
					break
				}
			}
		}
	}

	decoder := GenerateTopNValuesDecoder()
	defer ReleaseTopNValuesDecoder(decoder)

	uTimestamps := uint64(bc.timestamps[bc.idx])
	oldVersion, newVersion := r.Versions[len(r.Versions)-1], bc.versions[bc.idx]
	newRankings := bc.topNRankings()

	for i, c := range bc.fields.columns {
		srcFieldValue := r.Fields[i].Values[len(r.Fields[i].Values)-1]
		destFieldValue := mustDecodeFieldValue(c.valueType, c.values[bc.idx])

		var merged []byte
		var mergeErr error
		if len(rankings) > 0 || len(newRankings) > 0 {
			merged, rankings, mergeErr = joinTopNValues(
				topNRow{data: srcFieldValue.GetBinaryData(), version: oldVersion, rankings: rankings},
				topNRow{data: destFieldValue.GetBinaryData(), version: newVersion, rankings: newRankings},
				topN, sort, decoder, fieldType,
			)
		} else {
			merged, mergeErr = MergeTopNBinaryValues(srcFieldValue.GetBinaryData(), destFieldValue.GetBinaryData(), topN, sort, decoder,
				uTimestamps, oldVersion, newVersion, fieldType)
		}
		if mergeErr != nil {
			log.Error().Err(mergeErr).Msg("failed to merge topN values, skip current batch")
			continue
		}

		r.Fields[i].Values[len(r.Fields[i].Values)-1] = &modelv1.FieldValue{
			Value: &modelv1.FieldValue_BinaryData{
				BinaryData: merged,
			},
		}
	}

	r.Versions[len(r.Versions)-1] = max(oldVersion, newVersion)
	return rankings
}

func (bc *blockCursor) replace(r *model.MeasureResult, storedIndexValue map[common.SeriesID]map[string]*modelv1.TagValue) {
	r.SID = bc.bm.seriesID
	r.Versions[len(r.Versions)-1] = bc.versions[bc.idx]
	var indexValue map[string]*modelv1.TagValue
	if storedIndexValue != nil {
		indexValue = storedIndexValue[r.SID]
	}
	for i := range r.TagFamilies {
		tfName := r.TagFamilies[i].Name
		var cf *columnFamily
		for j := range r.TagFamilies[i].Tags {
			tagName := r.TagFamilies[i].Tags[j].Name
			if indexValue != nil && indexValue[tagName] != nil {
				r.TagFamilies[i].Tags[j].Values[len(r.TagFamilies[i].Tags[j].Values)-1] = indexValue[tagName]
				continue
			}
			if cf == nil {
				for i := range bc.tagFamilies {
					if bc.tagFamilies[i].name == tfName {
						cf = &bc.tagFamilies[i]
						break
					}
				}
			}
			for _, c := range cf.columns {
				if c.name == tagName {
					schemaType, hasSchemaType := bc.schemaTagTypes[tagName]
					if hasSchemaType && c.valueType == schemaType {
						r.TagFamilies[i].Tags[j].Values[len(r.TagFamilies[i].Tags[j].Values)-1] = mustDecodeTagValue(c.valueType, c.values[bc.idx])
					} else {
						r.TagFamilies[i].Tags[j].Values[len(r.TagFamilies[i].Tags[j].Values)-1] = pbv1.NullTagValue
					}
					break
				}
			}
		}
	}
	for i, c := range bc.fields.columns {
		r.Fields[i].Values[len(r.Fields[i].Values)-1] = mustDecodeFieldValue(c.valueType, c.values[bc.idx])
	}
}

// projectFieldColumns returns the stored column to read for each projected field. A field that the block does
// not store, or stores with another type than the schema has now, gets a column of unknown type, which reads as null.
func projectFieldColumns(projection []string, stored []columnMetadata, schemaTypes map[string]pbv1.ValueType) []columnMetadata {
	columns := make([]columnMetadata, len(projection))
	for i, name := range projection {
		columns[i] = columnMetadata{name: name, valueType: pbv1.ValueTypeUnknown}
		schemaType, hasSchemaType := schemaTypes[name]
		for j := range stored {
			if stored[j].name == name && (!hasSchemaType || stored[j].valueType == schemaType) {
				columns[i] = stored[j]
				break
			}
		}
	}
	return columns
}

// loadData reads the cursor's block into tmpBlock and copies the rows inside the
// query time range into bc. typedNumeric keeps null-free int64/float64 columns in
// their typed form; pass true only when every reader of bc is a batch reader
// that understands column.form (copyAllToBatch, copyToBatch, replaceInBatch).
func (bc *blockCursor) loadData(tmpBlock *block, typedNumeric bool) bool {
	if bc.res != nil && bc.res.budget.shared != nil {
		bc.boundDecodeBacking(tmpBlock)
	}
	tmpBlock.reset()
	bc.bm.field.columnMetadata = projectFieldColumns(bc.fieldProjection, bc.bm.field.columnMetadata, bc.schemaFieldTypes)
	bc.bm.tagProjection = bc.tagProjection
	var tf map[string]*dataBlock
	for _, tp := range bc.tagProjection {
		for tfName, block := range bc.bm.tagFamilies {
			if tp.Family == tfName {
				if tf == nil {
					tf = make(map[string]*dataBlock, len(bc.tagProjection))
				}
				tf[tfName] = block
			}
		}
	}
	bc.bm.tagFamilies = tf
	tmpBlock.mustReadFrom(&bc.columnValuesDecoder, bc.p, bc.bm, bc.schemaTagTypes, typedNumeric)

	start, end, ok := timestamp.FindRange(tmpBlock.timestamps, bc.minTimestamp, bc.maxTimestamp)
	if !ok {
		return false
	}
	bc.timestamps = append(bc.timestamps, tmpBlock.timestamps[start:end+1]...)
	bc.versions = append(bc.versions, tmpBlock.versions[start:end+1]...)
	if bc.res != nil && bc.res.reuse != nil {
		bc.copyDecodedRows(tmpBlock, start, end+1)
		return true
	}

	for _, cf := range tmpBlock.tagFamilies {
		tf := columnFamily{
			name: cf.name,
		}
		for i := range cf.columns {
			column := column{
				name:      cf.columns[i].name,
				valueType: cf.columns[i].valueType,
			}
			if cf.columns[i].rowCount() == 0 {
				continue
			}
			if cf.columns[i].rowCount() != len(tmpBlock.timestamps) {
				logger.Panicf("unexpected number of values for tags %q: got %d; want %d", cf.columns[i].name, cf.columns[i].rowCount(), len(tmpBlock.timestamps))
			}
			column.copyRowsFrom(&cf.columns[i], start, end+1)
			tf.columns = append(tf.columns, column)
		}
		bc.tagFamilies = append(bc.tagFamilies, tf)
	}
	bc.fields.name = tmpBlock.field.name
	for i := range tmpBlock.field.columns {
		if tmpBlock.field.columns[i].rowCount() == 0 {
			continue
		}
		if tmpBlock.field.columns[i].rowCount() != len(tmpBlock.timestamps) {
			logger.Panicf("unexpected number of values for fields %q: got %d; want %d",
				tmpBlock.field.columns[i].name, tmpBlock.field.columns[i].rowCount(), len(tmpBlock.timestamps))
		}
		c := column{
			name:      tmpBlock.field.columns[i].name,
			valueType: tmpBlock.field.columns[i].valueType,
		}

		c.copyRowsFrom(&tmpBlock.field.columns[i], start, end+1)
		bc.fields.columns = append(bc.fields.columns, c)
	}
	if kept := end - start + 1; kept*2 < len(tmpBlock.timestamps) && (bc.res == nil || bc.res.reuse == nil) {
		bc.compactValues()
	}
	return true
}

// compactValues moves the bytes of the cursor's cell values into one buffer of their own
// and drops the decoder's backing array. Cell values are views into that array, so a
// cursor that keeps a few rows of a large block would otherwise keep the whole decoded
// block alive. It is used when the query range covers under half of the block.
func (bc *blockCursor) compactValues() {
	var total int
	each := func(fn func(c *column)) {
		for i := range bc.tagFamilies {
			for j := range bc.tagFamilies[i].columns {
				fn(&bc.tagFamilies[i].columns[j])
			}
		}
		for i := range bc.fields.columns {
			fn(&bc.fields.columns[i])
		}
	}
	each(func(c *column) {
		for _, v := range c.values {
			total += len(v)
		}
	})
	buf := make([]byte, 0, total)
	each(func(c *column) {
		for i, v := range c.values {
			switch {
			case v == nil:
			case len(v) == 0:
				c.values[i] = []byte{}
			default:
				at := len(buf)
				buf = append(buf, v...)
				c.values[i] = buf[at:len(buf):len(buf)]
			}
		}
	})
	bc.spareBacking = bc.columnValuesDecoder.DetachBacking()
	bc.compacted = true
	bc.compactedBytes = uint64(total)
}

var blockCursorPool = pool.Register[*blockCursor]("measure-blockCursor")

// poisonReleasedCursor makes a cursor overwrite every decoded value it owns with
// poisonByte when its last reference is dropped, so a borrowed cell read after
// release returns visibly wrong data, and makes a release beyond the last
// reference panic. It is a test aid, enabled by BYDB_POISON_RELEASED_CURSOR=1 or
// setPoisonReleasedCursor; it costs one pass over the decoded bytes per cursor.
var poisonReleasedCursor atomic.Bool

// poisonByte is the sentinel written over released cursor memory. It is not valid
// UTF-8 on its own and is unlikely to appear in test data.
const poisonByte = 0xDD

func init() {
	poisonReleasedCursor.Store(os.Getenv("BYDB_POISON_RELEASED_CURSOR") == "1")
}

// setPoisonReleasedCursor switches poisoning and returns the previous setting.
func setPoisonReleasedCursor(on bool) bool { return poisonReleasedCursor.Swap(on) }

// generateBlockCursor returns a cursor holding exactly one reference.
func generateBlockCursor() *blockCursor {
	v := blockCursorPool.Get()
	if v == nil {
		v = &blockCursor{}
	}
	v.refs.Store(1)
	return v
}

// releaseBlockCursor drops one reference. The cursor is reset and returned to the
// pool only when the last reference goes; until then batches that borrow its
// decoded buffers keep reading valid data. A release with no reference left is a
// bug: it panics under poisoning and is otherwise ignored, because pooling the
// cursor a second time would hand one cursor to two owners.
func releaseBlockCursor(bc *blockCursor) {
	n := bc.refs.Add(-1)
	if n > 0 {
		return
	}
	if n < 0 {
		bc.refs.Add(1)
		if poisonReleasedCursor.Load() {
			logger.Panicf("blockCursor released more times than it was retained")
		}
		return
	}
	if poisonReleasedCursor.Load() {
		bc.poison()
	}
	// Nothing borrows the decoded buffer any more; let the next block reuse it.
	bc.columnValuesDecoder.Reset()
	if tracker := bc.sliceTracker; tracker != nil {
		bc.sliceTracker = nil
		tracker.Release(bc.sliceCharge)
		bc.sliceCharge = 0
	}
	if res := bc.res; res != nil {
		bc.res = nil
		res.release()
		if res.reuse != nil {
			bc.reset()
			res.reuse.put(bc)
			return
		}
	}
	bc.reset()
	blockCursorPool.Put(bc)
}

// poison overwrites the memory every decoded value of bc points at. Values alias
// the decoder buffer (plain encoding) or a block-sized allocation made by the
// dictionary decoder; overwriting through the values reaches both, and also any
// array the decoder buffer outgrew while it was filled.
//
// Typed numeric columns, timestamps and versions are lent to batches as views of
// the cursor's slices (blockCursor.lendBatch), so they are overwritten too: a
// batch that outlives its cursor reads poisonNumeric instead of its values.
func (bc *blockCursor) poison() {
	for i := range bc.tagFamilies {
		for j := range bc.tagFamilies[i].columns {
			bc.tagFamilies[i].columns[j].poisonNumeric()
			poisonValues(bc.tagFamilies[i].columns[j].values)
		}
	}
	for i := range bc.fields.columns {
		bc.fields.columns[i].poisonNumeric()
		poisonValues(bc.fields.columns[i].values)
	}
	for i := range bc.timestamps {
		bc.timestamps[i] = poisonNumeric
	}
	for i := range bc.versions {
		bc.versions[i] = poisonNumeric
	}
}

// poisonNumeric is the sentinel written over released numeric cursor memory: -1
// as an int64 (all 0xFF bytes) and a NaN as a float64, neither of which a test
// fixture writes.
const poisonNumeric = -1

// poisonNumeric overwrites the typed numeric slices of c.
func (c *column) poisonNumeric() {
	for i := range c.int64s {
		c.int64s[i] = poisonNumeric
	}
	for i := range c.float64s {
		c.float64s[i] = math.NaN()
	}
}

func poisonValues(values [][]byte) {
	for _, v := range values {
		for k := range v {
			v[k] = poisonByte
		}
	}
}

type blockPointer struct {
	block
	bm  blockMetadata
	idx int
}

func (bi *blockPointer) updateMetadata() {
	if len(bi.block.timestamps) == 0 {
		return
	}
	// only update timestamps since they are used for merging
	// blockWriter will recompute all fields
	bi.bm.timestamps.min = bi.block.timestamps[0]
	bi.bm.timestamps.max = bi.block.timestamps[len(bi.timestamps)-1]
}

func (bi *blockPointer) copyFrom(src *blockPointer) {
	bi.reset()
	bi.bm.copyFrom(&src.bm)
	bi.appendAll(src)
}

// detachValues gives a retained merge tail ownership of its byte-backed cells.
// A single compact allocation preserves nil versus empty values without keeping
// the decoder's complete input blocks alive across subsequent splits.
func (bi *blockPointer) detachValues() {
	size := 0
	count := func(columns []column) {
		for _, c := range columns {
			for _, value := range c.values {
				size += len(value)
			}
		}
	}
	count(bi.field.columns)
	for _, family := range bi.tagFamilies {
		count(family.columns)
	}
	payload := make([]byte, size)
	detach := func(columns []column) {
		for i := range columns {
			for j, value := range columns[i].values {
				if value == nil {
					continue
				}
				n := copy(payload, value)
				columns[i].values[j] = payload[:n:n]
				payload = payload[n:]
			}
		}
	}
	detach(bi.field.columns)
	for _, family := range bi.tagFamilies {
		detach(family.columns)
	}
}

func (bi *blockPointer) appendAll(b *blockPointer) {
	if len(b.timestamps) == 0 {
		return
	}
	bi.append(b, len(b.timestamps))
}

var log = logger.GetLogger("measure").Named("block")

func (bi *blockPointer) append(b *blockPointer, offset int) {
	if offset <= b.idx {
		return
	}

	bi.appendTagFamilies(b, offset)

	if len(bi.field.columns) == 0 && len(b.field.columns) > 0 {
		fullFieldAppend(bi, b, offset)
	} else {
		if err := fastFieldAppend(bi, b, offset); err != nil {
			if log.Debug().Enabled() {
				log.Debug().Msgf("fastFieldAppend failed: %v; falling back to fullFieldAppend", err)
			}
			fullFieldAppend(bi, b, offset)
		}
	}

	assertIdxAndOffset("timestamps", len(b.timestamps), bi.idx, offset)
	bi.timestamps = append(bi.timestamps, b.timestamps[b.idx:offset]...)
	assertIdxAndOffset("versions", len(b.versions), bi.idx, offset)
	bi.versions = append(bi.versions, b.versions[b.idx:offset]...)
}

func fastTagAppend(bi, b *blockPointer, offset int) error {
	if len(bi.tagFamilies) != len(b.tagFamilies) {
		return fmt.Errorf("unexpected number of tag families: got %d; want %d", len(b.tagFamilies), len(bi.tagFamilies))
	}
	existingDataSize := len(bi.timestamps)
	for i := range bi.tagFamilies {
		if bi.tagFamilies[i].name != b.tagFamilies[i].name {
			rollbackFastTagAppend(bi, existingDataSize)
			return fmt.Errorf("unexpected tag family name: got %q; want %q", b.tagFamilies[i].name, bi.tagFamilies[i].name)
		}
		if len(bi.tagFamilies[i].columns) != len(b.tagFamilies[i].columns) {
			rollbackFastTagAppend(bi, existingDataSize)
			return fmt.Errorf("unexpected number of tags for tag family %q: got %d; want %d",
				bi.tagFamilies[i].name, len(b.tagFamilies[i].columns), len(bi.tagFamilies[i].columns))
		}
		for j := range bi.tagFamilies[i].columns {
			if bi.tagFamilies[i].columns[j].name != b.tagFamilies[i].columns[j].name {
				rollbackFastTagAppend(bi, existingDataSize)
				return fmt.Errorf("unexpected tag name for tag family %q: got %q; want %q",
					bi.tagFamilies[i].name, b.tagFamilies[i].columns[j].name, bi.tagFamilies[i].columns[j].name)
			}
			assertIdxAndOffset(b.tagFamilies[i].columns[j].name, b.tagFamilies[i].columns[j].rowCount(), b.idx, offset)
			bi.tagFamilies[i].columns[j].appendRowsFrom(&b.tagFamilies[i].columns[j], b.idx, offset)
		}
	}
	return nil
}

func rollbackFastTagAppend(bi *blockPointer, existingDataSize int) {
	for i := range bi.tagFamilies {
		for j := range bi.tagFamilies[i].columns {
			if bi.tagFamilies[i].columns[j].rowCount() > existingDataSize {
				bi.tagFamilies[i].columns[j].truncateRows(existingDataSize)
			}
		}
	}
}

func fullTagAppend(bi, b *blockPointer, offset int) {
	existDataSize := len(bi.timestamps)
	appendTagFamilies := func(tf columnFamily) {
		index := len(bi.tagFamilies)
		bi.resizeTagFamilies(index + 1)
		tagFamily := &bi.tagFamilies[index]
		tagFamily.reset()
		tagFamily.name = tf.name
		for i := range tf.columns {
			appendMergeColumn(tagFamily, &tf.columns[i], existDataSize, b.idx, offset)
		}
	}
	if len(bi.tagFamilies) == 0 {
		for _, tf := range b.tagFamilies {
			appendTagFamilies(tf)
		}
		return
	}

	// Families and columns are found by index, not by pointer: appending a new family or column may
	// reallocate the slice, and a pointer taken before that would strand the values appended through it.
	familyIdx := make(map[string]int, len(bi.tagFamilies))
	for i := range bi.tagFamilies {
		familyIdx[bi.tagFamilies[i].name] = i
	}

	for _, tf := range b.tagFamilies {
		fi, exists := familyIdx[tf.name]
		if !exists {
			appendTagFamilies(tf)
			continue
		}
		columnIdx := make(map[string]int, len(bi.tagFamilies[fi].columns))
		for i := range bi.tagFamilies[fi].columns {
			columnIdx[bi.tagFamilies[fi].columns[i].name] = i
		}
		for _, c := range tf.columns {
			assertIdxAndOffset(c.name, c.rowCount(), b.idx, offset)
			if ci, exists := columnIdx[c.name]; exists {
				existingColumn := &bi.tagFamilies[fi].columns[ci]
				existingColumn.appendRowsFrom(&c, b.idx, offset)
				continue
			}
			appendMergeColumn(&bi.tagFamilies[fi], &c, existDataSize, b.idx, offset)
		}
	}
	tagFamilyMap := make(map[string]*columnFamily, len(b.tagFamilies))
	for i := range b.tagFamilies {
		tagFamilyMap[b.tagFamilies[i].name] = &b.tagFamilies[i]
	}
	emptySize := offset - b.idx
	for _, tf := range bi.tagFamilies {
		if _, exists := tagFamilyMap[tf.name]; !exists {
			for i := range tf.columns {
				tf.columns[i].appendNulls(emptySize)
			}
		} else {
			existingTagFamily := tagFamilyMap[tf.name]
			columnMap := make(map[string]*column)
			for i := range existingTagFamily.columns {
				columnMap[existingTagFamily.columns[i].name] = &existingTagFamily.columns[i]
			}
			for i := range tf.columns {
				if _, exists := columnMap[tf.columns[i].name]; !exists {
					tf.columns[i].appendNulls(emptySize)
				}
			}
		}
	}
}

func fastFieldAppend(bi, b *blockPointer, offset int) error {
	if len(bi.field.columns) != len(b.field.columns) {
		return fmt.Errorf("unexpected number of fields: got %d; want %d", len(bi.field.columns), len(b.field.columns))
	}
	for i := range bi.field.columns {
		if bi.field.columns[i].name != b.field.columns[i].name {
			return fmt.Errorf("unexpected field name: got %q; want %q", b.field.columns[i].name, bi.field.columns[i].name)
		}
	}
	for i := range bi.field.columns {
		assertIdxAndOffset(b.field.columns[i].name, b.field.columns[i].rowCount(), b.idx, offset)
		bi.field.columns[i].appendRowsFrom(&b.field.columns[i], b.idx, offset)
	}
	return nil
}

func fullFieldAppend(bi, b *blockPointer, offset int) {
	existDataSize := len(bi.timestamps)
	appendFields := func(c column) {
		appendMergeColumn(&bi.field, &c, existDataSize, b.idx, offset)
	}
	if len(bi.field.columns) == 0 {
		for _, c := range b.field.columns {
			appendFields(c)
		}
		return
	}

	// Fields are found by index, not by pointer: appending a new field may reallocate bi.field.columns.
	fieldIdx := make(map[string]int, len(bi.field.columns))
	for i := range bi.field.columns {
		fieldIdx[bi.field.columns[i].name] = i
	}

	for _, c := range b.field.columns {
		if fi, exists := fieldIdx[c.name]; exists {
			assertIdxAndOffset(c.name, c.rowCount(), b.idx, offset)
			existingField := &bi.field.columns[fi]
			existingField.appendRowsFrom(&c, b.idx, offset)
		} else {
			appendFields(c)
		}
	}
	fieldMap := make(map[string]*column, len(b.field.columns))
	for i := range b.field.columns {
		fieldMap[b.field.columns[i].name] = &b.field.columns[i]
	}

	emptySize := offset - b.idx
	for i := range bi.field.columns {
		if _, exists := fieldMap[bi.field.columns[i].name]; !exists {
			bi.field.columns[i].appendNulls(emptySize)
		}
	}
}

// appendMergeColumn reuses a reset slot, including its row buffers, instead of
// overwriting it with a fresh column when a merge starts filling the destination.
func appendMergeColumn(family *columnFamily, src *column, missingRows, start, end int) {
	assertIdxAndOffset(src.name, src.rowCount(), start, end)
	index := len(family.columns)
	family.resizeColumns(index + 1)
	c := &family.columns[index]
	c.reset()
	c.name = src.name
	c.valueType = src.valueType
	c.appendNulls(missingRows)
	c.appendRowsFrom(src, start, end)
}

func (bi *blockPointer) mergeAndAppendTopN(
	left *blockPointer, leftIdx int, right *blockPointer, rightIdx int,
	topN int32, sort modelv1.Sort, fieldType databasev1.FieldType,
) {
	decoder := GenerateTopNValuesDecoder()
	defer ReleaseTopNValuesDecoder(decoder)

	leftVer, rightVer := left.versions[leftIdx], right.versions[rightIdx]
	leftRankings, rightRankings := left.topNRankings(leftIdx), right.topNRankings(rightIdx)
	var rankings []TopNRanking

	if len(bi.field.columns) == 0 {
		for _, c := range right.field.columns {
			bi.field.columns = append(bi.field.columns, column{
				name:      c.name,
				valueType: c.valueType,
				values:    make([][]byte, 0),
			})
		}
	}

	for idx := range right.field.columns {
		// A TopN result has one field.
		merged, joinedRankings, mergeErr := joinTopNValues(
			topNRow{data: left.field.columns[idx].values[leftIdx], version: leftVer, rankings: leftRankings},
			topNRow{data: right.field.columns[idx].values[rightIdx], version: rightVer, rankings: rightRankings},
			topN,
			sort,
			decoder,
			fieldType,
		)
		if mergeErr != nil {
			log.Error().Err(mergeErr).Msg("both sides of topN value are malformed, append empty value")
			bi.field.columns[idx].values = append(bi.field.columns[idx].values, []byte{})
			continue
		}

		bi.field.columns[idx].values = append(bi.field.columns[idx].values, merged)
		rankings = joinedRankings
	}

	// A newer legacy row has no tags. Keep the series parameters for the next merge.
	if right.hasTopNParameters(rightIdx) && (rightVer >= leftVer || !left.hasTopNParameters(leftIdx)) {
		bi.appendTagFamilies(right, rightIdx+1)
	} else {
		bi.appendTagFamilies(left, leftIdx+1)
	}
	if len(rankings) > 0 && (left.hasTopNParameters(leftIdx) || right.hasTopNParameters(rightIdx)) {
		params := TopNParameters{Limit: int64(topN), FieldType: fieldType, Rankings: rankings}
		stored := bi.tagFamilies[0].columns[3].values
		stored[len(stored)-1] = []byte(params.String())
	}
	bi.versions = append(bi.versions, max(leftVer, rightVer))
	bi.timestamps = append(bi.timestamps, right.timestamps[rightIdx])
}

func (bi *blockPointer) appendTagFamilies(b *blockPointer, offset int) {
	if len(bi.tagFamilies) == 0 && len(b.tagFamilies) > 0 {
		fullTagAppend(bi, b, offset)
		return
	}

	if err := fastTagAppend(bi, b, offset); err != nil {
		if log.Debug().Enabled() {
			log.Debug().Msgf("fastTagAppend failed: %v; falling back to fullTagAppend", err)
		}
		fullTagAppend(bi, b, offset)
	}
}

func assertIdxAndOffset(name string, length int, idx int, offset int) {
	if idx >= offset {
		logger.Panicf("%q idx %d must be less than offset %d", name, idx, offset)
	}
	if offset > length {
		logger.Panicf("%q offset %d must be less than or equal to length %d", name, offset, length)
	}
}

func (bi *blockPointer) isFull() bool {
	return bi.bm.count >= maxBlockLength || bi.bm.uncompressedSizeBytes >= maxUncompressedBlockSize
}

// exceedsBlockLimits tells whether the rows are too many, or too large, for one block. Unlike isFull, it counts the rows
// in memory instead of reading the metadata, which a merge doesn't update.
func (bi *blockPointer) exceedsBlockLimits() bool {
	return len(bi.timestamps) > maxBlockLength || bi.uncompressedSizeBytes() > maxUncompressedBlockSize
}

// topNRowSizeBytes returns the part of uncompressedSizeBytes that a row of a TopN block takes, names of tags included.
func (bi *blockPointer) topNRowSizeBytes(row int) uint64 {
	n := uint64(8 + 8) // timestamp and version
	for _, family := range bi.tagFamilies {
		n += uint64(len(family.name))
		for _, c := range family.columns {
			n += uint64(2*len(c.name) + len(c.values[row]))
		}
	}
	for _, c := range bi.field.columns {
		n += uint64(len(c.name) + len(c.values[row]))
	}
	return n
}

func (bi *blockPointer) reset() {
	bi.idx = 0
	bi.block.reset()
	bi.bm.reset()
}

func generateBlockPointer() *blockPointer {
	v := blockPointerPool.Get()
	if v == nil {
		return &blockPointer{}
	}
	return v
}

func releaseBlockPointer(bi *blockPointer) {
	bi.reset()
	bi.boundMergeBuffers()
	blockPointerPool.Put(bi)
}

func (bi *blockPointer) boundMergeBuffers() {
	// Two ordinary blocks can be combined before splitting. Keep that working
	// capacity, but do not retain oversized legacy input buffers in the pool.
	boundFamilyBacking(&bi.field, cap(bi.field.columns), 2*maxBlockLength)
	for i := range bi.tagFamilies[:cap(bi.tagFamilies)] {
		family := &bi.tagFamilies[:cap(bi.tagFamilies)][i]
		boundFamilyBacking(family, cap(family.columns), 2*maxBlockLength)
	}
}

var blockPointerPool = pool.Register[*blockPointer]("measure-blockPointer")

// boundDecodeBacking drops oversized pooled buffers before a budgeted decode.
// The shared scan envelope includes twice a normal batch per projected column.
func (bc *blockCursor) boundDecodeBacking(tmpBlock *block) {
	// The temporary block decodes the whole block, the cursor keeps the rows in range.
	rows := 2 * max(int(bc.bm.count), 16)
	keptRows := 2 * max(int(inRangeRows(bc)), 16)
	encoded := 2 * max(int(bc.bm.uncompressedSizeBytes), 1024)
	reusing := bc.res != nil && bc.res.reuse != nil
	if reusing {
		rows = 2 * int(bc.res.reuse.rows)
		keptRows = rows
		encoded = 2 * int(bc.res.reuse.encoded)
	}
	if cap(bc.timestamps) > keptRows {
		bc.timestamps = nil
	}
	if cap(bc.versions) > keptRows {
		bc.versions = nil
	}
	bc.columnValuesDecoder.ResetBounded(encoded)
	// Cursor columns are copied afresh from the temporary block below. Clear stale
	// pooled descriptors so an unused prior projection cannot keep its buffers live.
	if reusing {
		boundFamilyBacking(&bc.fields, len(bc.fieldProjection), rows)
		boundCursorFamilies(bc, rows)
	} else {
		clear(bc.fields.columns[:cap(bc.fields.columns)])
		for idx := range bc.tagFamilies[:cap(bc.tagFamilies)] {
			bc.tagFamilies[:cap(bc.tagFamilies)][idx] = columnFamily{}
		}
	}
	if cap(tmpBlock.timestamps) > rows {
		tmpBlock.timestamps = nil
	}
	if cap(tmpBlock.versions) > rows {
		tmpBlock.versions = nil
	}
	boundFamilyBacking(&tmpBlock.field, len(bc.fieldProjection), rows)
	if cap(tmpBlock.tagFamilies) > 2*max(len(bc.tagProjection), 1) {
		tmpBlock.tagFamilies = nil
		return
	}
	families := tmpBlock.tagFamilies[:cap(tmpBlock.tagFamilies)]
	for idx := range families {
		if idx >= len(bc.tagProjection) {
			families[idx] = columnFamily{}
			continue
		}
		boundFamilyBacking(&families[idx], len(bc.tagProjection[idx].Names), rows)
	}
}

func boundFamilyBacking(family *columnFamily, columns, rows int) {
	if cap(family.columns) > 2*max(columns, 1) {
		family.columns = nil
		return
	}
	cached := family.columns[:cap(family.columns)]
	for idx := range cached {
		column := &cached[idx]
		if cap(column.values) > rows {
			column.values = nil
		}
		if cap(column.int64s) > rows {
			column.int64s = nil
		}
		if cap(column.float64s) > rows {
			column.float64s = nil
		}
	}
}

// retainedBytes adds up what a decoded cursor's buffers hold: the row slices, the cell slices and
// their bytes, and the decoder's backing array. Cells that view the decoder's backing are counted
// twice, so it is an upper bound. It costs a pass over the cells and is only taken for traced queries.
func (bc *blockCursor) retainedBytes() int {
	n := cap(bc.timestamps)*8 + cap(bc.versions)*8
	family := func(cf *columnFamily) {
		for i := range cf.columns {
			c := &cf.columns[i]
			n += cap(c.values)*24 + cap(c.int64s)*8 + cap(c.float64s)*8
			for _, v := range c.values {
				n += len(v)
			}
		}
	}
	family(&bc.fields)
	for i := range bc.tagFamilies {
		family(&bc.tagFamilies[i])
	}
	return n + bc.columnValuesDecoder.BackingCap()
}
