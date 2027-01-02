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

package sidx

import (
	"fmt"
	"strings"

	internalencoding "github.com/apache/skywalking-banyandb/banyand/internal/encoding"
	"github.com/apache/skywalking-banyandb/pkg/bytes"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	pkgencoding "github.com/apache/skywalking-banyandb/pkg/encoding"
	"github.com/apache/skywalking-banyandb/pkg/filter"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/pool"
)

const typedTagSeparator = "#"

var (
	valueTypeToSuffix = map[pbv1.ValueType]string{
		pbv1.ValueTypeStr:        "str",
		pbv1.ValueTypeInt64:      "int",
		pbv1.ValueTypeFloat64:    "float",
		pbv1.ValueTypeBinaryData: "bin",
		pbv1.ValueTypeStrArr:     "str_arr",
		pbv1.ValueTypeInt64Arr:   "int_arr",
		pbv1.ValueTypeTimestamp:  "ts",
		pbv1.ValueTypeUnknown:    "",
	}
	suffixToValueType = map[string]pbv1.ValueType{
		"str":     pbv1.ValueTypeStr,
		"int":     pbv1.ValueTypeInt64,
		"float":   pbv1.ValueTypeFloat64,
		"bin":     pbv1.ValueTypeBinaryData,
		"str_arr": pbv1.ValueTypeStrArr,
		"int_arr": pbv1.ValueTypeInt64Arr,
		"ts":      pbv1.ValueTypeTimestamp,
	}
)

func encodeTypedTag(name string, vt pbv1.ValueType) string {
	suffix, ok := valueTypeToSuffix[vt]
	if !ok || suffix == "" {
		return name
	}
	return name + typedTagSeparator + suffix
}

func decodeTypedTag(key string) string {
	for suffix := range suffixToValueType {
		sepSuffix := typedTagSeparator + suffix
		if strings.HasSuffix(key, sepSuffix) {
			return key[:len(key)-len(sepSuffix)]
		}
	}
	return key
}

func hasTypeSuffix(key string) bool {
	for suffix := range suffixToValueType {
		if strings.HasSuffix(key, typedTagSeparator+suffix) {
			return true
		}
	}
	return false
}

func valueType(name string) pbv1.ValueType {
	for suffix, vt := range suffixToValueType {
		if strings.HasSuffix(name, typedTagSeparator+suffix) {
			return vt
		}
	}
	return pbv1.ValueTypeUnknown
}

// dataBlock represents a reference to data in a file.
type dataBlock struct {
	offset uint64
	size   uint64
}

// tagMetadata contains persistent metadata for a tag.
type tagMetadata struct {
	name        string
	min         []byte    // For int64 tags
	max         []byte    // For int64 tags
	dataBlock   dataBlock // Offset/size in .td file
	filterBlock dataBlock // Offset/size in .tf file
	valueType   pbv1.ValueType
}

// tagData represents the runtime data for a tag with filtering capabilities.
type tagData struct {
	uniqueValues map[string]struct{}
	name         string
	values       []tagRow
	tmpBytes     [][]byte
	valueType    pbv1.ValueType
}

type tagRow struct {
	encodedArray *encodedTagArray
	value        []byte
	valueArr     [][]byte
}

// encodedTagArray is shared by equal array rows during a merge. Its contents
// remain immutable while rows move between blocks; value retains the decoded
// input bytes until the merged output has been written.
type encodedTagArray struct {
	value       []byte
	values      [][]byte
	payloadSize uint64
}

func (tr *tagRow) reset() {
	tr.encodedArray = nil
	tr.value = nil
	tr.valueArr = nil
}

var (
	tagDataPool          = pool.Register[*tagData]("sidx-tagData")
	tagMetadataPool      = pool.Register[*tagMetadata]("sidx-tagMetadata")
	bloomFilterPool      = pool.Register[*filter.BloomFilter]("sidx-bloomFilter")
	dictionaryFilterPool = pool.Register[*filter.DictionaryFilter]("sidx-dictionaryFilter")
)

// generateTagData gets a tagData from pool or creates new.
func generateTagData() *tagData {
	v := tagDataPool.Get()
	if v == nil {
		return &tagData{}
	}
	return v
}

// releaseTagData returns tagData to pool after reset.
func releaseTagData(td *tagData) {
	if td == nil {
		return
	}
	td.reset()
	tagDataPool.Put(td)
}

// generateTagMetadata gets a tagMetadata from pool or creates new.
func generateTagMetadata() *tagMetadata {
	v := tagMetadataPool.Get()
	if v == nil {
		return &tagMetadata{}
	}
	return v
}

// releaseTagMetadata returns tagMetadata to pool after reset.
func releaseTagMetadata(tm *tagMetadata) {
	if tm == nil {
		return
	}
	tm.reset()
	tagMetadataPool.Put(tm)
}

// reset clears tagData for reuse in object pool.
func (td *tagData) reset() {
	td.name = ""
	td.valueType = pbv1.ValueTypeUnknown

	// Reset values slice
	for i := range td.values {
		td.values[i].reset()
	}
	td.values = td.values[:0]

	// Reset tmpBytes slice
	for i := range td.tmpBytes {
		td.tmpBytes[i] = nil
	}
	td.tmpBytes = td.tmpBytes[:0]

	// Reset uniqueValues map for reuse
	for k := range td.uniqueValues {
		delete(td.uniqueValues, k)
	}
}

// reset clears tagMetadata for reuse in object pool.
func (tm *tagMetadata) reset() {
	tm.name = ""
	tm.valueType = pbv1.ValueTypeUnknown
	tm.dataBlock = dataBlock{}
	tm.filterBlock = dataBlock{}
	tm.min = nil
	tm.max = nil
}

// generateBloomFilter gets a bloom filter from pool or creates new.
func generateBloomFilter(expectedElements int) *filter.BloomFilter {
	v := bloomFilterPool.Get()
	if v == nil {
		return filter.NewBloomFilter(expectedElements)
	}
	// Reset and resize for new expected elements
	v.SetN(expectedElements)
	v.ResizeBits(filter.OptimalBitsSize(expectedElements))
	return v
}

// releaseBloomFilter returns bloom filter to pool after reset.
func releaseBloomFilter(bf *filter.BloomFilter) {
	if bf == nil {
		return
	}
	bf.Reset()
	bloomFilterPool.Put(bf)
}

// generateDictionaryFilter gets a dictionary filter from pool or creates new.
func generateDictionaryFilter() *filter.DictionaryFilter {
	v := dictionaryFilterPool.Get()
	if v == nil {
		return &filter.DictionaryFilter{}
	}
	return v
}

// releaseDictionaryFilter returns dictionary filter to pool after reset.
func releaseDictionaryFilter(df *filter.DictionaryFilter) {
	if df == nil {
		return
	}
	df.Reset()
	dictionaryFilterPool.Put(df)
}

// encodeBloomFilter encodes a bloom filter to bytes.
func encodeBloomFilter(dst []byte, bf *filter.BloomFilter) []byte {
	if bf == nil {
		return dst
	}
	dst = pkgencoding.Int64ToBytes(dst, int64(bf.N()))
	dst = pkgencoding.EncodeUint64Block(dst, bf.Bits())
	return dst
}

// decodeBloomFilter decodes bytes to bloom filter.
func decodeBloomFilter(src []byte) (*filter.BloomFilter, error) {
	if len(src) < 8 {
		return nil, fmt.Errorf("invalid bloom filter data: too short")
	}

	n := pkgencoding.BytesToInt64(src)
	bf := generateBloomFilter(int(n))
	bitsLen := len(bf.Bits())

	bits, _, err := pkgencoding.DecodeUint64Block(bf.Bits()[:0], src[8:], uint64(bitsLen))
	if err != nil {
		releaseBloomFilter(bf)
		return nil, fmt.Errorf("failed to decode bloom filter bits: %w", err)
	}
	bf.SetBits(bits)

	return bf, nil
}

// forEachTagElement visits row elements, walking equal encoded arrays once.
func forEachTagElement(rows []tagRow, fn func([]byte)) {
	var arrays map[string]struct{}
	for i := range rows {
		if array := rows[i].encodedArray; array != nil {
			if arrays == nil {
				arrays = make(map[string]struct{})
			}
			key := convert.BytesToString(array.value)
			if _, exists := arrays[key]; exists {
				continue
			}
			arrays[key] = struct{}{}
			for _, value := range array.values {
				fn(value)
			}
		} else if rows[i].valueArr != nil {
			for _, value := range rows[i].valueArr {
				fn(value)
			}
		} else {
			fn(rows[i].value)
		}
	}
}

// marshalTagRow marshals a decoded tagRow value to a byte slice.
func marshalTagRow(dst []byte, tr *tagRow, valueType pbv1.ValueType) []byte {
	if tr.valueArr != nil {
		for i := range tr.valueArr {
			if valueType == pbv1.ValueTypeInt64Arr {
				dst = append(dst, tr.valueArr[i]...)
				continue
			}
			dst = pkgencoding.MarshalVarArray(dst, tr.valueArr[i])
		}
		return dst
	}
	dst = append(dst, tr.value...)
	return dst
}

// decodeMergeTagValues preserves array encodings and shares their decoded
// elements within this input block. Size accounting and Bloom filters need the
// elements, but equal rows do not need separate element slices or byte buffers.
func decodeMergeTagValues(td *tagData, decoder *pkgencoding.BytesBlockDecoder, encodedData *bytes.Buffer,
	valueType pbv1.ValueType, count int,
) error {
	if valueType != pbv1.ValueTypeStrArr && valueType != pbv1.ValueTypeInt64Arr {
		return decodeAndConvertTagValues(td, decoder, encodedData, valueType, count)
	}
	if err := decodeTagRows(td, decoder, encodedData, valueType, count); err != nil {
		return err
	}
	arrays := make(map[string]*encodedTagArray)
	for i, value := range td.tmpBytes {
		if len(value) == 0 {
			td.values[i] = tagRow{}
			continue
		}
		key := convert.BytesToString(value)
		array := arrays[key]
		if array == nil {
			values, decodeErr := unmarshalTag(nil, value, valueType)
			if decodeErr != nil {
				return fmt.Errorf("cannot unmarshal tag array: %w", decodeErr)
			}
			array = &encodedTagArray{value: value, values: values}
			for _, element := range values {
				array.payloadSize += uint64(len(element))
			}
			arrays[key] = array
		}
		td.values[i] = tagRow{encodedArray: array}
	}
	return nil
}

// decodeAndConvertTagValues decodes encoded tag values and converts them to tagRow format.
// This is a common operation shared between reading from disk and querying.
func decodeAndConvertTagValues(td *tagData, decoder *pkgencoding.BytesBlockDecoder, encodedData *bytes.Buffer, valueType pbv1.ValueType, count int) error {
	if err := decodeTagRows(td, decoder, encodedData, valueType, count); err != nil {
		return err
	}

	return convertTagRows(td, valueType)
}

func convertTagRows(td *tagData, valueType pbv1.ValueType) error {
	var err error
	for i, encodedValue := range td.tmpBytes {
		if encodedValue == nil {
			td.values[i] = tagRow{}
			continue
		}

		if valueType == pbv1.ValueTypeStrArr || valueType == pbv1.ValueTypeInt64Arr {
			// For array types, unmarshal to valueArr
			td.values[i].valueArr, err = unmarshalTag(td.values[i].valueArr[:0], encodedValue, valueType)
			if err != nil {
				return fmt.Errorf("cannot unmarshal tag array: %w", err)
			}
		} else {
			// For scalar types, set value directly
			td.values[i].value = encodedValue
		}
	}

	return nil
}

// decodeTagRows decodes values and prepares reusable rows for conversion.
func decodeTagRows(td *tagData, decoder *pkgencoding.BytesBlockDecoder, encodedData *bytes.Buffer, valueType pbv1.ValueType, count int) error {
	var err error
	td.tmpBytes, err = internalencoding.DecodeTagValues(td.tmpBytes[:0], decoder, encodedData, valueType, count)
	if err != nil {
		return fmt.Errorf("cannot decode tag values: %w", err)
	}
	if cap(td.values) < len(td.tmpBytes) {
		td.values = make([]tagRow, len(td.tmpBytes))
	} else {
		td.values = td.values[:len(td.tmpBytes)]
	}
	return nil
}

// marshal serializes tag metadata to bytes using encoding package.
func (tm *tagMetadata) marshal(dst []byte) []byte {
	dst = pkgencoding.EncodeBytes(dst, []byte(tm.name))
	dst = append(dst, byte(tm.valueType))
	dst = pkgencoding.VarUint64ToBytes(dst, tm.dataBlock.offset)
	dst = pkgencoding.VarUint64ToBytes(dst, tm.dataBlock.size)
	dst = pkgencoding.VarUint64ToBytes(dst, tm.filterBlock.offset)
	dst = pkgencoding.VarUint64ToBytes(dst, tm.filterBlock.size)

	dst = pkgencoding.EncodeBytes(dst, tm.min)
	dst = pkgencoding.EncodeBytes(dst, tm.max)
	return dst
}

// unmarshal deserializes tag metadata from bytes using encoding package.
func (tm *tagMetadata) unmarshal(src []byte) error {
	var nameBytes []byte
	var err error

	src, nameBytes, err = pkgencoding.DecodeBytes(src)
	if err != nil {
		return fmt.Errorf("cannot unmarshal tagMetadata.name: %w", err)
	}
	tm.name = string(nameBytes)

	if len(src) < 1 {
		return fmt.Errorf("cannot unmarshal tagMetadata.valueType: src is too short")
	}
	tm.valueType = pbv1.ValueType(src[0])
	src = src[1:]

	src, tm.dataBlock.offset = pkgencoding.BytesToVarUint64(src)
	src, tm.dataBlock.size = pkgencoding.BytesToVarUint64(src)
	src, tm.filterBlock.offset = pkgencoding.BytesToVarUint64(src)
	src, tm.filterBlock.size = pkgencoding.BytesToVarUint64(src)

	if len(src) < 1 {
		return fmt.Errorf("cannot unmarshal tagMetadata flags: src is too short")
	}

	src, tm.min, err = pkgencoding.DecodeBytes(src)
	if err != nil {
		return fmt.Errorf("cannot unmarshal tagMetadata.min: %w", err)
	}
	if len(tm.min) == 0 {
		tm.min = nil
	}

	_, tm.max, err = pkgencoding.DecodeBytes(src)
	if err != nil {
		return fmt.Errorf("cannot unmarshal tagMetadata.max: %w", err)
	}
	if len(tm.max) == 0 {
		tm.max = nil
	}

	return nil
}

// marshalAppend serializes tagMetadata to bytes and appends to dst (panic version for mustWriteTag).
func (tm *tagMetadata) marshalAppend(dst []byte) []byte {
	return tm.marshal(dst)
}

// unmarshalTagMetadata deserializes tag metadata from bytes.
func unmarshalTagMetadata(data []byte) (*tagMetadata, error) {
	tm := generateTagMetadata()
	err := tm.unmarshal(data)
	if err != nil {
		releaseTagMetadata(tm)
		return nil, err
	}
	return tm, nil
}
