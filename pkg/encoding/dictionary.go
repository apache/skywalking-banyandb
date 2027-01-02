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

package encoding

import (
	"bytes"
	"fmt"
	"math"
	"math/bits"
)

const maxUniqueValues = 256

// Dictionary is used for dictionary encoding.
type Dictionary struct {
	values  [][]byte
	indices []uint32
	tmp     []uint32
}

// NewDictionary creates a dictionary.
func NewDictionary() *Dictionary {
	return &Dictionary{
		values:  make([][]byte, 0),
		indices: make([]uint32, 0),
		tmp:     make([]uint32, 0),
	}
}

// Reset resets the dictionary.
func (d *Dictionary) Reset() {
	d.values = d.values[:0]
	d.indices = d.indices[:0]
	d.tmp = d.tmp[:0]
}

// ResetBounded clears borrowed values and drops oversized cached row buffers.
func (d *Dictionary) ResetBounded(rows int) {
	clear(d.values[:cap(d.values)])
	d.Reset()
	limit := 2 * max(rows, 1024)
	if cap(d.indices) > limit {
		d.indices = nil
	}
	if cap(d.tmp) > limit {
		d.tmp = nil
	}
}

// Add adds a value to the dictionary.
func (d *Dictionary) Add(value []byte) bool {
	for i, v := range d.values {
		if valuesEqual(v, value) {
			d.indices = append(d.indices, uint32(i))
			return true
		}
	}
	if len(d.values) == maxUniqueValues {
		return false
	}
	d.values = append(d.values, value)
	index := uint32(len(d.values) - 1)
	d.indices = append(d.indices, index)
	return true
}

// valuesEqual compares two byte slices, distinguishing nil from empty slice.
func valuesEqual(a, b []byte) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return bytes.Equal(a, b)
}

// Encode encodes the dictionary.
func (d *Dictionary) Encode(dst []byte) []byte {
	dst = VarUint64ToBytes(dst, uint64(len(d.values)))
	dst = EncodeBytesBlock(dst, d.values)
	d.tmp = encodeRLE(d.tmp[:0], d.indices)
	be := encodeBitPacking(d.tmp)
	dst = append(dst, be...)
	return dst
}

// Decode decodes the dictionary.
func (d *Dictionary) Decode(dst [][]byte, src []byte, itemsCount uint64) ([][]byte, error) {
	return d.DecodeWithLimit(dst, src, itemsCount, 0)
}

// DecodeWithLimit bounds dictionary payload bytes; zero preserves unlimited decoding.
func (d *Dictionary) DecodeWithLimit(dst [][]byte, src []byte, itemsCount uint64, limit int) ([][]byte, error) {
	return d.decodeWithReserve(dst, src, itemsCount, limit, limit, nil)
}

// DecodeWith is DecodeWithLimit under the bound of decoder, which also reserves the payload bytes when it is set to.
func (d *Dictionary) DecodeWith(decoder *BytesBlockDecoder, dst [][]byte, src []byte, itemsCount uint64) ([][]byte, error) {
	return d.decodeWithReserve(dst, src, itemsCount, decoder.maxBytes, decoder.tableBytes, decoder.reserve)
}

func (d *Dictionary) decodeWithReserve(dst [][]byte, src []byte, itemsCount uint64, limit, tableBytes int,
	reserve func(int) error,
) ([][]byte, error) {
	d.Reset()
	src, count, err := decodeUniqueCount(src, itemsCount)
	if err != nil {
		return nil, err
	}
	if count == 0 {
		return dst, nil
	}

	values, src, err := d.decodeBytesBlockWithTail(src, count, limit, tableBytes, reserve)
	if err != nil {
		return nil, err
	}
	d.values = values

	if err = d.decodeRuns(src, itemsCount, count, limit); err != nil {
		return nil, err
	}
	for _, index := range d.indices {
		dst = append(dst, d.values[index])
	}
	return dst, nil
}

func decodeUniqueCount(src []byte, itemsCount uint64) ([]byte, uint64, error) {
	src, count := BytesToVarUint64(src)
	if count == 0 {
		if itemsCount == 0 {
			return src, 0, nil
		}
		return nil, 0, fmt.Errorf("dictionary has no unique values for %d items", itemsCount)
	}
	if count > maxUniqueValues {
		return nil, 0, fmt.Errorf("dictionary has too many unique values: %d", count)
	}
	return src, count, nil
}

func runBudget(itemsCount uint64) uint64 {
	if itemsCount == 0 {
		return 1
	}
	if itemsCount > math.MaxUint64/2 {
		return math.MaxUint64
	}
	return itemsCount * 2
}

func validateRuns(runs []uint32, itemsCount, uniqueCount uint64) error {
	if len(runs)%2 != 0 {
		return fmt.Errorf("dictionary run lengths have an incomplete pair")
	}
	var total uint64
	for index := 0; index < len(runs); index += 2 {
		runLen := uint64(runs[index+1])
		if runLen > itemsCount-total || uint64(runs[index]) >= uniqueCount {
			return fmt.Errorf("dictionary run exceeds declared rows or values")
		}
		total += runLen
	}
	return nil
}

func (d *Dictionary) decodeRuns(src []byte, itemsCount, uniqueCount uint64, limit int) error {
	var err error
	if limit > 0 {
		d.tmp, err = decodeBitPackingLimit(d.tmp[:0], src, runBudget(itemsCount))
	} else {
		d.tmp, err = decodeBitPacking(d.tmp[:0], src)
	}
	if err != nil {
		return err
	}
	if err = validateRuns(d.tmp, itemsCount, uniqueCount); err != nil {
		return err
	}
	d.indices = decodeRLE(d.indices[:0], d.tmp)
	if uint64(len(d.indices)) != itemsCount {
		return fmt.Errorf("unexpected item counts; got %d; want %d", len(d.indices), itemsCount)
	}
	return nil
}

// DecodedBytes returns the payload bytes of the unique values of the last decode.
func (d *Dictionary) DecodedBytes() int {
	var n int
	for _, v := range d.values {
		n += len(v)
	}
	return n
}

func (d *Dictionary) decodeBytesBlockWithTail(src []byte, itemsCount uint64, limit, tableBytes int,
	reserve func(int) error,
) ([][]byte, []byte, error) {
	u64List := generateBoundedUint64List()
	defer ReleaseUint64List(u64List)

	var tail []byte
	var err error
	u64List.L, tail, err = decodeUint64BlockLimit(u64List.L[:0], src, itemsCount, lengthTableLimit(itemsCount, tableBytes))
	if err != nil {
		return nil, nil, fmt.Errorf("cannot decode string lengths: %w", err)
	}
	aLens := u64List.L
	src = tail

	bound, err := reservePayload(reserve, aLens, 0, limit)
	if err != nil {
		return nil, nil, err
	}
	var decompressedData []byte
	decompressedData, tail, err = decompressBlockLimit(nil, src, bound)
	if err != nil {
		return nil, nil, fmt.Errorf("cannot decode bytes block with strings: %w", err)
	}

	dst := d.values[:0]
	data := decompressedData
	for _, sLen := range aLens {
		if sLen == 0 {
			dst = append(dst, nil)
			continue
		}
		// Reverse the offset
		actualLen := sLen - 1
		if uint64(len(data)) < actualLen {
			return nil, nil, fmt.Errorf("cannot decode a string with the length %d bytes from %d bytes", actualLen, len(data))
		}
		if actualLen == 0 {
			// Explicitly create non-nil empty slice for empty strings
			dst = append(dst, []byte{})
		} else {
			dst = append(dst, data[:actualLen])
		}
		data = data[actualLen:]
	}

	return dst, tail, nil
}

func encodeRLE(dst []uint32, src []uint32) []uint32 {
	if len(src) == 0 {
		return nil
	}

	currentValue := src[0]
	count := uint32(1)
	for i := 1; i < len(src); i++ {
		if src[i] == currentValue {
			count++
		} else {
			dst = append(dst, currentValue, count)
			currentValue = src[i]
			count = 1
		}
	}
	dst = append(dst, currentValue, count)
	return dst
}

func decodeRLE(dst []uint32, src []uint32) []uint32 {
	if len(src) == 0 {
		return nil
	}

	for i := 0; i < len(src); i += 2 {
		value := src[i]
		count := src[i+1]
		for j := uint32(1); j <= count; j++ {
			dst = append(dst, value)
		}
	}
	return dst
}

type bitPackingEncoder struct {
	bw *Writer
}

func newBitPackingEncoder(bw *Writer) *bitPackingEncoder {
	return &bitPackingEncoder{
		bw: bw,
	}
}

func (bpe *bitPackingEncoder) encode(src []uint32) {
	if len(src) == 0 {
		bpe.bw.WriteBits(0, 32)
		return
	}

	bpe.bw.WriteBits(uint64(len(src)), 32)
	maxValue := uint32(0)
	for _, v := range src {
		if v > maxValue {
			maxValue = v
		}
	}
	bitsWidth := 1
	if maxValue > 0 {
		bitsWidth = bits.Len32(maxValue)
	}
	bpe.bw.WriteBits(uint64(bitsWidth), 8)
	for _, v := range src {
		bpe.bw.WriteBits(uint64(v), bitsWidth)
	}
}

type bitPackingDecoder struct {
	br       *Reader
	maxItems uint64
}

func newBitPackingDecoder(br *Reader) *bitPackingDecoder {
	return &bitPackingDecoder{
		br: br,
	}
}

func (bpd *bitPackingDecoder) decode(dst []uint32) ([]uint32, error) {
	length, err := bpd.br.ReadBits(32)
	if err != nil {
		return nil, err
	}
	if length == 0 {
		return []uint32{}, nil
	}
	if bpd.maxItems > 0 && length > bpd.maxItems {
		return nil, fmt.Errorf("dictionary index count exceeds row budget")
	}

	bitsWidth, err := bpd.br.ReadBits(8)
	if err != nil {
		return nil, err
	}
	if bitsWidth == 0 || bitsWidth > 32 {
		return nil, fmt.Errorf("invalid bit-packing width: %d", bitsWidth)
	}
	for i := uint64(0); i < length; i++ {
		value, err := bpd.br.ReadBits(int(bitsWidth))
		if err != nil {
			return nil, err
		}
		dst = append(dst, uint32(value))
	}
	return dst, nil
}

func encodeBitPacking(src []uint32) []byte {
	bw := NewWriter()
	var buf bytes.Buffer
	bw.Reset(&buf)
	encoder := newBitPackingEncoder(bw)
	encoder.encode(src)
	bw.Flush()
	return buf.Bytes()
}

func decodeBitPacking(dst []uint32, src []byte) ([]uint32, error) {
	return decodeBitPackingLimit(dst, src, 0)
}

func decodeBitPackingLimit(dst []uint32, src []byte, maxItems uint64) ([]uint32, error) {
	reader := bytes.NewReader(src)
	br := NewReader(reader)
	decoder := newBitPackingDecoder(br)
	decoder.maxItems = maxItems
	return decoder.decode(dst)
}

// DecodeDictionaryValues extracts only the dictionary values without decoding indices.
func DecodeDictionaryValues(src []byte) ([][]byte, error) {
	src, count := BytesToVarUint64(src)
	if count == 0 {
		return nil, nil
	}
	if count > maxUniqueValues {
		return nil, fmt.Errorf("dictionary has too many unique values: %d", count)
	}

	var d Dictionary
	values, _, err := d.decodeBytesBlockWithTail(src, count, 0, 0, nil)
	if err != nil {
		return nil, err
	}
	return values, nil
}
