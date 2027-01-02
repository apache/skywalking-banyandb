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
	"fmt"
	"math"
	"slices"

	"github.com/apache/skywalking-banyandb/pkg/bytes"
	"github.com/apache/skywalking-banyandb/pkg/compress/zstd"
)

// EncodeBytes encodes a string into dst.
func EncodeBytes(dst, b []byte) []byte {
	dst = VarUint64ToBytes(dst, uint64(len(b)))
	dst = append(dst, b...)
	return dst
}

func decodeVarUint64(src []byte) ([]byte, uint64, error) {
	var tmp [1]uint64
	tail, err := BytesToVarUint64s(tmp[:], src)
	return tail, tmp[0], err
}

// DecodeBytes decodes a string from src.
func DecodeBytes(src []byte) ([]byte, []byte, error) {
	var (
		n   uint64
		err error
	)
	src, n, err = decodeVarUint64(src)
	if err != nil {
		return nil, nil, fmt.Errorf("cannot decode string size: %w", err)
	}
	if uint64(len(src)) < n {
		return nil, nil, fmt.Errorf("src is too short for reading string with size %d; len(src)=%d", n, len(src))
	}
	return src[n:], src[:n], nil
}

// EncodeBytesBlock encodes a block of strings into dst.
func EncodeBytesBlock(dst []byte, a [][]byte) []byte {
	u64s := GenerateUint64List(len(a))
	aLens := u64s.L[:0]
	for _, s := range a {
		if s == nil {
			aLens = append(aLens, 0)
		} else {
			// Offset by 1: "" (len 0) becomes 1, "a" (len 1) becomes 2, etc.
			aLens = append(aLens, uint64(len(s))+1)
		}
	}
	u64s.L = aLens
	dst = EncodeUint64Block(dst, u64s.L)
	ReleaseUint64List(u64s)

	bb := bbPool.Generate()
	b := bb.Buf
	for _, s := range a {
		b = append(b, s...)
	}
	bb.Buf = b
	dst = compressBlock(dst, bb.Buf)
	bbPool.Release(bb)

	return dst
}

// BytesBlockDecoder decodes a block of strings from src.
// It reuses the underlying buffer for storing the decoded strings.
type BytesBlockDecoder struct {
	reserve      func(int) error
	data         []byte
	maxBytes     int
	reserveBytes int
	// tableBytes bounds the length table of a block. The tables are not part of the payload bytes, so Debit leaves it.
	tableBytes int
}

// SetReserve makes the decoder, and the dictionaries that decode through it, ask reserve for the payload bytes of a block
// before they are decompressed. An error of reserve fails the decode. The payload is bounded by what was reserved.
func (bbd *BytesBlockDecoder) SetReserve(reserve func(int) error) { bbd.reserve = reserve }

// PreallocateOnDecode bounds the payload and reserves its backing only when a
// plain block is decoded. Dictionary-only readers need no shared backing.
func (bbd *BytesBlockDecoder) PreallocateOnDecode(limit int) {
	bbd.maxBytes, bbd.reserveBytes, bbd.tableBytes = limit, limit, limit
}

// SetMaxBytes bounds decoded payload bytes held by this decoder; zero disables the bound.
func (bbd *BytesBlockDecoder) SetMaxBytes(limit int) {
	bbd.maxBytes, bbd.reserveBytes, bbd.tableBytes = limit, 0, limit
}

// Debit takes n payload bytes that the caller keeps from the bound of a bounded decoder. A decoder without a bound stays
// unbounded. It does not lower the bound of the length tables, which are not kept.
func (bbd *BytesBlockDecoder) Debit(n int) {
	if bbd.maxBytes > 0 {
		bbd.maxBytes, bbd.reserveBytes = max(bbd.maxBytes-n, 1), 0
	}
}

// DecodedLen returns the payload bytes currently stored in the shared backing.
func (bbd *BytesBlockDecoder) DecodedLen() int { return len(bbd.data) }

// MaxBytes returns the bound set by SetMaxBytes; zero means unbounded.
func (bbd *BytesBlockDecoder) MaxBytes() int { return bbd.maxBytes }

// BackingCap returns the capacity in bytes of the decoder's backing array.
func (bbd *BytesBlockDecoder) BackingCap() int { return cap(bbd.data) }

// DetachBacking hands the decoder's backing array to the caller and leaves the decoder
// empty. Values decoded earlier that view the array stay valid until the caller reuses it.
func (bbd *BytesBlockDecoder) DetachBacking() []byte {
	data := bbd.data[:0]
	bbd.data = nil
	return data
}

// AdoptBacking gives an empty decoder a backing array to decode into.
func (bbd *BytesBlockDecoder) AdoptBacking(data []byte) {
	if cap(bbd.data) == 0 {
		bbd.data = data[:0]
	}
}

// Reset resets the decoder.
func (bbd *BytesBlockDecoder) Reset() {
	bbd.data = bbd.data[:0]
	bbd.reserveBytes = 0
}

// ResetBounded resets the decoder and discards cached backing larger than limit.
// It lets a query reserve a bound before reusing buffers from a larger decode.
func (bbd *BytesBlockDecoder) ResetBounded(limit int) {
	bbd.Reset()
	if cap(bbd.data) > limit {
		bbd.data = nil
	}
}

func (bbd *BytesBlockDecoder) ensureBacking() {
	if bbd.reserveBytes > 0 && cap(bbd.data) == 0 {
		bbd.data = make([]byte, 0, bbd.reserveBytes)
	}
}

// Decode decodes a block of strings from src.
func (bbd *BytesBlockDecoder) Decode(dst [][]byte, src []byte, itemsCount uint64) ([][]byte, error) {
	bbd.ensureBacking()

	u64List := generateBoundedUint64List()
	defer ReleaseUint64List(u64List)

	var tail []byte
	var err error
	u64List.L, tail, err = decodeUint64BlockLimit(u64List.L[:0], src, itemsCount, lengthTableLimit(itemsCount, bbd.tableBytes))
	if err != nil {
		return dst, fmt.Errorf("cannot decode string lengths: %w", err)
	}
	aLens := u64List.L
	src = tail

	dataLen := len(bbd.data)
	limit, err := reservePayload(bbd.reserve, aLens, dataLen, bbd.maxBytes)
	if err != nil {
		return dst, err
	}
	bbd.data, tail, err = decompressBlockLimit(bbd.data, src, limit)
	if err != nil {
		return dst, fmt.Errorf("cannot decode bytes block with strings: %w", err)
	}
	if len(tail) > 0 {
		return dst, fmt.Errorf("unexpected non-empty tail after reading bytes block with strings; len(tail)=%d", len(tail))
	}

	data := bbd.data[dataLen:]
	for _, sLen := range aLens {
		if sLen == 0 {
			dst = append(dst, nil)
			continue
		}
		// Reverse the offset
		actualLen := sLen - 1
		if uint64(len(data)) < actualLen {
			return dst, fmt.Errorf("cannot decode a string with the length %d bytes from %d bytes", actualLen, len(data))
		}
		if actualLen == 0 {
			// Explicitly create non-nil empty slice for empty strings
			dst = append(dst, []byte{})
		} else {
			dst = append(dst, data[:actualLen])
		}
		data = data[actualLen:]
	}

	return dst, nil
}

// DecodeWithTail decodes a block of strings from src and returns the remaining tail.
func (bbd *BytesBlockDecoder) DecodeWithTail(dst [][]byte, src []byte, itemsCount uint64) ([][]byte, []byte, error) {
	bbd.ensureBacking()
	u64List := generateBoundedUint64List()
	defer ReleaseUint64List(u64List)

	var tail []byte
	var err error
	u64List.L, tail, err = decodeUint64BlockLimit(u64List.L[:0], src, itemsCount, lengthTableLimit(itemsCount, bbd.tableBytes))
	if err != nil {
		return dst, nil, fmt.Errorf("cannot decode string lengths: %w", err)
	}
	aLens := u64List.L
	src = tail

	dataLen := len(bbd.data)
	limit, err := reservePayload(bbd.reserve, aLens, dataLen, bbd.maxBytes)
	if err != nil {
		return dst, nil, err
	}
	bbd.data, tail, err = decompressBlockLimit(bbd.data, src, limit)
	if err != nil {
		return dst, tail, fmt.Errorf("cannot decode bytes block with strings: %w", err)
	}

	data := bbd.data[dataLen:]
	for _, sLen := range aLens {
		if sLen == 0 {
			dst = append(dst, nil)
			continue
		}
		// Reverse the offset
		actualLen := sLen - 1
		if uint64(len(data)) < actualLen {
			return dst, tail, fmt.Errorf("cannot decode a string with the length %d bytes from %d bytes", actualLen, len(data))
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

// lengthTableLimit returns the bound to decompress the length table of itemsCount lengths under, given the bound of the
// decoder; zero is no bound. A table takes a type byte and at most eight bytes an item, so a bounded decoder refuses a larger
// one before it is decompressed.
func lengthTableLimit(itemsCount uint64, limit int) int {
	if limit <= 0 || itemsCount >= uint64(limit)/8 {
		return limit
	}
	return min(limit, int(1+8*itemsCount))
}

// reservePayload asks reserve for the payload bytes of the strings of the lengths aLens, and returns the bound to decompress
// them under, after the held bytes the destination has: what was reserved, or limit when that is tighter or there is nothing
// to ask.
func reservePayload(reserve func(int) error, aLens []uint64, held, limit int) (int, error) {
	if reserve == nil {
		return limit, nil
	}
	var size uint64
	for _, sLen := range aLens {
		// The lengths are offset by one.
		actualLen := max(sLen, 1) - 1
		if actualLen > math.MaxInt32 || size+actualLen > math.MaxInt32 {
			return 0, zstd.ErrDecompressionLimit
		}
		size += actualLen
	}
	// A limit of zero means unbounded. A payload over the limit fails before it is asked for.
	bound := max(held+int(size), 1)
	if limit > 0 && bound > limit {
		return 0, zstd.ErrDecompressionLimit
	}
	if err := reserve(int(size)); err != nil {
		return 0, err
	}
	return bound, nil
}

// EncodeUint64Block encodes a block of uint64 values into dst.
func EncodeUint64Block(dst []byte, a []uint64) []byte {
	bb := bbPool.Generate()
	bb.Buf = encodeUint64List(bb.Buf[:0], a)
	dst = compressBlock(dst, bb.Buf)
	bbPool.Release(bb)
	return dst
}

// DecodeUint64Block decodes a block of uint64 values from src.
func DecodeUint64Block(dst []uint64, src []byte, itemsCount uint64) ([]uint64, []byte, error) {
	return decodeUint64BlockLimit(dst, src, itemsCount, 0)
}

func decodeUint64BlockLimit(dst []uint64, src []byte, itemsCount uint64, limit int) ([]uint64, []byte, error) {
	// A bounded decode borrows no buffer larger than its bound.
	var bb *bytes.Buffer
	if limit > 0 {
		bb = bbPool.GenerateBounded(limit)
	} else {
		bb = bbPool.Generate()
	}
	defer bbPool.Release(bb)

	var err error
	bb.Buf, src, err = decompressBlockLimit(bb.Buf[:0], src, limit)
	if err != nil {
		return dst, src, fmt.Errorf("cannot decode bytes block: %w", err)
	}

	dst, err = decodeUint64List(dst, bb.Buf, itemsCount)
	if err != nil {
		return dst, src, fmt.Errorf("cannot decode %d uint64 items from bytes block of length %d bytes: %w", itemsCount, len(bb.Buf), err)
	}
	return dst, src, nil
}

const (
	uintBlockType8  = 0
	uintBlockType16 = 1
	uintBlockType32 = 2
	uintBlockType64 = 3
)

func encodeUint64List(dst []byte, a []uint64) []byte {
	nMax := uint64(0)
	for _, n := range a {
		if n > nMax {
			nMax = n
		}
	}
	switch {
	case nMax < (1 << 8):
		dst = append(dst, uintBlockType8)
		for _, n := range a {
			dst = append(dst, byte(n))
		}
	case nMax < (1 << 16):
		dst = append(dst, uintBlockType16)
		for _, n := range a {
			dst = Uint16ToBytes(dst, uint16(n))
		}
	case nMax < (1 << 32):
		dst = append(dst, uintBlockType32)
		for _, n := range a {
			dst = Uint32ToBytes(dst, uint32(n))
		}
	default:
		dst = append(dst, uintBlockType64)
		for _, n := range a {
			dst = Uint64ToBytes(dst, n)
		}
	}
	return dst
}

func decodeUint64List(dst []uint64, src []byte, itemsCount uint64) ([]uint64, error) {
	if len(src) < 1 {
		return dst, fmt.Errorf("cannot decode uint64 block type from empty src")
	}
	blockType := src[0]
	src = src[1:]

	switch blockType {
	case uintBlockType8:
		if err := checkUintBlockLen(len(src), itemsCount, 1); err != nil {
			return dst, err
		}
		dst = slices.Grow(dst, int(itemsCount))
		for _, v := range src {
			dst = append(dst, uint64(v))
		}
	case uintBlockType16:
		if err := checkUintBlockLen(len(src), itemsCount, 2); err != nil {
			return dst, err
		}
		dst = slices.Grow(dst, int(itemsCount))
		for len(src) > 0 {
			v := BytesToUint16(src)
			src = src[2:]
			dst = append(dst, uint64(v))
		}
	case uintBlockType32:
		if err := checkUintBlockLen(len(src), itemsCount, 4); err != nil {
			return dst, err
		}
		dst = slices.Grow(dst, int(itemsCount))
		for len(src) > 0 {
			v := BytesToUint32(src)
			src = src[4:]
			dst = append(dst, uint64(v))
		}
	case uintBlockType64:
		if err := checkUintBlockLen(len(src), itemsCount, 8); err != nil {
			return dst, err
		}
		dst = slices.Grow(dst, int(itemsCount))
		for len(src) > 0 {
			v := BytesToUint64(src)
			src = src[8:]
			dst = append(dst, v)
		}
	default:
		return dst, fmt.Errorf("unexpected uint64 block type: %d; want 0, 1, 2 or 3", blockType)
	}
	return dst, nil
}

func checkUintBlockLen(srcLen int, itemsCount, itemSize uint64) error {
	if itemsCount > math.MaxUint64/itemSize {
		return fmt.Errorf("unexpected block length for %d items of %d bytes; got %d bytes", itemsCount, itemSize, srcLen)
	}
	want := itemSize * itemsCount
	if uint64(srcLen) != want {
		return fmt.Errorf("unexpected block length for %d items; got %d bytes; want %d bytes", itemsCount, srcLen, want)
	}
	return nil
}

const (
	compressTypePlain = 0
	compressTypeZSTD  = 1
)

func compressBlock(dst, src []byte) []byte {
	if len(src) < 128 {
		dst = append(dst, compressTypePlain, byte(len(src)))
		return append(dst, src...)
	}

	dst = append(dst, compressTypeZSTD)
	bb := bbPool.Generate()
	bb.Buf = zstd.Compress(bb.Buf[:0], src, 1)
	dst = VarUint64ToBytes(dst, uint64(len(bb.Buf)))
	dst = append(dst, bb.Buf...)
	bbPool.Release(bb)
	return dst
}

func decompressBlockLimit(dst, src []byte, limit int) ([]byte, []byte, error) {
	if len(src) < 1 {
		return dst, src, fmt.Errorf("cannot decode block type from empty src")
	}
	blockType := src[0]
	src = src[1:]
	switch blockType {
	case compressTypePlain:
		if len(src) < 1 {
			return dst, src, fmt.Errorf("cannot decode plain block size from empty src")
		}
		blockLen := int(src[0])
		src = src[1:]
		if len(src) < blockLen {
			return dst, src, fmt.Errorf("cannot read plain block with the size %d bytes from %d bytes", blockLen, len(src))
		}

		if limit > 0 && len(dst)+blockLen > limit {
			return dst, src, zstd.ErrDecompressionLimit
		}
		dst = append(dst, src[:blockLen]...)
		src = src[blockLen:]
		return dst, src, nil
	case compressTypeZSTD:
		tail, blockLen, err := decodeVarUint64(src)
		if err != nil {
			return dst, src, fmt.Errorf("cannot decode compressed block size: %w", err)
		}
		src = tail
		if uint64(len(src)) < blockLen {
			return dst, src, fmt.Errorf("cannot read compressed block with the size %d bytes from %d bytes", blockLen, len(src))
		}
		compressedBlock := src[:blockLen]
		src = src[blockLen:]

		// Decompress the block
		if limit > 0 && len(dst) == 0 {
			// The bounded result is owned by the caller, so an empty dst takes it without a second copy.
			owned, boundedErr := zstd.DecompressBounded(compressedBlock, limit)
			if boundedErr != nil {
				return dst, src, fmt.Errorf("cannot decompress block: %w", boundedErr)
			}
			return owned, src, nil
		}
		bb := bbPool.Generate()
		if limit > 0 {
			bb.Buf, err = zstd.DecompressBounded(compressedBlock, limit-len(dst))
		} else {
			bb.Buf, err = zstd.Decompress(bb.Buf[:0], compressedBlock)
		}
		if err != nil {
			bbPool.Release(bb)
			return dst, src, fmt.Errorf("cannot decompress block: %w", err)
		}

		// A bounded decode owns its freshly allocated backing. Transfer it when
		// the caller has no destination to avoid keeping two payload copies.
		if limit > 0 && cap(dst) == 0 {
			dst = bb.Buf
			bb.Buf = nil
			bbPool.Release(bb)
			return dst, src, nil
		}
		// Copy the decompressed block to dst.
		dst = append(dst, bb.Buf...)
		bbPool.Release(bb)
		return dst, src, nil
	default:
		return dst, src, fmt.Errorf("unexpected block type: %d; supported types: 0, 1", blockType)
	}
}

var bbPool = bytes.NewBufferPool("encoding.bytesBlock")
