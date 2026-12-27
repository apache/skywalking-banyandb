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

package nativeice

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/bits"
	"sync"
	"unsafe"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// postingDecodeScratchPool lends an 8 KiB container-decode buffer only for the
// duration of load so idle cursors do not retain per-cursor decode scratch.
var postingDecodeScratchPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 8192)
		return &buf
	},
}

// TermPostingCursor reads a portable roaring posting one container at a time.
// It is not safe for concurrent use. Contains does not advance Next.
// Allocation reservations belong to the caller's source scope.
type TermPostingCursor struct {
	readHook     func(context.Context, uint32) error
	reader       *Reader
	stored       *storedSegmentReader
	words        []uint64
	start        uint64
	length       uint64
	descriptors  uint64
	offsets      uint64
	dataStart    uint64
	nextDocument uint64
	single       uint64
	count        uint32
	loaded       uint32
	key          uint16
	hasRuns      bool
	hasOffsets   bool
	oneHit       bool
	empty        bool
	closed       bool
	valid        bool
}

// NewTermPostingCursor opens an exact posting without materializing its bitmap.
// A missing term returns an empty cursor. Close the cursor before its Reader.
func (r *Reader) NewTermPostingCursor(ctx context.Context, field string, term []byte) (*TermPostingCursor, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := r.check(); err != nil {
		return nil, err
	}
	if len(r.segments) != 1 {
		return nil, fmt.Errorf("nativeice: term cursor requires one segment, got %d", len(r.segments))
	}
	stored, err := r.storedReader(0)
	if err != nil {
		return nil, err
	}
	if err = query.ReserveAllocation(ctx, uint64(unsafe.Sizeof(TermPostingCursor{}))); err != nil {
		return nil, err
	}
	c := &TermPostingCursor{reader: r, stored: stored, empty: true}
	if err = c.Reset(ctx, field, term); err != nil {
		return nil, err
	}
	return c, nil
}

// ResetReader reuses this cursor's word buffer on another single-segment Reader
// so multi-segment cursors avoid reallocating or double-charging buffers.
func (c *TermPostingCursor) ResetReader(ctx context.Context, reader *Reader, field string, term []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.closed || reader == nil {
		return ErrReaderClosed
	}
	if err := reader.check(); err != nil {
		return err
	}
	if len(reader.segments) != 1 {
		return fmt.Errorf("nativeice: term cursor requires one segment, got %d", len(reader.segments))
	}
	stored, err := reader.storedReader(0)
	if err != nil {
		return err
	}
	return c.resetWith(ctx, reader, stored, field, term)
}

// Reset reuses this cursor's buffers to read another exact term.
func (c *TermPostingCursor) Reset(ctx context.Context, field string, term []byte) error {
	return c.resetWith(ctx, c.reader, c.stored, field, term)
}

func (c *TermPostingCursor) resetWith(ctx context.Context, reader *Reader, stored *storedSegmentReader, field string, term []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.closed {
		return ErrReaderClosed
	}
	if reader != nil {
		if err := reader.check(); err != nil {
			return err
		}
	}
	if err := query.ReserveAllocationOnce(ctx, c, uint64(cap(c.words))*8); err != nil {
		return err
	}
	words, hook := c.words, c.readHook
	*c = TermPostingCursor{reader: reader, stored: stored, words: words, readHook: hook, empty: true}
	dictionary, err := stored.dictionary(field)
	if err != nil || dictionary == nil {
		return err
	}
	offset, found, err := lookupTermPosting(dictionary, term)
	if err != nil {
		return lookupError(stored.path, err)
	}
	if !found {
		return nil
	}
	c.empty = false
	if offset&fstValueEncodingMask == fstValueEncodingOneHit {
		c.oneHit, c.single = true, offset&fstValueDocumentMask
		if c.single >= stored.footer.documentCount {
			return corruptError("single-hit document outside segment")
		}
		return nil
	}
	if offset&fstValueEncodingMask != 0 || offset >= stored.footer.docValueOffset {
		return corruptError("invalid posting offset")
	}
	position := offset
	frequency, err := stored.readUvarint(&position, stored.footer.docValueOffset)
	if err != nil {
		return err
	}
	location, err := stored.readUvarint(&position, stored.footer.docValueOffset)
	if err != nil {
		return err
	}
	if frequency > offset || location > offset || (location > 0 && frequency > offset-location) {
		return corruptError("invalid posting detail offset")
	}
	length, err := stored.readUvarint(&position, stored.footer.docValueOffset)
	if err != nil {
		return err
	}
	if length > stored.maxPostingsLength() || length > stored.footer.docValueOffset-position {
		return corruptError("invalid posting length")
	}
	c.start, c.length = position, length
	return c.readHeader(ctx)
}

// RetainedBytes reports the cursor and its fixed-capacity buffers.
func (c *TermPostingCursor) RetainedBytes() uint64 {
	return uint64(unsafe.Sizeof(*c)) + uint64(cap(c.words))*8
}

// SetReadHookForTest installs a barrier invoked before each uncached container read.
func (c *TermPostingCursor) SetReadHookForTest(hook func(context.Context, uint32) error) {
	c.readHook = hook
}

func (c *TermPostingCursor) check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.closed {
		return ErrReaderClosed
	}
	if c.reader != nil {
		if err := c.reader.check(); err != nil {
			return err
		}
	}
	return query.ReserveAllocationOnce(ctx, c, uint64(cap(c.words))*8)
}

func (c *TermPostingCursor) read(ctx context.Context, offset uint64, dst []byte) error {
	if err := c.check(ctx); err != nil {
		return err
	}
	if offset > c.length || uint64(len(dst)) > c.length-offset {
		return corruptError("posting cursor read outside bitmap")
	}
	return c.stored.readInto(c.start+offset, dst)
}

func (c *TermPostingCursor) u32(ctx context.Context, offset uint64) (uint32, error) {
	var data [4]byte
	if err := c.read(ctx, offset, data[:]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(data[:]), nil
}

func (c *TermPostingCursor) readHeader(ctx context.Context) error {
	cookie, err := c.u32(ctx, 0)
	if err != nil {
		return err
	}
	switch {
	case cookie&65535 == 12347:
		c.hasRuns = true
		c.count = cookie>>16 + 1
		c.descriptors = 4 + uint64((c.count+7)/8)
	case cookie == 12346:
		c.count, err = c.u32(ctx, 4)
		if err != nil {
			return err
		}
		c.descriptors = 8
	default:
		return corruptError("invalid roaring posting cookie")
	}
	if c.count > 65536 {
		return corruptError("too many roaring containers")
	}
	c.offsets = c.descriptors + uint64(c.count)*4
	c.hasOffsets = !c.hasRuns || c.count >= 4
	c.dataStart = c.offsets
	if c.hasOffsets {
		c.dataStart += uint64(c.count) * 4
	}
	if c.dataStart > c.length {
		return corruptError("truncated roaring header")
	}
	if c.count == 0 && c.dataStart != c.length {
		return corruptError("trailing empty posting data")
	}
	return nil
}

func (c *TermPostingCursor) descriptor(ctx context.Context, index uint32) (uint16, uint32, error) {
	value, err := c.u32(ctx, c.descriptors+uint64(index)*4)
	return uint16(value), (value >> 16) + 1, err
}

func (c *TermPostingCursor) containerInfo(ctx context.Context, index uint32) (uint16, uint32, bool, error) {
	key, card, err := c.descriptor(ctx, index)
	if err != nil {
		return 0, 0, false, err
	}
	if index > 0 {
		previous, _, previousErr := c.descriptor(ctx, index-1)
		if previousErr != nil {
			return 0, 0, false, previousErr
		}
		if previous >= key {
			return 0, 0, false, corruptError("unordered roaring container keys")
		}
	}
	var run [1]byte
	if c.hasRuns {
		if err = c.read(ctx, 4+uint64(index/8), run[:]); err != nil {
			return 0, 0, false, err
		}
	}
	return key, card, run[0]&(1<<(index%8)) != 0, nil
}

func (c *TermPostingCursor) containerLength(ctx context.Context, start uint64, card uint32, run bool) (uint64, error) {
	if run {
		var header [2]byte
		if err := c.read(ctx, start, header[:]); err != nil {
			return 0, err
		}
		return 2 + uint64(binary.LittleEndian.Uint16(header[:]))*4, nil
	}
	if card > 4096 {
		return 8192, nil
	}
	return uint64(card) * 2, nil
}

func (c *TermPostingCursor) containerStart(ctx context.Context, index uint32) (uint64, error) {
	if c.hasOffsets {
		offset, err := c.u32(ctx, c.offsets+uint64(index)*4)
		if err != nil {
			return 0, err
		}
		if uint64(offset) < c.dataStart || uint64(offset) >= c.length || (index == 0 && uint64(offset) != c.dataStart) {
			return 0, corruptError("invalid roaring container offset")
		}
		return uint64(offset), nil
	}
	// Portable run bitmaps with fewer than four containers omit offsets.
	start := c.dataStart
	for i := uint32(0); i < index; i++ {
		_, card, run, err := c.containerInfo(ctx, i)
		if err != nil {
			return 0, err
		}
		length, err := c.containerLength(ctx, start, card, run)
		if err != nil {
			return 0, err
		}
		start += length
	}
	return start, nil
}

func (c *TermPostingCursor) load(ctx context.Context, index uint32) error {
	if c.valid && c.loaded == index {
		return c.check(ctx)
	}
	if c.readHook != nil {
		if err := c.readHook(ctx, index); err != nil {
			return err
		}
	}
	key, card, run, err := c.containerInfo(ctx, index)
	if err != nil {
		return err
	}
	start, err := c.containerStart(ctx, index)
	if err != nil {
		return err
	}
	if index > 0 && c.hasOffsets {
		_, previousCard, previousRun, previousErr := c.containerInfo(ctx, index-1)
		if previousErr != nil {
			return previousErr
		}
		previousStart, previousErr := c.containerStart(ctx, index-1)
		if previousErr != nil {
			return previousErr
		}
		previousLength, previousErr := c.containerLength(ctx, previousStart, previousCard, previousRun)
		if previousErr != nil {
			return previousErr
		}
		if previousStart+previousLength != start {
			return corruptError("overlapping roaring container offsets")
		}
	}
	length, err := c.containerLength(ctx, start, card, run)
	if err != nil {
		return err
	}
	if start > c.length || length > c.length-start {
		return corruptError("truncated roaring container")
	}
	end := start + length
	if index+1 == c.count {
		if end != c.length {
			return corruptError("trailing roaring posting bytes")
		}
	} else if c.hasOffsets {
		next, nextErr := c.containerStart(ctx, index+1)
		if nextErr != nil {
			return nextErr
		}
		if next != end {
			return corruptError("inconsistent roaring container offset")
		}
	}
	if c.words == nil {
		if err = query.ReserveAllocationOnce(ctx, c, 8192); err != nil {
			return err
		}
		c.words = make([]uint64, 1024)
	}
	clear(c.words)
	c.valid = false
	scratchPtr := postingDecodeScratchPool.Get().(*[]byte)
	err = c.decodeContainer(ctx, *scratchPtr, start, length, card, run)
	postingDecodeScratchPool.Put(scratchPtr)
	if err != nil {
		return err
	}

	var actual uint32
	for _, word := range c.words {
		actual += uint32(bits.OnesCount64(word))
	}
	if actual != card {
		return corruptError("incorrect roaring cardinality")
	}
	// Validate the highest document before exposing any member of this container.
	for i := len(c.words) - 1; i >= 0; i-- {
		if c.words[i] != 0 {
			maximum := uint64(key)<<16 | uint64(i*64+63-bits.LeadingZeros64(c.words[i]))
			if maximum >= c.stored.footer.documentCount {
				return corruptError("posting document outside segment")
			}
			break
		}
	}
	c.loaded, c.key, c.valid = index, key, true
	return nil
}

func (c *TermPostingCursor) decodeContainer(ctx context.Context, scratch []byte, start, length uint64, card uint32, run bool) error {
	if run {
		return c.decodeRuns(ctx, scratch, start+2, start+length)
	}
	if err := c.read(ctx, start, scratch[:length]); err != nil {
		return err
	}
	if card > 4096 {
		for i := range c.words {
			c.words[i] = binary.LittleEndian.Uint64(scratch[i*8:])
		}
		return nil
	}
	var previous uint16
	for i := uint32(0); i < card; i++ {
		value := binary.LittleEndian.Uint16(scratch[i*2:])
		if i > 0 && value <= previous {
			return corruptError("unordered roaring array")
		}
		c.words[value/64] |= uint64(1) << (value % 64)
		previous = value
	}
	return nil
}

func (c *TermPostingCursor) decodeRuns(ctx context.Context, scratch []byte, position, end uint64) error {
	// Decode runs in bounded blocks even when the encoded run count is large.
	var previousEnd uint32
	first := true
	for position < end {
		size := min(end-position, uint64(len(scratch)))
		if err := c.read(ctx, position, scratch[:size]); err != nil {
			return err
		}
		for offset := uint64(0); offset < size; offset += 4 {
			low := uint32(binary.LittleEndian.Uint16(scratch[offset:]))
			high := low + uint32(binary.LittleEndian.Uint16(scratch[offset+2:]))
			if high > 65535 || (!first && low <= previousEnd) {
				return corruptError("invalid roaring run")
			}
			for word := low / 64; word <= high/64; word++ {
				mask := ^uint64(0)
				if word == low/64 {
					mask &= ^uint64(0) << (low % 64)
				}
				if word == high/64 {
					mask &= ^uint64(0) >> (63 - high%64)
				}
				c.words[word] |= mask
			}
			previousEnd, first = high, false
		}
		position += size
	}
	return nil
}

func (c *TermPostingCursor) find(ctx context.Context, key uint16) (uint32, error) {
	if c.valid && c.key == key {
		return c.loaded, nil
	}
	lo, hi := uint32(0), c.count
	for lo < hi {
		mid := lo + (hi-lo)/2
		found, _, err := c.descriptor(ctx, mid)
		if err != nil {
			return 0, err
		}
		if found < key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, nil
}

// Next returns the next document in ascending order.
func (c *TermPostingCursor) Next(ctx context.Context) (uint64, bool, error) {
	if err := c.check(ctx); err != nil {
		return 0, false, err
	}
	if c.empty || c.nextDocument >= 1<<32 {
		return 0, false, nil
	}
	if c.oneHit {
		if c.nextDocument > c.single {
			return 0, false, nil
		}
		c.nextDocument = c.single + 1
		return c.single, true, nil
	}
	index, err := c.find(ctx, uint16(c.nextDocument>>16))
	if err != nil {
		return 0, false, err
	}
	for ; index < c.count; index++ {
		if err = c.load(ctx, index); err != nil {
			return 0, false, err
		}
		low := uint32(0)
		if uint64(c.key) == c.nextDocument>>16 {
			low = uint32(c.nextDocument & 65535)
		}
		for wordIndex := low / 64; wordIndex < 1024; wordIndex++ {
			word := c.words[wordIndex]
			if wordIndex == low/64 {
				word &= ^uint64(0) << (low % 64)
			}
			if word != 0 {
				document := uint64(c.key)<<16 | uint64(wordIndex*64+uint32(bits.TrailingZeros64(word)))
				c.nextDocument = document + 1
				return document, true, nil
			}
		}
	}
	c.nextDocument = 1 << 32
	return 0, false, nil
}

// Contains checks membership without changing the iteration position.
func (c *TermPostingCursor) Contains(ctx context.Context, document uint64) (bool, error) {
	if err := c.check(ctx); err != nil {
		return false, err
	}
	if c.empty || document >= 1<<32 {
		return false, nil
	}
	if c.oneHit {
		return document == c.single, nil
	}
	key := uint16(document >> 16)
	index, err := c.find(ctx, key)
	if err != nil || index == c.count {
		return false, err
	}
	if c.valid && c.loaded == index && c.key != key {
		return false, nil
	}
	if !c.valid || c.loaded != index {
		candidateKey, _, descriptorErr := c.descriptor(ctx, index)
		if descriptorErr != nil {
			return false, descriptorErr
		}
		if candidateKey != key {
			return false, nil
		}
	}
	if err = c.load(ctx, index); err != nil {
		return false, err
	}
	low := uint16(document)
	return c.words[low/64]&(uint64(1)<<(low%64)) != 0, nil
}

// Close releases retained buffers. The source scope owns their reservations.
func (c *TermPostingCursor) Close() error {
	c.closed = true
	c.words = nil
	c.reader = nil
	c.stored = nil
	return nil
}
