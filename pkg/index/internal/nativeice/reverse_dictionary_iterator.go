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
	"bytes"
	"context"
	"errors"
	"unsafe"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

const reverseDictionaryBaseReservation = 32 << 10

// OrderedDictionaryTermIterator traverses dictionary states in either key
// order, retaining only a bounded page window and one root-to-key path.
// It is not safe for concurrent use.
type OrderedDictionaryTermIterator struct {
	reader           *Reader
	root             *reverseDictionaryFrame
	current          *reverseDictionaryFrame
	start            []byte
	end              []byte
	key              []byte
	window           fstWindow
	extraReservation uint64
	closed           bool
	done             bool
	descending       bool
}

// reverseDictionaryFrame keeps decoded transitions on the FST's own slices
// rather than fixed [256] arrays so many open segment cursors do not retain
// ~4.4 KiB per tree depth when most states have only a handful of transitions.
type reverseDictionaryFrame struct {
	parent  *reverseDictionaryFrame
	child   *reverseDictionaryFrame
	node    fstNode
	address uint64
	next    int
}

func frameSliceBytes(frame *reverseDictionaryFrame) uint64 {
	return uint64(cap(frame.node.keys)) + uint64(cap(frame.node.dests)+cap(frame.node.outs))*8
}

// ReverseDictionaryTermIterator is the descending ordered dictionary cursor.
type ReverseDictionaryTermIterator = OrderedDictionaryTermIterator

// NewReverseDictionaryTermIterator opens a descending [start,end) walk.
func (r *Reader) NewReverseDictionaryTermIterator(ctx context.Context, field string, start, end []byte) (*ReverseDictionaryTermIterator, error) {
	return r.NewOrderedDictionaryTermIterator(ctx, field, start, end, true)
}

// NewOrderedDictionaryTermIterator opens one segment's terms in [start,end).
// Empty bounds mean unbounded. Both in-memory and persisted dictionaries use
// the same portable FST state decoder; no dictionary-sized copy is made.
func (r *Reader) NewOrderedDictionaryTermIterator(
	ctx context.Context, field string, start, end []byte, descending bool,
) (*OrderedDictionaryTermIterator, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := r.check(); err != nil {
		return nil, err
	}
	if len(r.segments) != 1 {
		return nil, errors.New("nativeice: ordered dictionary requires one segment")
	}
	stored, err := r.storedReader(0)
	if err != nil {
		return nil, err
	}
	base, length, found, err := stored.locateDictionary(field)
	if err != nil {
		return nil, err
	}
	if err = query.ReserveAllocation(ctx, reverseDictionaryBaseReservation+uint64(len(start))+uint64(len(end))); err != nil {
		return nil, err
	}
	iterator := &OrderedDictionaryTermIterator{
		reader: r, start: make([]byte, len(start)), end: make([]byte, len(end)), done: !found, descending: descending,
	}
	copy(iterator.start, start)
	copy(iterator.end, end)
	if !found || (len(end) > 0 && bytes.Compare(start, end) >= 0) {
		iterator.done = true
		return iterator, nil
	}
	fst, err := openPagedFST(stored.file, stored.path, base, length)
	if err != nil {
		return nil, err
	}
	iterator.window.reset(fst, fstWindowShape{shift: 12, slots: 4})
	if err = iterator.push(ctx, fst.root); err != nil {
		return nil, err
	}
	return iterator, nil
}

func (i *OrderedDictionaryTermIterator) reserve(ctx context.Context, extra uint64) error {
	if err := query.ReserveAllocationOnce(ctx, i, i.extraReservation+extra); err != nil {
		return err
	}
	i.extraReservation += extra
	return nil
}

func (i *OrderedDictionaryTermIterator) push(ctx context.Context, address uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	parent := i.current
	if parent != nil && address >= parent.address && address > pagedFSTNoneAddr {
		return corruptError("cyclic ordered dictionary path")
	}
	var frame *reverseDictionaryFrame
	if parent != nil {
		frame = parent.child
	} else {
		frame = i.root
	}
	if frame == nil {
		if err := i.reserve(ctx, uint64(unsafe.Sizeof(reverseDictionaryFrame{}))); err != nil {
			return err
		}
		frame = &reverseDictionaryFrame{parent: parent}
		if parent != nil {
			parent.child = frame
		} else {
			i.root = frame
		}
	}
	before := frameSliceBytes(frame)
	if err := i.window.node(address, &frame.node); err != nil {
		if frameSliceBytes(frame) > before {
			frame.node = fstNode{}
		}
		return err
	}
	if after := frameSliceBytes(frame); after > before {
		if err := i.reserve(ctx, after-before); err != nil {
			frame.node = fstNode{}
			return err
		}
	}
	for position := 1; position < len(frame.node.keys); position++ {
		if frame.node.keys[position] <= frame.node.keys[position-1] {
			return corruptError("unordered ordered dictionary transitions")
		}
	}
	frame.address, frame.next = address, len(frame.node.keys)-1
	if !i.descending {
		frame.next = -1
	}
	i.current = frame
	return nil
}

func (i *OrderedDictionaryTermIterator) appendKey(ctx context.Context, input byte) error {
	if len(i.key) == cap(i.key) {
		capacity := max(32, cap(i.key)*2)
		if err := i.reserve(ctx, uint64(capacity)); err != nil {
			return err
		}
		key := make([]byte, len(i.key), capacity)
		copy(key, i.key)
		i.key = key
	}
	i.key = append(i.key, input)
	return nil
}

// NextKey returns a borrowed key valid until the next call. The present flag
// distinguishes the empty key from exhaustion. No posting is read.
func (i *OrderedDictionaryTermIterator) NextKey(ctx context.Context) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if i.reader != nil {
		if err := i.reader.check(); err != nil {
			return nil, false, err
		}
	}
	if i.closed || i.done {
		return nil, false, nil
	}
	if err := query.ReserveAllocationOnce(ctx, i, i.extraReservation); err != nil {
		return nil, false, err
	}
	if !i.descending {
		return i.nextAscending(ctx)
	}
	return i.nextDescending(ctx)
}

func (i *OrderedDictionaryTermIterator) nextDescending(ctx context.Context) ([]byte, bool, error) {
	for i.current != nil {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		frame := i.current
		if frame.next >= 0 {
			position := frame.next
			frame.next--
			if err := i.appendKey(ctx, frame.node.keys[position]); err != nil {
				return nil, false, err
			}
			// A prefix at or above the exclusive end excludes its whole subtree.
			if len(i.end) > 0 && bytes.Compare(i.key, i.end) >= 0 {
				i.key = i.key[:len(i.key)-1]
				continue
			}
			if err := i.push(ctx, frame.node.dests[position]); err != nil {
				return nil, false, err
			}
			continue
		}
		if frame.next == -1 {
			frame.next = -2
			if frame.node.final {
				if bytes.Compare(i.key, i.start) < 0 {
					i.done = true
					return nil, false, nil
				}
				return i.key, true, nil
			}
		}
		i.current = frame.parent
		if i.current != nil {
			i.key = i.key[:len(i.key)-1]
		}
	}
	i.done = true
	return nil, false, nil
}

func (i *OrderedDictionaryTermIterator) nextAscending(ctx context.Context) ([]byte, bool, error) {
	for i.current != nil {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		frame := i.current
		if frame.next == -1 {
			frame.next = 0
			if frame.node.final && bytes.Compare(i.key, i.start) >= 0 {
				return i.key, true, nil
			}
		}
		if frame.next < len(frame.node.keys) {
			position := frame.next
			frame.next++
			if err := i.appendKey(ctx, frame.node.keys[position]); err != nil {
				return nil, false, err
			}
			// Skip disjoint prefixes before decoding any state in their subtrees.
			below := bytes.Compare(i.key, i.start) < 0 && !bytes.HasPrefix(i.start, i.key)
			above := len(i.end) > 0 && bytes.Compare(i.key, i.end) >= 0
			if below || above {
				i.key = i.key[:len(i.key)-1]
				continue
			}
			if err := i.push(ctx, frame.node.dests[position]); err != nil {
				return nil, false, err
			}
			continue
		}
		i.current = frame.parent
		if i.current != nil {
			i.key = i.key[:len(i.key)-1]
		}
	}
	i.done = true
	return nil, false, nil
}

// RetainedBytes reports owned cursor, path, bounds and page-buffer capacity.
// The segment Reader and its shared dictionary caches are excluded.
func (i *OrderedDictionaryTermIterator) RetainedBytes() uint64 {
	size := uint64(unsafe.Sizeof(*i)) + uint64(cap(i.start)+cap(i.end)+cap(i.key)+cap(i.window.scratch))
	size += uint64(cap(i.window.pages)) * uint64(unsafe.Sizeof(fstPage{}))
	for _, page := range i.window.pages {
		size += uint64(cap(page.data))
	}
	if i.window.fst != nil {
		size += uint64(unsafe.Sizeof(pagedFST{})) + uint64(cap(i.window.fst.top))
	}
	for frame := i.root; frame != nil; frame = frame.child {
		size += uint64(unsafe.Sizeof(*frame)) + frameSliceBytes(frame)
	}
	return size
}

// Close releases the iterator's buffers; its query scope owns reservations.
func (i *OrderedDictionaryTermIterator) Close() error {
	i.closed = true
	i.reader = nil
	i.root = nil
	i.current = nil
	i.start = nil
	i.end = nil
	i.key = nil
	i.window = fstWindow{}
	return nil
}
