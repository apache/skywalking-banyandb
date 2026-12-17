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
	"container/heap"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/pool"
)

// iter merges the blocks of several parts in the order of the scan. It opens a part, which reads the metadata of all the
// blocks it selects, only once the scan reaches the keys of the part, and gives it up after the last block.
type iter struct {
	err         error
	curBlock    *blockMetadata
	curPart     *part
	blockFilter index.Filter
	recordSkip  blockSkipRecorderFunc
	// onRead is called after every read of block metadata. It may be nil.
	onRead func()
	// parts are the parts that are not open yet. The one the scan reaches first is the last.
	parts     []*part
	partIters []*partKeyIter
	sids      []common.SeriesID
	heap      partKeyIterHeap
	minKey    int64
	maxKey    int64
	asc       bool
}

func (it *iter) releaseCurBlock() {
	if it.curBlock != nil {
		releaseBlockMetadata(it.curBlock)
		it.curBlock = nil
	}
	it.curPart = nil
}

func (it *iter) reset() {
	for i := range it.parts {
		it.parts[i] = nil
	}
	it.parts = it.parts[:0]

	for i := range it.partIters {
		if it.partIters[i] != nil {
			releasePartKeyIter(it.partIters[i])
			it.partIters[i] = nil
		}
	}
	it.partIters = it.partIters[:0]

	for i := range it.heap {
		it.heap[i] = nil
	}
	it.heap = it.heap[:0]

	it.releaseCurBlock()

	it.err = nil
	it.blockFilter = nil
	it.recordSkip = nil
	it.onRead = nil
	it.sids = nil
	it.minKey, it.maxKey = 0, 0
	it.asc = false
}

func (it *iter) init(parts []*part, sids []common.SeriesID, minKey, maxKey int64, blockFilter index.Filter, asc bool, skipRecorder blockSkipRecorderFunc) {
	it.reset()
	it.parts = append(it.parts[:0], parts...)
	it.sids = sids
	it.minKey, it.maxKey = minKey, maxKey
	it.blockFilter = blockFilter
	it.recordSkip = skipRecorder
	it.asc = asc
	sort.SliceStable(it.parts, func(i, j int) bool {
		return it.before(it.firstKey(it.parts[j]), it.firstKey(it.parts[i]))
	})
}

// before reports whether the scan meets key a before key b.
func (it *iter) before(a, b int64) bool {
	if it.asc {
		return a < b
	}
	return a > b
}

// firstKey returns a key that the scan does not meet after any key of p.
func (it *iter) firstKey(p *part) int64 {
	switch {
	case p.partMetadata != nil && it.asc:
		return p.partMetadata.MinKey
	case p.partMetadata != nil:
		return p.partMetadata.MaxKey
	case it.asc:
		return math.MinInt64
	default:
		return math.MaxInt64
	}
}

// openParts opens the parts that may hold the next block of the scan.
func (it *iter) openParts() error {
	for len(it.parts) > 0 {
		last := len(it.parts) - 1
		p := it.parts[last]
		if len(it.heap) > 0 {
			if next, ok := it.heap[0].firstKey(); ok && it.before(next, it.firstKey(p)) {
				return nil
			}
		}
		it.parts[last] = nil
		it.parts = it.parts[:last]

		pki := generatePartKeyIter()
		pki.onRead = it.onRead
		pki.init(p, it.sids, it.minKey, it.maxKey, it.blockFilter, it.asc, it.recordSkip)
		if !pki.nextBlock() {
			err := pki.error()
			releasePartKeyIter(pki)
			if err != nil {
				return fmt.Errorf("cannot initialize sidx iteration: %w", err)
			}
			continue
		}
		it.partIters = append(it.partIters, pki)
		heap.Push(&it.heap, pki)
	}
	return nil
}

func (it *iter) nextBlock() bool {
	if it.err != nil {
		return false
	}

	it.releaseCurBlock()

	if it.err = it.openParts(); it.err != nil {
		return false
	}
	if len(it.heap) == 0 {
		it.err = io.EOF
		return false
	}

	pki := heap.Pop(&it.heap).(*partKeyIter)
	bm, p := pki.current()
	if bm == nil {
		it.releasePartIter(pki)
		it.err = fmt.Errorf("partKeyIter has no current block")
		return false
	}

	it.curBlock = generateBlockMetadata()
	it.curBlock.copyFrom(bm)
	it.curPart = p

	if !pki.nextBlock() {
		err := pki.error()
		it.releasePartIter(pki)
		if err != nil && !errors.Is(err, io.EOF) {
			it.releaseCurBlock()
			it.err = err
			return false
		}
	} else {
		heap.Push(&it.heap, pki)
	}

	return true
}

func (it *iter) current() (*blockMetadata, *part) {
	return it.curBlock, it.curPart
}

// pendingKey returns the first key, in the direction of the scan, that the blocks not yet returned may hold. It reports
// false when no block is left.
func (it *iter) pendingKey() (int64, bool) {
	if it.err != nil {
		return 0, false
	}
	var (
		key   int64
		found bool
	)
	if len(it.heap) > 0 {
		key, found = it.heap[0].firstKey()
	}
	if len(it.parts) > 0 {
		if partKey := it.firstKey(it.parts[len(it.parts)-1]); !found || it.before(partKey, key) {
			key, found = partKey, true
		}
	}
	return key, found
}

func (it *iter) Error() error {
	if errors.Is(it.err, io.EOF) {
		return nil
	}
	return it.err
}

func generateIter() *iter {
	v := iterPool.Get()
	if v == nil {
		return &iter{}
	}
	return v
}

func releaseIter(it *iter) {
	it.reset()
	iterPool.Put(it)
}

var iterPool = pool.Register[*iter]("sidx-iter")

type partKeyIterHeap []*partKeyIter

func (pih *partKeyIterHeap) Len() int {
	return len(*pih)
}

func (pih *partKeyIterHeap) Less(i, j int) bool {
	x := *pih
	bmi, _ := x[i].current()
	bmj, _ := x[j].current()
	if bmi == nil {
		return false
	}
	if bmj == nil {
		return true
	}
	asc := true
	if x[i] != nil {
		asc = x[i].asc
	} else if x[j] != nil {
		asc = x[j].asc
	}
	return bmi.precedes(bmj, asc)
}

func (pih *partKeyIterHeap) Swap(i, j int) {
	x := *pih
	x[i], x[j] = x[j], x[i]
}

func (pih *partKeyIterHeap) Push(x any) {
	*pih = append(*pih, x.(*partKeyIter))
}

func (pih *partKeyIterHeap) Pop() any {
	a := *pih
	v := a[len(a)-1]
	*pih = a[:len(a)-1]
	return v
}

func (it *iter) releasePartIter(p *partKeyIter) {
	if p == nil {
		return
	}
	for i := range it.partIters {
		if it.partIters[i] == p {
			last := len(it.partIters) - 1
			it.partIters[i], it.partIters[last] = it.partIters[last], nil
			it.partIters = it.partIters[:last]
			break
		}
	}
	releasePartKeyIter(p)
}
