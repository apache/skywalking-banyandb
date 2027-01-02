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

package trace

import (
	"errors"
	"fmt"
	"io"
	"sort"

	"github.com/apache/skywalking-banyandb/pkg/bytes"
	"github.com/apache/skywalking-banyandb/pkg/compress/zstd"
	"github.com/apache/skywalking-banyandb/pkg/encoding"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/pool"
)

type partIter struct {
	err      error
	p        *part
	curBlock *blockMetadata
	// onRead learns of every primary block that was read. It may be nil.
	onRead func()
	// budget reserves the buffers of every primary block before they are allocated. It may be nil.
	budget               *primaryBlockBudget
	tids                 []string
	primaryBlockMetadata []primaryBlockMetadata
	bms                  []blockMetadata
	compressedPrimaryBuf []byte
	primaryBuf           []byte
	tidIdx               int
	// primaryBlocks counts the primary blocks that were read.
	primaryBlocks int
}

func (pi *partIter) reset() {
	pi.curBlock = nil
	pi.p = nil
	pi.tids = nil
	pi.tidIdx = 0
	pi.primaryBlocks = 0
	pi.primaryBlockMetadata = nil
	pi.bms = nil
	pi.compressedPrimaryBuf = pi.compressedPrimaryBuf[:0]
	pi.primaryBuf = pi.primaryBuf[:0]
	pi.err = nil
}

func (pi *partIter) init(bma *blockMetadataArray, p *part, tids []string) {
	pi.reset()
	pi.curBlock = &blockMetadata{}
	pi.p = p

	pi.bms = bma.arr
	pi.tids = tids

	pi.primaryBlockMetadata = p.primaryBlockMetadata

	pi.nextTraceID()
}

// takeBuffers takes the buffers of a finished iterator.
func (pi *partIter) takeBuffers(done *partIter) {
	pi.compressedPrimaryBuf, done.compressedPrimaryBuf = done.compressedPrimaryBuf[:0], nil
	pi.primaryBuf, done.primaryBuf = done.primaryBuf[:0], nil
}

func (pi *partIter) nextTraceID() bool {
	if pi.tidIdx >= len(pi.tids) {
		pi.err = io.EOF
		return false
	}
	pi.curBlock.traceID = pi.tids[pi.tidIdx]
	pi.tidIdx++
	return true
}

func (pi *partIter) searchTargetTraceID(tid string) bool {
	if pi.curBlock.traceID >= tid {
		return true
	}
	if !pi.nextTraceID() {
		return false
	}
	if pi.curBlock.traceID >= tid {
		return true
	}
	tids := pi.tids[pi.tidIdx:]
	pi.tidIdx += sort.Search(len(tids), func(i int) bool {
		return tid <= tids[i]
	})
	if pi.tidIdx >= len(pi.tids) {
		pi.tidIdx = len(pi.tids)
		pi.err = io.EOF
		return false
	}
	pi.curBlock.traceID = pi.tids[pi.tidIdx]
	pi.tidIdx++
	return true
}

func (pi *partIter) nextBlock() bool {
	for {
		if pi.err != nil {
			return false
		}
		if len(pi.bms) == 0 {
			if !pi.loadNextBlockMetadata() {
				return false
			}
		}
		if pi.findBlock() {
			return true
		}
	}
}

func (pi *partIter) error() error {
	if errors.Is(pi.err, io.EOF) {
		return nil
	}
	return pi.err
}

func (pi *partIter) nextTID() bool {
	if pi.tidIdx >= len(pi.tids) {
		pi.err = io.EOF
		return false
	}
	pi.curBlock.traceID = pi.tids[pi.tidIdx]
	pi.tidIdx++
	return true
}

func (pi *partIter) searchTargetTID(tid string) bool {
	if pi.curBlock.traceID >= tid {
		return true
	}
	if !pi.nextTID() {
		return false
	}
	if pi.curBlock.traceID >= tid {
		return true
	}
	tids := pi.tids[pi.tidIdx:]
	pi.tidIdx += sort.Search(len(tids), func(i int) bool {
		return tid <= tids[i]
	})
	if pi.tidIdx >= len(pi.tids) {
		pi.tidIdx = len(pi.tids)
		pi.err = io.EOF
		return false
	}
	pi.curBlock.traceID = pi.tids[pi.tidIdx]
	pi.tidIdx++
	return true
}

func (pi *partIter) loadNextBlockMetadata() bool {
	if len(pi.primaryBlockMetadata) > 0 {
		if !pi.searchTargetTraceID(pi.primaryBlockMetadata[0].traceID) {
			return false
		}
		pi.primaryBlockMetadata = searchPBM(pi.primaryBlockMetadata, pi.curBlock.traceID)

		pbm := &pi.primaryBlockMetadata[0]
		pi.primaryBlockMetadata = pi.primaryBlockMetadata[1:]
		if pi.curBlock.traceID < pbm.traceID {
			logger.Panicf("invariant violation: pi.curBlock.traceID cannot be smaller than pbm.traceID; got %+v vs %+v", &pi.curBlock.traceID, &pbm.traceID)
		}

		var err error
		pi.primaryBlocks++
		pi.bms, err = pi.readPrimaryBlock(pi.bms[:0], pbm)
		if err != nil {
			pi.err = fmt.Errorf("cannot read primary block for part %q at offset %d with size %d: %w",
				&pi.p.partMetadata, pbm.offset, pbm.size, err)
			return false
		}
		if pi.onRead != nil {
			pi.onRead()
		}
		return true
	}
	pi.err = io.EOF
	return false
}

func searchPBM(pbmIndex []primaryBlockMetadata, tid string) []primaryBlockMetadata {
	if tid < pbmIndex[0].traceID {
		logger.Panicf("invariant violation: tid cannot be smaller than pbmIndex[0]; got %s vs %s", tid, pbmIndex[0].traceID)
	}

	if tid == pbmIndex[0].traceID {
		return pbmIndex
	}

	n := sort.Search(len(pbmIndex), func(i int) bool {
		return tid <= pbmIndex[i].traceID
	})
	if n == 0 {
		logger.Panicf("invariant violation: sort.Search returned 0 for tid > pbmIndex[0].traceID; tid=%+v; pbmIndex[0].traceID=%+v",
			tid, &pbmIndex[0].traceID)
	}
	return pbmIndex[n-1:]
}

func (pi *partIter) readPrimaryBlock(bms []blockMetadata, mr *primaryBlockMetadata) ([]blockMetadata, error) {
	if pi.budget != nil {
		if err := pi.budget.begin(pi, mr.size); err != nil {
			return nil, err
		}
	}
	pi.compressedPrimaryBuf = bytes.ResizeOver(pi.compressedPrimaryBuf, int(mr.size))
	fs.MustReadData(pi.p.primary, int64(mr.offset), pi.compressedPrimaryBuf)

	var err error
	if pi.budget != nil {
		pi.primaryBuf, err = pi.budget.decompress(pi)
	} else {
		pi.primaryBuf, err = zstd.Decompress(pi.primaryBuf[:0], pi.compressedPrimaryBuf)
	}
	if err != nil {
		return nil, fmt.Errorf("cannot decompress index block: %w", err)
	}
	if pi.budget != nil {
		if err = pi.budget.unmarshal(pi); err != nil {
			return nil, err
		}
	}
	bms, err = unmarshalBlockMetadataFiltered(bms, pi.primaryBuf, pi.p.tagType, pi.tids)
	if err != nil {
		return nil, fmt.Errorf("cannot unmarshal index block: %w", err)
	}
	return bms, nil
}

func (pi *partIter) findBlock() bool {
	bhs := pi.bms
	for len(bhs) > 0 {
		tid := pi.curBlock.traceID
		if bhs[0].traceID < tid {
			n := sort.Search(len(bhs), func(i int) bool {
				return tid <= bhs[i].traceID
			})
			if n == len(bhs) {
				pi.bms = nil
				return false
			}
			bhs = bhs[n:]
		}
		bm := &bhs[0]

		if bm.traceID != tid {
			if !pi.searchTargetTID(bm.traceID) {
				return false
			}
			continue
		}

		pi.curBlock = bm

		pi.bms = bhs[1:]
		return true
	}
	pi.bms = nil
	return false
}

type partMergeIter struct {
	seqReaders           seqReaders
	tagType              map[string]pbv1.ValueType
	err                  error
	primaryBlockMetadata []primaryBlockMetadata
	compressedPrimaryBuf []byte
	primaryBuf           []byte
	partPath             string
	block                blockPointer
	partID               uint64
	primaryMetadataIdx   int
}

func (pmi *partMergeIter) reset() {
	pmi.err = nil
	pmi.seqReaders.reset()
	pmi.tagType = nil
	pmi.primaryBlockMetadata = nil
	pmi.primaryMetadataIdx = 0
	pmi.primaryBuf = pmi.primaryBuf[:0]
	pmi.compressedPrimaryBuf = pmi.compressedPrimaryBuf[:0]
	pmi.block.reset()
	pmi.partID = 0
	pmi.partPath = ""
}

func (pmi *partMergeIter) mustInitFromPart(p *part) {
	pmi.reset()
	pmi.seqReaders.init(p)
	pmi.tagType = p.tagType
	pmi.primaryBlockMetadata = p.primaryBlockMetadata
	pmi.partID = p.partMetadata.ID
	pmi.partPath = p.path
}

func (pmi *partMergeIter) error() error {
	if pmi.err == nil || errors.Is(pmi.err, io.EOF) {
		return nil
	}
	return pmi.err
}

func (pmi *partMergeIter) nextBlockMetadata() bool {
	if pmi.err != nil {
		return false
	}
	pmi.block.reset()
	if len(pmi.primaryBuf) == 0 {
		if err := pmi.loadPrimaryBuf(); err != nil {
			pmi.err = pmi.attributeReadErr(err)
			return false
		}
	}
	if err := pmi.loadBlockMetadata(); err != nil {
		pmi.err = pmi.attributeReadErr(err)
		return false
	}
	return true
}

// attributeReadErr wraps a read-side failure in *unreadablePartError so the merge loop can
// recover the failing part's identity. io.EOF marks a clean end of iteration, not a failure,
// so it is left unwrapped: error() filters it out.
func (pmi *partMergeIter) attributeReadErr(err error) error {
	if errors.Is(err, io.EOF) {
		return err
	}
	return &unreadablePartError{err: err, partID: pmi.partID, partPath: pmi.partPath}
}

func (pmi *partMergeIter) loadPrimaryBuf() error {
	if pmi.primaryMetadataIdx >= len(pmi.primaryBlockMetadata) {
		return io.EOF
	}
	pm := pmi.primaryBlockMetadata[pmi.primaryMetadataIdx]
	pmi.compressedPrimaryBuf = bytes.ResizeOver(pmi.compressedPrimaryBuf, int(pm.size))
	pmi.seqReaders.primary.mustReadFull(pmi.compressedPrimaryBuf)
	var err error
	pmi.primaryBuf, err = zstd.Decompress(pmi.primaryBuf[:0], pmi.compressedPrimaryBuf)
	if err != nil {
		return fmt.Errorf("cannot decompress primary block: %w", err)
	}
	pmi.primaryMetadataIdx++
	return nil
}

func (pmi *partMergeIter) loadBlockMetadata() error {
	pmi.block.reset()
	var err error
	pmi.primaryBuf, err = pmi.block.bm.unmarshal(pmi.primaryBuf, pmi.tagType)
	if err != nil {
		pm := pmi.primaryBlockMetadata[pmi.primaryMetadataIdx-1]
		return fmt.Errorf("can't read block metadata from primary at %d: %w", pm.offset, err)
	}
	return nil
}

func (pmi *partMergeIter) peekBlockMetadata() (*blockMetadata, bool) {
	if len(pmi.primaryBuf) == 0 {
		// At a primary-block (granule) boundary the current primaryBuf is
		// exhausted, but more blocks may exist in the next granule. Look ahead
		// using the granule index, whose traceID is the first traceID of that
		// granule. Returning false here would let the fast path treat the
		// current block as the unique tail of its traceID even when the same
		// traceID continues in the next granule, producing split blocks and,
		// after a re-merge, the "offset must equal bytesRead" panic. Only the
		// traceID is needed by the caller to decide fast vs slow path.
		if pmi.primaryMetadataIdx >= len(pmi.primaryBlockMetadata) {
			return nil, false
		}
		bm := generateBlockMetadata()
		bm.reset()
		bm.traceID = pmi.primaryBlockMetadata[pmi.primaryMetadataIdx].traceID
		return bm, true
	}
	bm := generateBlockMetadata()
	_, err := bm.unmarshal(pmi.primaryBuf, pmi.tagType)
	if err != nil {
		return nil, false
	}
	return bm, true
}

func (pmi *partMergeIter) mustLoadBlockData(decoder *encoding.BytesBlockDecoder, block *blockPointer) {
	block.block.mustSeqReadFrom(decoder, &pmi.seqReaders, pmi.block.bm)
}

func (pmi *partMergeIter) mustReadRaw(r *rawBlock, bm *blockMetadata) {
	r.bm = bm
	// spans
	if bm.spans != nil && bm.spans.size > 0 {
		// Validate the reader is aligned to the expected offset
		if bm.spans.offset != pmi.seqReaders.spans.bytesRead {
			logger.Panicf("offset %d must be equal to bytesRead %d", bm.spans.offset, pmi.seqReaders.spans.bytesRead)
		}
		r.spans = bytes.ResizeOver(r.spans[:0], int(bm.spans.size))
		pmi.seqReaders.spans.mustReadFull(r.spans)
	} else {
		r.spans = r.spans[:0]
	}
	// tags
	if len(bm.tags) > 0 {
		if r.tags == nil {
			r.tags = make(map[string][]byte, len(bm.tags))
		}
		if r.tagMetadata == nil {
			r.tagMetadata = make(map[string][]byte, len(bm.tags))
		}
		for name, db := range bm.tags {
			// read tag metadata block
			// Validate the tag metadata reader alignment
			if db.offset != pmi.seqReaders.tagMetadata[name].bytesRead {
				logger.Panicf("offset %d must be equal to bytesRead %d", db.offset, pmi.seqReaders.tagMetadata[name].bytesRead)
			}
			mb := r.tagMetadata[name]
			mb = bytes.ResizeOver(mb[:0], int(db.size))
			pmi.seqReaders.tagMetadata[name].mustReadFull(mb)
			r.tagMetadata[name] = mb
			// parse to locate tag values range
			tm := generateTagMetadata()
			if err := tm.unmarshal(mb); err != nil {
				logger.Panicf("cannot unmarshal tag metadata: %v", err)
			}
			// read tag values
			// Validate the tag values reader alignment
			if tm.offset != pmi.seqReaders.tags[name].bytesRead {
				logger.Panicf("offset %d must be equal to bytesRead %d", tm.offset, pmi.seqReaders.tags[name].bytesRead)
			}
			vb := r.tags[name]
			vb = bytes.ResizeOver(vb[:0], int(tm.size))
			pmi.seqReaders.tags[name].mustReadFull(vb)
			r.tags[name] = vb
			releaseTagMetadata(tm)
		}
		for k := range r.tags {
			if _, ok := bm.tags[k]; !ok {
				delete(r.tags, k)
			}
		}
		for k := range r.tagMetadata {
			if _, ok := bm.tags[k]; !ok {
				delete(r.tagMetadata, k)
			}
		}
	} else {
		// Clear maps for tags that are not present
		for k := range r.tags {
			delete(r.tags, k)
		}
		for k := range r.tagMetadata {
			delete(r.tagMetadata, k)
		}
	}
}

func generatePartMergeIter() *partMergeIter {
	v := pmiPool.Get()
	if v == nil {
		return &partMergeIter{}
	}
	return v
}

func releasePartMergeIter(pmi *partMergeIter) {
	pmi.reset()
	pmiPool.Put(pmi)
}

var pmiPool = pool.Register[*partMergeIter]("trace-partMergeIter")

type partMergeIterHeap []*partMergeIter

func (pih *partMergeIterHeap) Len() int {
	return len(*pih)
}

func (pih *partMergeIterHeap) Less(i, j int) bool {
	x := *pih
	return x[i].block.bm.less(&x[j].block.bm)
}

func (pih *partMergeIterHeap) Swap(i, j int) {
	x := *pih
	x[i], x[j] = x[j], x[i]
}

func (pih *partMergeIterHeap) Push(x interface{}) {
	*pih = append(*pih, x.(*partMergeIter))
}

func (pih *partMergeIterHeap) Pop() interface{} {
	a := *pih
	v := a[len(a)-1]
	*pih = a[:len(a)-1]
	return v
}

func generateColumnValuesDecoder() *encoding.BytesBlockDecoder {
	v := columnValuesDecoderPool.Get()
	if v == nil {
		return &encoding.BytesBlockDecoder{}
	}
	return v
}

func releaseColumnValuesDecoder(d *encoding.BytesBlockDecoder) {
	d.Reset()
	columnValuesDecoderPool.Put(d)
}

var columnValuesDecoderPool = pool.Register[*encoding.BytesBlockDecoder]("trace-columnValuesDecoder")
