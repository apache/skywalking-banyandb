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
	"io"
	"time"

	"github.com/apache/skywalking-banyandb/pkg/encoding"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
)

var (
	errNoPartToMerge = fmt.Errorf("no part to merge")
	errClosed        = fmt.Errorf("the merger is closed")
	errMergePanicked = fmt.Errorf("the merge panicked")
)

// Merge implements Merger interface.
func (s *sidx) Merge(closeCh <-chan struct{}, partIDtoMerge map[uint64]struct{}, newPartID uint64, keep func([]byte) bool) (*MergerIntroduction, error) {
	// Get current snapshot
	snap := s.currentSnapshot()
	if snap == nil {
		return nil, nil
	}
	defer snap.decRef()

	// Select parts to merge (all active non-memory parts)
	var partsToMerge []*partWrapper
	for _, pw := range snap.parts {
		if _, ok := partIDtoMerge[pw.ID()]; ok {
			partsToMerge = append(partsToMerge, pw)
		}
	}
	if len(partsToMerge) == 0 {
		return nil, nil
	}
	if d := s.l.Debug(); d.Enabled() {
		if len(partsToMerge) != len(partIDtoMerge) {
			d.Int("parts_to_merge_count", len(partsToMerge)).
				Int("part_ids_to_merge_count", len(partIDtoMerge)).
				Str("root", s.root).
				Msg("parts to merge count does not match part ids to merge count")
		}
	}

	// Create new merged part
	s.rec.mergeBegan()
	mergeStart := time.Now()
	// Deferred so that a merge that panics is still counted as ended. It does not recover: the panic goes on.
	mergeErr := errMergePanicked
	var prunedRows uint64
	defer func() {
		s.rec.mergeEnded(mergeErr, prunedRows, time.Since(mergeStart))
	}()
	newPart, err := s.mergeParts(s.fileSystem, closeCh, partsToMerge, newPartID, s.root, keep)
	if err != nil {
		mergeErr = err
		return nil, err
	}

	// Create merge introduction
	mergeIntro := generateMergerIntroduction()

	// Mark parts for merging
	for _, pw := range partsToMerge {
		mergeIntro.merged[pw.ID()] = struct{}{}
	}

	mergeIntro.newPart = newPart
	// The keep predicate is the only step of a merge that removes rows.
	var inputRows uint64
	for _, pw := range partsToMerge {
		inputRows += pw.p.partMetadata.TotalCount
	}
	if outputRows := newPart.p.partMetadata.TotalCount; inputRows > outputRows {
		mergeIntro.prunedRows = inputRows - outputRows
	}
	mergeErr, prunedRows = nil, mergeIntro.prunedRows
	return mergeIntro, nil
}

func (s *sidx) mergeParts(fileSystem fs.FileSystem, closeCh <-chan struct{}, parts []*partWrapper, partID uint64, root string,
	keep func([]byte) bool,
) (*partWrapper, error) {
	if len(parts) == 0 {
		return nil, errNoPartToMerge
	}
	dstPath := partPath(root, partID)
	conflictTags := collectConflictTags(parts)
	var totalSize int64
	pii := make([]*partMergeIter, 0, len(parts))
	for i := range parts {
		pmi := generatePartMergeIter()
		pmi.mustInitFromPart(parts[i].p)
		pii = append(pii, pmi)
		totalSize += int64(parts[i].p.partMetadata.CompressedSizeBytes)
	}
	shouldCache := s.pm.ShouldCache(totalSize)
	br := generateBlockReader()
	br.init(pii)
	bw := generateBlockWriter()
	outputPublished := false
	bw.mustInitForFilePart(fileSystem, dstPath, shouldCache)
	// Remove the partially-written output on any failure or panic so failed merges never leak part directories.
	defer func() {
		if outputPublished {
			return
		}
		if panicVal := recover(); panicVal != nil {
			fileSystem.MustRMAll(dstPath)
			panic(panicVal)
		}
		fileSystem.MustRMAll(dstPath)
	}()

	pm, err := mergeBlocks(closeCh, bw, br, conflictTags, keep)
	if err != nil {
		// Only a successful merge reaches Flush, which closes the output writers.
		bw.writers.MustClose()
	}
	releaseBlockWriter(bw)
	releaseBlockReader(br)
	for i := range pii {
		releasePartMergeIter(pii[i])
	}
	if err != nil {
		return nil, err
	}
	// A merged envelope is trustworthy only when every input supplies both bounds.
	// Aggregating known inputs while silently ignoring a legacy unknown part could make
	// the resulting metadata prove a disjoint or fully-covered range incorrectly.
	var minVal, maxVal int64
	hasTimestampEnvelope := len(parts) > 0
	for i := range parts {
		partMetadata := parts[i].p.partMetadata
		if partMetadata == nil || partMetadata.MinTimestamp == nil || partMetadata.MaxTimestamp == nil {
			hasTimestampEnvelope = false
			break
		}
		if i == 0 || *partMetadata.MinTimestamp < minVal {
			minVal = *partMetadata.MinTimestamp
		}
		if i == 0 || *partMetadata.MaxTimestamp > maxVal {
			maxVal = *partMetadata.MaxTimestamp
		}
	}
	if hasTimestampEnvelope {
		pm.MinTimestamp = &minVal
		pm.MaxTimestamp = &maxVal
	}
	pm.mustWriteMetadata(fileSystem, dstPath)
	// No SyncPath: mustWriteMetadata goes through MustFlushAtomic which
	// already fsyncs the parent directory after rename.
	p := mustOpenPart(partID, dstPath, fileSystem)
	outputPublished = true

	return newPartWrapper(nil, p), nil
}

func mergeBlocks(closeCh <-chan struct{}, bw *blockWriter, br *blockReader, conflictTags map[string]struct{}, keep func([]byte) bool) (*partMetadata, error) {
	pendingBlockIsEmpty := true
	pendingBlock := generateBlockPointer()
	defer releaseBlockPointer(pendingBlock)
	var tmpBlock *blockPointer
	var decoder *encoding.BytesBlockDecoder
	getDecoder := func() *encoding.BytesBlockDecoder {
		if decoder == nil {
			decoder = generateTagValuesDecoder()
		}
		return decoder
	}
	releaseDecoder := func() {
		if decoder != nil {
			releaseTagValuesDecoder(decoder)
			decoder = nil
		}
	}
	defer releaseDecoder()
	loadAndRename := func() bool {
		br.loadBlockDataForMerge(getDecoder())
		dropBinaryTags(&br.block.block)
		renameConflictTags(&br.block.block, conflictTags)
		if keep != nil {
			filterBlockPointer(br.block, keep)
		}
		return len(br.block.userKeys) > 0
	}
	writeBlock := func(bp *blockPointer) {
		if len(bp.userKeys) == 0 {
			return
		}
		bw.mustWriteBlock(bp.bm.seriesID, &bp.block)
	}
	for br.nextBlockMetadata() {
		select {
		case <-closeCh:
			return nil, errClosed
		default:
		}
		b := br.block

		if pendingBlockIsEmpty {
			if !loadAndRename() {
				continue
			}
			pendingBlock.copyFrom(b)
			pendingBlockIsEmpty = false
			continue
		}

		if pendingBlock.bm.seriesID != b.bm.seriesID ||
			(pendingBlock.isFull() && pendingBlock.bm.maxKey <= b.bm.minKey) ||
			pendingBlock.block.uncompressedSizeBytes() >= maxUncompressedBlockSize {
			writeBlock(pendingBlock)
			releaseDecoder()
			if !loadAndRename() {
				pendingBlock.reset()
				pendingBlockIsEmpty = true
				continue
			}
			pendingBlock.copyFrom(b)
			continue
		}

		if tmpBlock == nil {
			tmpBlock = generateBlockPointer()
			defer releaseBlockPointer(tmpBlock)
		}
		tmpBlock.reset()
		tmpBlock.bm.seriesID = b.bm.seriesID
		if !loadAndRename() {
			continue
		}
		mergeTwoBlocks(tmpBlock, pendingBlock, b)
		if len(tmpBlock.userKeys) <= maxBlockLength && tmpBlock.block.uncompressedSizeBytes() <= maxUncompressedBlockSize {
			if len(tmpBlock.userKeys) == 0 {
				pendingBlockIsEmpty = true
			}
			pendingBlock, tmpBlock = tmpBlock, pendingBlock
			continue
		}
		writeBlock(tmpBlock)
		releaseDecoder()
		pendingBlock.reset()
		tmpBlock.reset()
		pendingBlockIsEmpty = true
	}
	if err := br.error(); err != nil {
		return nil, fmt.Errorf("cannot read block to merge: %w", err)
	}
	if !pendingBlockIsEmpty {
		writeBlock(pendingBlock)
	}
	releaseDecoder()
	var result partMetadata
	bw.Flush(&result)
	return &result, nil
}

// filterBlockPointer rewrites bp in place to retain only the elements for which
// keep(data) returns true. userKeys, data, and every tag column stay row-aligned
// after the compaction; block metadata is updated via updateMetadata.
func filterBlockPointer(bp *blockPointer, keep func([]byte) bool) {
	n := len(bp.userKeys)
	if n == 0 {
		return
	}
	var filtered *blockPointer
	retainedStart := 0
	for rowIdx := range n {
		if keep(bp.data[rowIdx]) {
			continue
		}
		if filtered == nil {
			filtered = generateBlockPointer()
			filtered.bm.copyFrom(&bp.bm)
		}
		bp.idx = retainedStart
		filtered.append(bp, rowIdx)
		retainedStart = rowIdx + 1
	}
	if filtered == nil {
		return
	}
	bp.idx = retainedStart
	filtered.append(bp, n)
	filtered.bm.count = uint64(len(filtered.userKeys))
	filtered.updateMetadata()
	*bp, *filtered = *filtered, *bp
	releaseBlockPointer(filtered)
}

func collectConflictTags(parts []*partWrapper) map[string]struct{} {
	tagTypes := make(map[string]map[pbv1.ValueType]struct{})
	for _, pw := range parts {
		p := pw.p
		for tt := range p.tagMetadata {
			t := tt
			var vt pbv1.ValueType
			if hasTypeSuffix(tt) {
				t = decodeTypedTag(tt)
				vt = valueType(tt)
			} else {
				var readErr error
				vt, readErr = readFirstTagValueType(p.tagMetadata[tt])
				if readErr != nil {
					continue
				}
			}
			if tagTypes[t] == nil {
				tagTypes[t] = make(map[pbv1.ValueType]struct{})
			}
			tagTypes[t][vt] = struct{}{}
		}
	}
	var result map[string]struct{}
	for tag, types := range tagTypes {
		if len(types) > 1 {
			if result == nil {
				result = make(map[string]struct{})
			}
			result[tag] = struct{}{}
		}
	}
	return result
}

func readFirstTagValueType(tmReader fs.Reader) (pbv1.ValueType, error) {
	sr := tmReader.SequentialRead()
	defer fs.MustClose(sr)
	buf := make([]byte, 512)
	n, readErr := io.ReadFull(sr, buf)
	if readErr != nil && n == 0 {
		return pbv1.ValueTypeUnknown, fmt.Errorf("cannot read tag metadata: %w", readErr)
	}
	tm := generateTagMetadata()
	defer releaseTagMetadata(tm)
	if unmarshalErr := tm.unmarshal(buf[:n]); unmarshalErr != nil {
		return pbv1.ValueTypeUnknown, fmt.Errorf("cannot unmarshal tag metadata: %w", unmarshalErr)
	}
	return tm.valueType, nil
}

// dropBinaryTags removes binary-typed tag columns from a block being merged. Binary tags are kept
// only in the owner's core storage (trace is the only production user of sidx): they are never
// filtered on nor read back from a secondary index, so the columns that legacy parts still carry
// are dropped as merges rewrite those parts. Every row is kept.
func dropBinaryTags(b *block) {
	for name, td := range b.tags {
		if td.valueType != pbv1.ValueTypeBinaryData {
			continue
		}
		delete(b.tags, name)
		releaseTagData(td)
	}
}

func renameConflictTags(b *block, conflictTags map[string]struct{}) {
	if len(conflictTags) == 0 {
		return
	}
	for t := range conflictTags {
		td, exists := b.tags[t]
		if !exists {
			continue
		}
		typedName := encodeTypedTag(t, td.valueType)
		td.name = typedName
		b.tags[typedName] = td
		delete(b.tags, t)
	}
}

func mergeTwoBlocks(target, left, right *blockPointer) {
	appendIfEmpty := func(ib1, ib2 *blockPointer) bool {
		if ib1.idx >= len(ib1.userKeys) {
			target.appendAll(ib2)
			return true
		}
		return false
	}

	defer target.updateMetadata()

	if left.bm.maxKey < right.bm.minKey {
		target.appendAll(left)
		target.appendAll(right)
		return
	}
	if right.bm.maxKey < left.bm.minKey {
		target.appendAll(right)
		target.appendAll(left)
		return
	}
	if appendIfEmpty(left, right) || appendIfEmpty(right, left) {
		return
	}

	for {
		i := left.idx
		uk2 := right.userKeys[right.idx]
		for i < len(left.userKeys) && left.userKeys[i] <= uk2 {
			i++
		}
		target.append(left, i)
		left.idx = i
		if appendIfEmpty(left, right) {
			return
		}
		left, right = right, left
	}
}
