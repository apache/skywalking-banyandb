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

package measure

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"sync/atomic"
	"time"

	"github.com/dustin/go-humanize"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/cgroups"
	"github.com/apache/skywalking-banyandb/pkg/encoding"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/watcher"
)

var mergeMaxConcurrencyCh = make(chan struct{}, cgroups.CPUs())

func (tst *tsTable) mergeLoop(merges chan *mergerIntroduction, flusherNotifier watcher.Channel) {
	defer tst.loopCloser.Done()

	var epoch uint64

	ew := flusherNotifier.Add(0, tst.loopCloser.CloseNotify())
	if ew == nil {
		return
	}

	var pwsChunk []*partWrapper

	for {
		select {
		case <-tst.loopCloser.CloseNotify():
			return
		case <-ew.Watch():
			if func() bool {
				curSnapshot := tst.currentSnapshot()
				if curSnapshot == nil {
					return false
				}
				defer curSnapshot.decRef()
				if curSnapshot.epoch != epoch {
					select {
					case mergeMaxConcurrencyCh <- struct{}{}:
						defer func() {
							<-mergeMaxConcurrencyCh
						}()
					case <-tst.loopCloser.CloseNotify():
						return true
					}
					tst.incTotalMergeLoopStarted(1)
					defer tst.incTotalMergeLoopFinished(1)
					var err error
					if pwsChunk, err = tst.mergeSnapshot(curSnapshot, merges, pwsChunk[:0]); err != nil {
						if errors.Is(err, errClosed) {
							return true
						}
						tst.l.Logger.Warn().Err(err).Msgf("cannot merge snapshot: %d", curSnapshot.epoch)
						tst.incTotalMergeLoopErr(1)
						return false
					}
					epoch = curSnapshot.epoch
				}
				ew = flusherNotifier.Add(epoch, tst.loopCloser.CloseNotify())
				return ew == nil
			}() {
				return
			}
		}
	}
}

func (tst *tsTable) mergeSnapshot(curSnapshot *snapshot, merges chan *mergerIntroduction, dst []*partWrapper) ([]*partWrapper, error) {
	freeDiskSize := tst.freeDiskSpace(tst.root)
	var toBeMerged map[uint64]struct{}
	dst, toBeMerged = tst.getPartsToMerge(curSnapshot, freeDiskSize, dst)
	if len(dst) < 2 {
		return nil, nil
	}
	if _, err := tst.mergePartsThenSendIntroduction(snapshotCreatorMerger, dst,
		toBeMerged, merges, tst.loopCloser.CloseNotify(), "file"); err != nil {
		return dst, err
	}
	return dst, nil
}

func (tst *tsTable) mergePartsThenSendIntroduction(creator snapshotCreator, parts []*partWrapper, merged map[uint64]struct{}, merges chan *mergerIntroduction,
	closeCh <-chan struct{}, typ string,
) (*partWrapper, error) {
	reservedSpace := tst.reserveSpace(parts)
	defer releaseDiskSpace(reservedSpace)
	start := time.Now()
	newPart, err := tst.mergeParts(tst.fileSystem, closeCh, parts, atomic.AddUint64(&tst.curPartID, 1), tst.root)
	if err != nil {
		return nil, err
	}
	elapsed := time.Since(start)
	tst.incTotalMergeLatency(elapsed.Seconds(), typ)
	tst.incTotalMerged(1, typ)
	tst.incTotalMergedParts(len(parts), typ)
	if elapsed > 30*time.Second {
		var totalCount uint64
		for _, pw := range parts {
			totalCount += pw.p.partMetadata.TotalCount
		}
		tst.l.Warn().
			Uint64("beforeTotalCount", totalCount).
			Uint64("afterTotalCount", newPart.p.partMetadata.TotalCount).
			Int("beforePartCount", len(parts)).
			Dur("elapsed", elapsed).
			Msg("background merger takes too long")
	} else if snapshotCreatorMerger == creator && tst.l.Info().Enabled() && len(parts) > 2 {
		var minSize, maxSize, totalSize, totalCount uint64
		for _, pw := range parts {
			totalCount += pw.p.partMetadata.TotalCount
			totalSize += pw.p.partMetadata.CompressedSizeBytes
			if minSize == 0 || minSize > pw.p.partMetadata.CompressedSizeBytes {
				minSize = pw.p.partMetadata.CompressedSizeBytes
			}
			if maxSize < pw.p.partMetadata.CompressedSizeBytes {
				maxSize = pw.p.partMetadata.CompressedSizeBytes
			}
		}
		if totalSize > 10<<20 && minSize*uint64(len(parts)) < maxSize {
			// it's a unbalanced merge. but it's ok when the size is small.
			tst.l.Info().
				Str("beforeTotalCount", humanize.Comma(int64(totalCount))).
				Str("afterTotalCount", humanize.Comma(int64(newPart.p.partMetadata.TotalCount))).
				Int("beforePartCount", len(parts)).
				Str("minSize", humanize.IBytes(minSize)).
				Str("maxSize", humanize.IBytes(maxSize)).
				Dur("elapsedMS", elapsed).
				Msg("background merger merges unbalanced parts")
		}
	}

	mi := generateMergerIntroduction()
	defer releaseMergerIntroduction(mi)
	mi.creator = creator
	mi.newPart = newPart
	mi.merged = merged
	mi.applied = make(chan struct{})
	select {
	case merges <- mi:
	case <-tst.loopCloser.CloseNotify():
		tst.removeMeasurePartOnFailure(newPart)
		return nil, errClosed
	}
	<-mi.applied
	return newPart, nil
}

func (tst *tsTable) freeDiskSpace(path string) uint64 {
	free := tst.fileSystem.MustGetFreeSpace(path)
	reserved := atomic.LoadUint64(&reservedDiskSpace)
	if free < reserved {
		return 0
	}
	return free - reserved
}

func (tst *tsTable) tryReserveDiskSpace(n uint64) bool {
	available := tst.fileSystem.MustGetFreeSpace(tst.root)
	reserved := reserveDiskSpace(n)
	if available > reserved {
		return true
	}
	releaseDiskSpace(n)
	return false
}

func reserveDiskSpace(n uint64) uint64 {
	return atomic.AddUint64(&reservedDiskSpace, n)
}

func releaseDiskSpace(n uint64) {
	atomic.AddUint64(&reservedDiskSpace, ^(n - 1))
}

var reservedDiskSpace uint64

func (tst *tsTable) getPartsToMerge(snapshot *snapshot, freeDiskSize uint64, dst []*partWrapper) ([]*partWrapper, map[uint64]struct{}) {
	var parts []*partWrapper

	for _, pw := range snapshot.parts {
		if pw.mp != nil || pw.p.partMetadata.TotalCount < 1 {
			continue
		}
		parts = append(parts, pw)
	}

	dst = tst.option.mergePolicy.getPartsToMerge(dst, parts, freeDiskSize)
	if len(dst) == 0 {
		return nil, nil
	}

	toBeMerged := make(map[uint64]struct{})
	for _, pw := range dst {
		toBeMerged[pw.ID()] = struct{}{}
	}
	return dst, toBeMerged
}

func (tst *tsTable) reserveSpace(parts []*partWrapper) uint64 {
	var needSize uint64
	for i := range parts {
		needSize += parts[i].p.partMetadata.CompressedSizeBytes
	}
	if tst.tryReserveDiskSpace(needSize) {
		return needSize
	}
	return 0
}

var errNoPartToMerge = fmt.Errorf("no part to merge")

// removeMeasurePartOnFailure closes the part and removes its directory from disk.
// Used when a merge fails after the measure part was created so the directory is not left as trash.
func (tst *tsTable) removeMeasurePartOnFailure(pw *partWrapper) {
	if pw == nil || pw.p == nil {
		return
	}
	pathToRemove := pw.p.path
	pw.decRef()
	if err := os.RemoveAll(pathToRemove); err != nil {
		tst.l.Warn().Err(err).Str("path", pathToRemove).Msg("failed to remove unintroduced merged part")
	}
}

func (tst *tsTable) mergeParts(fileSystem fs.FileSystem, closeCh <-chan struct{}, parts []*partWrapper, partID uint64, root string) (*partWrapper, error) {
	if len(parts) == 0 {
		return nil, errNoPartToMerge
	}
	dstPath := partPath(root, partID)
	conflictColumns := collectConflictColumns(parts)
	var totalSize int64
	pii := make([]*partMergeIter, 0, len(parts))
	for i := range parts {
		pmi := generatePartMergeIter()
		pmi.mustInitFromPart(parts[i].p)
		pii = append(pii, pmi)
		totalSize += int64(parts[i].p.partMetadata.CompressedSizeBytes)
	}
	shouldCache := tst.pm.ShouldCache(totalSize)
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

	pm, mergedTagType, err := mergeBlocks(closeCh, bw, br, conflictColumns)
	if err != nil {
		// Flush closes the writers on success. A merge that stops early must close them too, or their files stay
		// open and their pooled buffers are never returned.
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
	pm.QueuedAtUnixNano = oldestQueuedAtUnixNano(parts)
	mergedTagType.mustWriteTagType(fileSystem, dstPath)
	pm.mustWriteMetadata(fileSystem, dstPath)
	// No SyncPath: mustWriteMetadata goes through WriteAtomic which already
	// fsyncs the parent directory after rename.
	p := mustOpenFilePart(partID, root, fileSystem)
	outputPublished = true
	return newPartWrapper(nil, p), nil
}

var errClosed = fmt.Errorf("the merger is closed")

func mergeBlocks(closeCh <-chan struct{}, bw *blockWriter, br *blockReader, conflictColumns map[string]map[string]struct{}) (*partMetadata, *tagType, error) {
	pendingBlockIsEmpty := true
	pendingBlock := generateBlockPointer()
	defer releaseBlockPointer(pendingBlock)
	var tmpBlock, tmpBlock2 *blockPointer
	var decoder *encoding.BytesBlockDecoder
	getDecoder := func() *encoding.BytesBlockDecoder {
		if decoder == nil {
			decoder = generateColumnValuesDecoder()
		}
		return decoder
	}
	releaseDecoder := func() {
		if decoder != nil {
			releaseColumnValuesDecoder(decoder)
			decoder = nil
		}
	}
	// An early return, such as the merger closing mid-merge, must not strand the decoder it holds.
	defer releaseDecoder()
	loadAndRename := func() {
		br.loadBlockData(getDecoder())
		renameConflictColumns(&br.block.block, conflictColumns)
	}
	// The pending block borrows cells from the decoder, so it is written before the decoder is released.
	replacePending := func() {
		mustWritePendingBlock(bw, pendingBlock)
		releaseDecoder()
		loadAndRename()
		pendingBlock.copyFrom(br.block)
	}
	for br.nextBlockMetadata() {
		select {
		case <-closeCh:
			return nil, nil, errClosed
		default:
		}
		b := br.block

		if !pendingBlockIsEmpty && pendingBlock.bm.seriesID == b.bm.seriesID && isTopNBlock(pendingBlock) && pendingBlock.exceedsBlockLimits() {
			// The blocks of a series come in the order of their first window, so b and the blocks after it can't have results
			// of the windows before b. Keep the others until all their results are joined.
			if settled, _ := slices.BinarySearch(pendingBlock.timestamps, b.bm.timestamps.min); settled > 0 {
				if tmpBlock == nil {
					tmpBlock = generateBlockPointer()
					defer releaseBlockPointer(tmpBlock)
				}
				writeTopNRows(bw, pendingBlock, settled, tmpBlock)
				tmpBlock.reset()
				tmpBlock.bm.seriesID = pendingBlock.bm.seriesID
				tmpBlock.appendAll(pendingBlock)
				tmpBlock.updateMetadata()
				tmpBlock.detachValues()
				pendingBlock, tmpBlock = tmpBlock, pendingBlock
				pendingBlockIsEmpty = len(pendingBlock.timestamps) == 0
				releaseDecoder()
			}
		}

		if pendingBlockIsEmpty {
			loadAndRename()
			pendingBlock.copyFrom(b)
			pendingBlockIsEmpty = false
			continue
		}

		order := orderOfSeparateBlocks(pendingBlock, b)
		if order == pendingBlockFirst {
			replacePending()
			continue
		}
		if order == nextBlockFirst {
			loadAndRename()
			bw.mustWriteBlock(b.bm.seriesID, &b.block)
			// Only the tail of a split block starts after the next block, and that tail owns its cells.
			releaseDecoder()
			continue
		}

		if tmpBlock == nil {
			tmpBlock = generateBlockPointer()
			defer releaseBlockPointer(tmpBlock)
		}
		tmpBlock.reset()
		tmpBlock.bm.seriesID = b.bm.seriesID
		loadAndRename()
		mergeTwoBlocks(tmpBlock, pendingBlock, b)
		// A TopN block is not written before the next block shows which of its windows are complete.
		if isTopNBlock(tmpBlock) || !tmpBlock.exceedsBlockLimits() {
			if len(tmpBlock.timestamps) == 0 {
				pendingBlockIsEmpty = true
			}
			pendingBlock, tmpBlock = tmpBlock, pendingBlock
			continue
		}

		if len(tmpBlock.timestamps) <= maxBlockLength {
			bw.mustWriteBlock(tmpBlock.bm.seriesID, &tmpBlock.block)
			pendingBlock.reset()
			pendingBlockIsEmpty = true
			releaseDecoder()
			continue
		}
		tmpBlock.idx = maxBlockLength
		pendingBlock.copyFrom(tmpBlock)
		l := tmpBlock.idx
		tmpBlock.idx = 0
		if tmpBlock2 == nil {
			tmpBlock2 = generateBlockPointer()
			defer releaseBlockPointer(tmpBlock2)
		}
		tmpBlock2.reset()
		tmpBlock2.append(tmpBlock, l)
		bw.mustWriteBlock(tmpBlock.bm.seriesID, &tmpBlock2.block)
		// The retained tail still borrows decoded cells. Own just those cells
		// before returning the decoder, whose next loan can overwrite them.
		pendingBlock.detachValues()
		releaseDecoder()
	}
	if err := br.error(); err != nil {
		return nil, nil, fmt.Errorf("cannot read block to merge: %w", err)
	}
	if !pendingBlockIsEmpty {
		mustWritePendingBlock(bw, pendingBlock)
	}
	releaseDecoder()
	var result partMetadata
	mergedTagType := make(tagType)
	bw.Flush(&result, &mergedTagType)
	return &result, &mergedTagType, nil
}

type separateBlocksOrder int

const (
	mergeable separateBlocksOrder = iota
	pendingBlockFirst
	nextBlockFirst
)

// orderOfSeparateBlocks reports whether next can be merged into pending, and if not, which of the two is
// written first. A column holds values of one type, so rows whose field changed its type stay in separate
// blocks. Blocks of a series are written in the order of their first timestamps.
func orderOfSeparateBlocks(pending, next *blockPointer) separateBlocksOrder {
	if pending.bm.seriesID != next.bm.seriesID ||
		(pending.isFull() && pending.bm.timestamps.max < next.bm.timestamps.min) {
		return pendingBlockFirst
	}
	if !fieldTypesConflict(pending.field.columns, next.bm.field.columnMetadata) {
		return mergeable
	}
	if next.bm.timestamps.min < pending.timestamps[0] {
		return nextBlockFirst
	}
	return pendingBlockFirst
}

// fieldTypesConflict reports whether a field is stored with different types in two blocks, which happens after
// the field, or its measure, is deleted and created again with another type.
func fieldTypesConflict(columns []column, metadata []columnMetadata) bool {
	for i := range columns {
		if i < len(metadata) && columns[i].name == metadata[i].name {
			if columns[i].valueType != metadata[i].valueType {
				return true
			}
			continue
		}
		for j := range metadata {
			if columns[i].name == metadata[j].name && columns[i].valueType != metadata[j].valueType {
				return true
			}
		}
	}
	return false
}

func mustWritePendingBlock(bw *blockWriter, b *blockPointer) {
	if !isTopNBlock(b) || !b.exceedsBlockLimits() {
		bw.mustWriteBlock(b.bm.seriesID, &b.block)
		return
	}
	scratch := generateBlockPointer()
	defer releaseBlockPointer(scratch)
	writeTopNRows(bw, b, len(b.timestamps), scratch)
}

// writeTopNRows writes the rows of b before end, in blocks that keep the limits, and moves b.idx behind them.
func writeTopNRows(bw *blockWriter, b *blockPointer, end int, scratch *blockPointer) {
	for b.idx < end {
		size, next := uint64(0), b.idx
		for next < end && next-b.idx < maxBlockLength {
			size += b.topNRowSizeBytes(next)
			if size > maxUncompressedBlockSize && next > b.idx {
				break
			}
			next++
		}
		scratch.reset()
		scratch.append(b, next)
		bw.mustWriteBlock(b.bm.seriesID, &scratch.block)
		b.idx = next
	}
}

func renameConflictColumns(b *block, conflictColumns map[string]map[string]struct{}) {
	if len(conflictColumns) == 0 {
		return
	}
	for i := range b.tagFamilies {
		columns := conflictColumns[b.tagFamilies[i].name]
		if columns == nil {
			continue
		}
		cc := b.tagFamilies[i].columns
		for j := range cc {
			if _, ok := columns[cc[j].name]; ok {
				cc[j].name = encodeTypedColumn(cc[j].name, cc[j].valueType)
			}
		}
	}
}

func collectConflictColumns(parts []*partWrapper) map[string]map[string]struct{} {
	familyColumnTypes := make(map[string]map[string]map[pbv1.ValueType]struct{})
	for _, pw := range parts {
		for cf, cc := range pw.p.tagType {
			columnTypes := familyColumnTypes[cf]
			if columnTypes == nil {
				columnTypes = make(map[string]map[pbv1.ValueType]struct{})
				familyColumnTypes[cf] = columnTypes
			}
			for name, vt := range cc {
				decoded := decodeTypedColumn(name)
				valueTypes := columnTypes[decoded]
				if valueTypes == nil {
					valueTypes = make(map[pbv1.ValueType]struct{})
					columnTypes[decoded] = valueTypes
				}
				valueTypes[vt] = struct{}{}
			}
		}
	}
	var conflictColumns map[string]map[string]struct{}
	for cf, columnTypes := range familyColumnTypes {
		for name, valueTypes := range columnTypes {
			if len(valueTypes) <= 1 {
				continue
			}
			if conflictColumns == nil {
				conflictColumns = make(map[string]map[string]struct{})
			}
			if conflictColumns[cf] == nil {
				conflictColumns[cf] = make(map[string]struct{})
			}
			conflictColumns[cf][name] = struct{}{}
		}
	}
	return conflictColumns
}

func mergeTwoBlocks(target, left, right *blockPointer) {
	appendIfEmpty := func(ib1, ib2 *blockPointer) bool {
		if ib1.idx >= len(ib1.timestamps) {
			target.appendAll(ib2)
			return true
		}
		return false
	}

	defer target.updateMetadata()

	if left.bm.timestamps.max < right.bm.timestamps.min {
		target.appendAll(left)
		target.appendAll(right)
		return
	}
	if right.bm.timestamps.max < left.bm.timestamps.min {
		target.appendAll(right)
		target.appendAll(left)
		return
	}
	if appendIfEmpty(left, right) || appendIfEmpty(right, left) {
		return
	}

	// Optimization: ensure left starts with smaller or equal timestamp to reduce unnecessary swaps
	if right.timestamps[right.idx] < left.timestamps[left.idx] {
		left, right = right, left
	}

	var isTopN bool
	var topNLimit int32
	var topNSort modelv1.Sort
	var topNFieldType databasev1.FieldType

	// Both blocks belong to one series, so one with the tags is enough: parts of older versions don't have them.
	for _, b := range []*blockPointer{left, right} {
		if !isTopNBlock(b) {
			continue
		}
		sort, limit, ft, err := parseTopNMeta(b)
		if err != nil {
			log.Error().Err(err).Msg("failed to parse TopN metadata")
			continue
		}
		isTopN = true
		topNLimit = limit
		topNSort = sort
		topNFieldType = ft
		break
	}

	for {
		i := left.idx
		ts2 := right.timestamps[right.idx]
		for i < len(left.timestamps) && left.timestamps[i] <= ts2 {
			i++
		}
		if i > left.idx && left.timestamps[i-1] == ts2 {
			if isTopN {
				target.append(left, i-1)
				left.idx = i - 1 // the rows before it are in target, with their tags
				target.mergeAndAppendTopN(left, i-1, right, right.idx, topNLimit, topNSort, topNFieldType)
			} else {
				if left.versions[i-1] >= right.versions[right.idx] {
					target.append(left, i)
				} else {
					target.append(left, i-1) // skip left
					target.append(right, right.idx+1)
				}
			}

			left.idx = i
			right.idx++ // skip right
			if appendIfEmpty(right, left) {
				return
			}
		} else {
			target.append(left, i)
			left.idx = i
		}
		if appendIfEmpty(left, right) {
			return
		}
		left, right = right, left
	}
}

func isTopNBlock(b *blockPointer) bool {
	families := b.tagFamilies
	if len(families) == 0 {
		return false
	}

	if families[0].name == TopNTagFamily {
		return true
	}

	return false
}

func (b *blockPointer) hasTopNParameters(row int) bool {
	return isTopNBlock(b) && len(b.tagFamilies[0].columns) >= 4 && len(b.tagFamilies[0].columns[3].values[row]) > 0
}

func (b *blockPointer) topNRankings(row int) []TopNRanking {
	if !b.hasTopNParameters(row) {
		return nil
	}
	return parseTopNRankings(b.tagFamilies[0].columns[3].values[row])
}

func parseTopNMeta(b *blockPointer) (modelv1.Sort, int32, databasev1.FieldType, error) {
	tf := b.tagFamilies[0]

	// A row merged from a part of an older version has no tags. The others all have the same ones.
	row := b.idx
	for row < len(b.timestamps) && !b.hasTopNParameters(row) {
		row++
	}
	if row >= len(b.timestamps) {
		return modelv1.Sort_SORT_UNSPECIFIED, 0, databasev1.FieldType_FIELD_TYPE_UNSPECIFIED, errors.New("no row has the topN parameters")
	}

	sortVal := mustDecodeTagValue(tf.columns[1].valueType, tf.columns[1].values[row])

	paramsVal := mustDecodeTagValue(tf.columns[3].valueType, tf.columns[3].values[row])
	paramStr := paramsVal.GetStr().Value
	params, err := ParseTopNParameters(paramStr)
	if err != nil {
		return modelv1.Sort_SORT_UNSPECIFIED, 0, databasev1.FieldType_FIELD_TYPE_UNSPECIFIED, fmt.Errorf("failed to parse topN parameters : %w", err)
	}

	return modelv1.Sort(sortVal.GetInt().Value), int32(params.Limit), params.FieldType, nil
}
