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

package trace

import (
	"errors"
	"math"
	"time"

	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/pkg/watcher"
)

func (tst *tsTable) flusherLoop(flushCh chan *flusherIntroduction, mergeCh chan *mergerIntroduction, introducerWatcher, flusherWatcher watcher.Channel, epoch uint64) {
	defer tst.loopCloser.Done()
	epochWatcher := introducerWatcher.Add(epoch, tst.loopCloser.CloseNotify())
	if epochWatcher == nil {
		return
	}
	var flusherWatchers watcher.Epochs

	for {
		select {
		case <-tst.loopCloser.CloseNotify():
			return
		case e := <-flusherWatcher:
			flusherWatchers.Add(e)
		case <-epochWatcher.Watch():
			// select picks at random among ready cases: once the table is closing, do not start another flush,
			// whose memory parts a flush abandoned at close may have already written to disk.
			if tst.flusherClosing() {
				return
			}
			if func() bool {
				tst.incTotalFlushLoopStarted(1)
				start := time.Now()
				defer func() {
					tst.incTotalFlushLoopFinished(1)
					tst.incTotalFlushLatency(time.Since(start).Seconds())
				}()
				curSnapshot := tst.currentSnapshot()
				var ok bool
				var merged bool
				curSnapshot, flusherWatchers, ok, merged = tst.pauseFlusherToPileupMemPartsWithMerge(curSnapshot, flusherWatcher, flusherWatchers, epoch, mergeCh)
				if curSnapshot != nil {
					defer curSnapshot.decRef()
					if !ok {
						return false
					}
					if !merged {
						tst.flush(curSnapshot, flushCh)
					}
					flusherWatchers.Notify(math.MaxUint64)
					flusherWatchers = nil
					epoch = curSnapshot.epoch
					if tst.currentEpoch() != epoch {
						tst.incTotalFlushLoopProgress(1)
						return false
					}
				}
				epochWatcher = introducerWatcher.Add(epoch, tst.loopCloser.CloseNotify())
				return epochWatcher == nil
			}() {
				return
			}
		}
	}
}

func (tst *tsTable) pauseFlusherToPileupMemPartsWithMerge(
	curSnapshot *snapshot, flusherWatcher watcher.Channel, flusherWatchers watcher.Epochs,
	epoch uint64, mergeCh chan *mergerIntroduction,
) (*snapshot, watcher.Epochs, bool, bool) {
	if tst.option.flushTimeout < 1 {
		return curSnapshot, flusherWatchers, true, false
	}
	if curSnapshot != nil {
		flusherWatchers = tst.pauseFlusherToPileupMemParts(epoch, flusherWatcher, flusherWatchers)
		curSnapshot.decRef()
		curSnapshot = nil
	}
	tst.RLock()
	if tst.snapshot != nil && tst.snapshot.epoch > epoch {
		curSnapshot = tst.snapshot
		curSnapshot.incRef()
	}
	tst.RUnlock()
	if curSnapshot == nil {
		return nil, flusherWatchers, false, false
	}
	merged, err := tst.mergeMemParts(curSnapshot, mergeCh)
	if err != nil {
		tst.l.Logger.Warn().Err(err).Msgf("cannot merge snapshot: %d", curSnapshot.epoch)
		tst.incTotalFlushLoopErr(1)
		return curSnapshot, flusherWatchers, false, false
	}
	return curSnapshot, flusherWatchers, true, merged
}

// pauseFlusherToPileupMemParts takes a pause to wait for in-memory parts to pile up.
// If there is no in-memory part, we can skip the pause.
// When a merging is finished, we can skip the pause.
func (tst *tsTable) pauseFlusherToPileupMemParts(epoch uint64, flushWatcher watcher.Channel, flusherWatchers watcher.Epochs) watcher.Epochs {
	curSnapshot := tst.currentSnapshot()
	if curSnapshot == nil {
		return flusherWatchers
	}
	curSnapshot.decRef()
	flusherWatchers.Notify(epoch)
	select {
	case <-tst.loopCloser.CloseNotify():
	case <-time.After(tst.option.flushTimeout):
		tst.incTotalFlushPauseCompleted(1)
	case e := <-flushWatcher:
		flusherWatchers.Add(e)
		flusherWatchers.Notify(epoch)
		tst.incTotalFlushPauseBreak(1)
	}
	return flusherWatchers
}

func (tst *tsTable) mergeMemParts(snp *snapshot, mergeCh chan *mergerIntroduction) (bool, error) {
	var merged bool
	var currentSegmentID int64
	var memParts []*partWrapper
	mergedIDs := make(map[uint64]struct{})

	// Helper function to merge current segment's parts
	mergeCurrentSegment := func() (bool, error) {
		if len(memParts) < 2 {
			return false, nil
		}

		// Create a copy of mergedIDs for this merge operation
		currentMergedIDs := make(map[uint64]struct{}, len(mergedIDs))
		for id := range mergedIDs {
			currentMergedIDs[id] = struct{}{}
		}

		// merge memory must not be closed by the tsTable.close
		closeCh := make(chan struct{})
		newPart, err := tst.mergePartsThenSendIntroduction(snapshotCreatorMergedFlusher, memParts,
			currentMergedIDs, mergeCh, closeCh, mergeTypeMem, "", nil)
		close(closeCh)
		if err != nil {
			if errors.Is(err, errClosed) {
				return true, nil
			}
			return false, err
		}
		return newPart != nil, nil
	}

	// Process parts grouped by segmentID
	for i := range snp.parts {
		if snp.parts[i].mp == nil {
			continue
		}

		segID := snp.parts[i].mp.segmentID

		// If this is a new segment, merge the previous segment first
		if currentSegmentID != 0 && currentSegmentID != segID {
			m, err := mergeCurrentSegment()
			if err != nil {
				return false, err
			}
			if m {
				merged = true
			}

			// Reset for next segment
			memParts = memParts[:0]
			for id := range mergedIDs {
				delete(mergedIDs, id)
			}
		}

		// Add part to current segment
		currentSegmentID = segID
		memParts = append(memParts, snp.parts[i])
		mergedIDs[snp.parts[i].ID()] = struct{}{}
	}

	// Merge the last segment if it has parts
	if len(memParts) >= 2 {
		m, err := mergeCurrentSegment()
		if err != nil {
			return false, err
		}
		if m {
			merged = true
		}
	}

	return merged, nil
}

func (tst *tsTable) flush(snapshot *snapshot, flushCh chan *flusherIntroduction) {
	ind := generateFlusherIntroduction()
	defer releaseFlusherIntroduction(ind)
	start := time.Now()
	partsCount := 0
	partIDMap := make(map[uint64]struct{})
	for _, pw := range snapshot.parts {
		if pw.mp == nil || pw.mp.partMetadata.TotalCount < 1 {
			continue
		}
		// A flush of a closing table is never introduced: stop early instead of making shutdown wait for it.
		if tst.flusherClosing() {
			tst.discardFlushed(ind, partIDMap)
			return
		}
		partsCount++
		partPath := partPath(tst.root, pw.ID())
		pw.mp.mustFlush(tst.fileSystem, partPath)
		newPW := newPartWrapper(nil, mustOpenFilePart(pw.ID(), tst.root, tst.fileSystem))
		newPW.p.partMetadata.ID = pw.ID()
		newPW.p.seriesDocsReceipt = pw.p.seriesDocsReceipt
		ind.flushed[newPW.ID()] = newPW
		partIDMap[newPW.ID()] = struct{}{}
	}
	if len(ind.flushed) < 1 {
		return
	}
	allSidx := tst.getAllSidx()
	for name, sidxInstance := range allSidx {
		if l := tst.l.Debug(); l.Enabled() {
			tst.l.Debug().
				Str("sidx_name", name).
				Msg("flushing sidx")
		}
		sidxFlusherIntroduced, err := sidxInstance.Flush(tst.loopCloser.CloseNotify(), partIDMap)
		if err != nil {
			if !errors.Is(err, sidx.ErrFlushInterrupted) {
				tst.l.Warn().Err(err).Str("sidx", name).Msg("sidx flush failed")
			}
			for _, sidxIntro := range ind.sidxFlusherIntroduced {
				sidxIntro.ReleaseFlushedParts()
				sidxIntro.Release()
			}
			for partID := range partIDMap {
				for sidxName := range ind.sidxFlusherIntroduced {
					tst.removeSidxPartOnFailure(sidxName, partID)
				}
				tst.removeSidxPartOnFailure(name, partID)
			}
			for _, pw := range ind.flushed {
				tst.removeTracePartOnFailure(pw)
			}
			return
		}
		ind.sidxFlusherIntroduced[name] = sidxFlusherIntroduced
	}
	if len(ind.sidxFlusherIntroduced) > 0 {
		defer func() {
			for _, sidxFlusherIntroduced := range ind.sidxFlusherIntroduced {
				sidxFlusherIntroduced.Release()
			}
		}()
	}
	end := time.Now()
	tst.incTotalFlushed(1)
	tst.incTotalFlushedMemParts(partsCount)
	tst.incTotalFlushLatency(end.Sub(start).Seconds())
	ind.applied = make(chan struct{})
	select {
	case flushCh <- ind:
	case <-tst.loopCloser.CloseNotify():
		// The flushed parts will not be introduced: remove them and their sidx parts, or their directories stay
		// behind while the memory parts they came from remain in the snapshot.
		tst.discardFlushed(ind, partIDMap)
		return
	}
	<-ind.applied
	tst.incTotalFlushIntroLatency(time.Since(end).Seconds())
}

func (tst *tsTable) persistSnapshot(snapshot *snapshot) {
	var partNames []string
	for i := range snapshot.parts {
		partNames = append(partNames, partName(snapshot.parts[i].ID()))
	}
	tst.mustWriteSnapshot(snapshot.epoch, partNames)
	tst.gc.registerSnapshot(snapshot)
}

// flusherClosing reports whether the table's loops are closing.
func (tst *tsTable) flusherClosing() bool {
	select {
	case <-tst.loopCloser.CloseNotify():
		return true
	default:
		return false
	}
}

// discardFlushed removes the trace and sidx parts a flush wrote when the flush will not be introduced.
func (tst *tsTable) discardFlushed(ind *flusherIntroduction, partIDs map[uint64]struct{}) {
	for name, sidxIntro := range ind.sidxFlusherIntroduced {
		sidxIntro.ReleaseFlushedParts()
		for partID := range partIDs {
			tst.removeSidxPartOnFailure(name, partID)
		}
	}
	for _, pw := range ind.flushed {
		tst.removeTracePartOnFailure(pw)
	}
}
