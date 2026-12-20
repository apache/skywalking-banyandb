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
	"fmt"
	"time"

	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	snapshotpkg "github.com/apache/skywalking-banyandb/banyand/internal/snapshot"
	"github.com/apache/skywalking-banyandb/pkg/pool"
	"github.com/apache/skywalking-banyandb/pkg/watcher"
)

type introduction struct {
	part             *partWrapper
	applied          chan struct{}
	sidxReqsMap      map[string]*sidx.MemPart
	sidxFilePartsMap map[string]string
}

func (i *introduction) reset() {
	i.part = nil
	i.applied = nil
	i.sidxReqsMap = nil
	i.sidxFilePartsMap = nil
}

var introductionPool = pool.Register[*introduction]("trace-introduction")

func generateIntroduction() *introduction {
	v := introductionPool.Get()
	if v == nil {
		return &introduction{
			sidxReqsMap: make(map[string]*sidx.MemPart),
		}
	}
	intro := v
	intro.reset()
	return intro
}

func releaseIntroduction(i *introduction) {
	introductionPool.Put(i)
}

type flusherIntroduction struct {
	flushed               map[uint64]*partWrapper
	sidxFlusherIntroduced map[string]*sidx.FlusherIntroduction
	applied               chan struct{}
}

func (i *flusherIntroduction) reset() {
	for k := range i.flushed {
		delete(i.flushed, k)
	}
	for k := range i.sidxFlusherIntroduced {
		delete(i.sidxFlusherIntroduced, k)
	}
	i.applied = nil
}

var flusherIntroductionPool = pool.Register[*flusherIntroduction]("trace-flusher-introduction")

func generateFlusherIntroduction() *flusherIntroduction {
	v := flusherIntroductionPool.Get()
	if v == nil {
		return &flusherIntroduction{
			flushed:               make(map[uint64]*partWrapper),
			sidxFlusherIntroduced: make(map[string]*sidx.FlusherIntroduction),
		}
	}
	fi := v
	fi.reset()
	return fi
}

func releaseFlusherIntroduction(i *flusherIntroduction) {
	flusherIntroductionPool.Put(i)
}

type mergerIntroduction struct {
	merged               map[uint64]struct{}
	newPart              *partWrapper
	sidxMergerIntroduced map[string]*sidx.MergerIntroduction
	guard                *traceFragmentGuardSession
	resultErr            error
	applied              chan struct{}
	guardRevalidation    traceFragmentGuardRevalidation
	creator              snapshotCreator
	guardRevalidated     bool
	guardRejected        bool
}

func (i *mergerIntroduction) reset() {
	i.merged = nil
	i.sidxMergerIntroduced = nil
	i.newPart = nil
	i.guard = nil
	i.guardRevalidation = traceFragmentGuardRevalidation{}
	i.resultErr = nil
	i.applied = nil
	i.creator = 0
	i.guardRevalidated = false
	i.guardRejected = false
}

var mergerIntroductionPool = pool.Register[*mergerIntroduction]("trace-merger-introduction")

func generateMergerIntroduction() *mergerIntroduction {
	v := mergerIntroductionPool.Get()
	if v == nil {
		return &mergerIntroduction{}
	}
	mi := v
	mi.reset()
	return mi
}

func releaseMergerIntroduction(i *mergerIntroduction) {
	mergerIntroductionPool.Put(i)
}

type syncIntroduction struct {
	synced  map[uint64]struct{}
	applied chan struct{}
}

func (i *syncIntroduction) reset() {
	for k := range i.synced {
		delete(i.synced, k)
	}
	i.applied = nil
}

var syncIntroductionPool = pool.Register[*syncIntroduction]("trace-sync-introduction")

func generateSyncIntroduction() *syncIntroduction {
	v := syncIntroductionPool.Get()
	if v == nil {
		return &syncIntroduction{
			synced: make(map[uint64]struct{}),
		}
	}
	si := v
	si.reset()
	return si
}

func releaseSyncIntroduction(i *syncIntroduction) {
	syncIntroductionPool.Put(i)
}

func (tst *tsTable) introducerLoop(flushCh chan *flusherIntroduction, mergeCh chan *mergerIntroduction, watcherCh watcher.Channel, epoch uint64) {
	var introducerWatchers watcher.Epochs
	defer tst.loopCloser.Done()
	for {
		select {
		case <-tst.loopCloser.CloseNotify():
			// Drain pending introductions so senders don't block on applied.
			for {
				select {
				case next := <-tst.introductions:
					tst.introducePart(next, epoch)
					epoch++
				case next := <-flushCh:
					tst.introduceFlushed(next, epoch)
					epoch++
				case next := <-mergeCh:
					tst.introduceMerged(next, epoch)
					epoch++
				default:
					tst.gc.clean()
					return
				}
			}
		case next := <-tst.introductions:
			tst.incTotalIntroduceLoopStarted("mem")
			tst.introducePart(next, epoch)
			tst.incTotalIntroduceLoopFinished("mem")
			epoch++
		case next := <-flushCh:
			tst.incTotalIntroduceLoopStarted("flush")
			tst.introduceFlushed(next, epoch)
			tst.incTotalIntroduceLoopFinished("flush")
			tst.gc.clean()
			epoch++
		case next := <-mergeCh:
			tst.incTotalIntroduceLoopStarted("merge")
			tst.introduceMerged(next, epoch)
			tst.incTotalIntroduceLoopFinished("merge")
			tst.gc.clean()
			epoch++
		case epochWatcher := <-watcherCh:
			introducerWatchers.Add(epochWatcher)
		}
		curEpoch := tst.currentEpoch()
		introducerWatchers.Notify(curEpoch)
	}
}

func (tst *tsTable) introducerLoopWithSync(flushCh chan *flusherIntroduction, mergeCh chan *mergerIntroduction,
	syncCh chan *syncIntroduction, watcherCh watcher.Channel, epoch uint64,
) {
	var introducerWatchers watcher.Epochs
	defer tst.loopCloser.Done()
	for {
		select {
		case <-tst.loopCloser.CloseNotify():
			// Drain pending introductions so senders don't block on applied.
			for {
				select {
				case next := <-tst.introductions:
					tst.introducePart(next, epoch)
					epoch++
				case next := <-flushCh:
					tst.introduceFlushedForSync(next, epoch)
					epoch++
				case next := <-mergeCh:
					tst.introduceMerged(next, epoch)
					epoch++
				case next := <-syncCh:
					tst.introduceSync(next, epoch)
					epoch++
				default:
					tst.gc.clean()
					return
				}
			}
		case next := <-tst.introductions:
			tst.incTotalIntroduceLoopStarted("mem")
			tst.introducePart(next, epoch)
			tst.incTotalIntroduceLoopFinished("mem")
			epoch++
		case next := <-flushCh:
			tst.incTotalIntroduceLoopStarted("flush")
			tst.introduceFlushedForSync(next, epoch)
			tst.incTotalIntroduceLoopFinished("flush")
			tst.gc.clean()
			epoch++
		case next := <-mergeCh:
			tst.incTotalIntroduceLoopStarted("merge")
			tst.introduceMerged(next, epoch)
			tst.incTotalIntroduceLoopFinished("merge")
			tst.gc.clean()
			epoch++
		case next := <-syncCh:
			tst.incTotalIntroduceLoopStarted("sync")
			tst.introduceSync(next, epoch)
			tst.incTotalIntroduceLoopFinished("sync")
			tst.gc.clean()
			epoch++
		case epochWatcher := <-watcherCh:
			introducerWatchers.Add(epochWatcher)
		}
		curEpoch := tst.currentEpoch()
		introducerWatchers.Notify(curEpoch)
	}
}

func finalizeSnapshotTransaction(
	txn *snapshotpkg.Transaction,
	traceTransition *snapshotpkg.Transition[*snapshot],
	sidxTransitions []*snapshotpkg.Transition[*sidx.Snapshot],
) {
	txn.Rollback()
	for _, t := range sidxTransitions {
		t.Release()
	}
	if traceTransition != nil {
		traceTransition.Release()
	}
	txn.Release()
}

func (tst *tsTable) introducePart(nextIntroduction *introduction, epoch uint64) {
	// Create generic transaction
	txn := snapshotpkg.NewTransaction()
	var traceTransition *snapshotpkg.Transition[*snapshot]
	var sidxTransitions []*snapshotpkg.Transition[*sidx.Snapshot]
	defer func() {
		finalizeSnapshotTransaction(txn, traceTransition, sidxTransitions)
	}()

	// Prepare trace snapshot transition
	next := nextIntroduction.part
	tst.stampQueuedAtUnixNano(next, time.Now().UnixNano())
	if next.mp != nil {
		tst.addPendingDataCount(-int64(next.mp.partMetadata.TotalCount))
	}
	partID := next.p.partMetadata.ID

	traceTransition = snapshotpkg.NewTransition(tst, func(cur *snapshot) *snapshot {
		if cur == nil {
			cur = new(snapshot)
		}
		nextSnp := cur.copyAllTo(epoch)
		nextSnp.parts = append(nextSnp.parts, next)
		nextSnp.creator = snapshotCreatorMemPart
		return &nextSnp
	})
	snapshotpkg.AddTransition(txn, traceTransition)

	// Prepare sidx snapshot transitions
	for name, memPart := range nextIntroduction.sidxReqsMap {
		sidxInstance := tst.mustGetOrCreateSidx(name)
		prepareFunc := sidxInstance.PrepareMemPart(partID, memPart)
		sidxTransition := snapshotpkg.NewTransition(sidxInstance, prepareFunc)
		sidxTransitions = append(sidxTransitions, sidxTransition)
		snapshotpkg.AddTransition(txn, sidxTransition)
	}
	for name, sidxPartPath := range nextIntroduction.sidxFilePartsMap {
		sidxInstance := tst.mustGetOrCreateSidx(name)
		prepareFunc := sidxInstance.PrepareFilePart(partID, sidxPartPath)
		sidxTransition := snapshotpkg.NewTransition(sidxInstance, prepareFunc)
		sidxTransitions = append(sidxTransitions, sidxTransition)
		snapshotpkg.AddTransition(txn, sidxTransition)
	}

	// Persist snapshot before publishing for file-backed introductions so readers never
	// observe an unpersisted snapshot and the part survives restart.
	// memPart introductions skip persist because the flusher persists after mem→file conversion.
	if next.mp == nil {
		tst.persistSnapshot(traceTransition.Next())
	}

	tst.commitSnapshotTransaction(txn)

	if nextIntroduction.applied != nil {
		close(nextIntroduction.applied)
	}
}

func (tst *tsTable) stampQueuedAtUnixNano(part *partWrapper, queuedAtUnixNano int64) {
	if tst.getNodes == nil || part == nil || part.p == nil || part.p.partMetadata.QueuedAtUnixNano > 0 {
		return
	}
	part.p.partMetadata.QueuedAtUnixNano = queuedAtUnixNano
	if part.mp != nil {
		part.mp.partMetadata.QueuedAtUnixNano = queuedAtUnixNano
	}
}

// accountUnsampledFlushed is the arrival-based unsampled-bytes accounting for
// finalization sampling. Once this shard has been finalized at least once (cached
// generation > 0), a newly-flushed part is new unsampled data arriving into a cooled
// segment; accumulate its uncompressed span bytes so the finalize scanner can decide
// whether another round is warranted. It performs O(1) atomic loads/adds over already
// in-memory part metadata and takes no filesystem — there is NO metadata I/O on the
// hot flush path (Phase 3 acceptance).
func (tst *tsTable) accountUnsampledFlushed(flushed map[uint64]*partWrapper) {
	if tst.finalizeGenCached.Load() == 0 {
		return
	}
	var newBytes int64
	for _, pw := range flushed {
		newBytes += int64(pw.p.partMetadata.UncompressedSpanSizeBytes)
	}
	if newBytes > 0 {
		tst.unsampledBytes.Add(newBytes)
	}
}

func (tst *tsTable) introduceFlushed(nextIntroduction *flusherIntroduction, epoch uint64) {
	tst.accountUnsampledFlushed(nextIntroduction.flushed)

	// Create generic transaction
	txn := snapshotpkg.NewTransaction()
	var traceTransition *snapshotpkg.Transition[*snapshot]
	var sidxTransitions []*snapshotpkg.Transition[*sidx.Snapshot]
	defer func() {
		finalizeSnapshotTransaction(txn, traceTransition, sidxTransitions)
	}()

	// Prepare trace snapshot transition
	traceTransition = snapshotpkg.NewTransition(tst, func(cur *snapshot) *snapshot {
		if cur == nil {
			tst.l.Panic().Msg("current snapshot is nil")
		}
		nextSnp := cur.merge(epoch, nextIntroduction.flushed)
		nextSnp.creator = snapshotCreatorFlusher
		return &nextSnp
	})
	snapshotpkg.AddTransition(txn, traceTransition)

	// Prepare sidx snapshot transitions
	for name, sidxFlusherIntroduced := range nextIntroduction.sidxFlusherIntroduced {
		sidxInstance := tst.mustGetSidx(name)
		prepareFunc := sidxInstance.PrepareFlushed(sidxFlusherIntroduced)
		sidxTransition := snapshotpkg.NewTransition(sidxInstance, prepareFunc)
		sidxTransitions = append(sidxTransitions, sidxTransition)
		snapshotpkg.AddTransition(txn, sidxTransition)
	}

	tst.persistSnapshot(traceTransition.Next())
	tst.commitSnapshotTransaction(txn)

	if nextIntroduction.applied != nil {
		close(nextIntroduction.applied)
	}
}

// introduceFlushedForSync introduces the flushed trace parts for syncing.
// The snapshots are updated atomically so the syncer can always find
// the corresponding index once a flushed trace part becomes visible.
func (tst *tsTable) introduceFlushedForSync(nextIntroduction *flusherIntroduction, epoch uint64) {
	// No unsampled-bytes accounting here: on the sync path these parts are handed off
	// to other nodes rather than retained locally for finalization, so counting them
	// would inflate the counter and trigger no-op finalize rounds (finding #9).

	// Create generic transaction
	txn := snapshotpkg.NewTransaction()
	var traceTransition *snapshotpkg.Transition[*snapshot]
	var sidxTransitions []*snapshotpkg.Transition[*sidx.Snapshot]
	defer func() {
		finalizeSnapshotTransaction(txn, traceTransition, sidxTransitions)
	}()

	// Prepare sidx snapshot transitions first for visibility ordering
	for name, sidxFlusherIntroduced := range nextIntroduction.sidxFlusherIntroduced {
		sidxInstance := tst.mustGetSidx(name)
		prepareFunc := sidxInstance.PrepareFlushed(sidxFlusherIntroduced)
		sidxTransition := snapshotpkg.NewTransition(sidxInstance, prepareFunc)
		sidxTransitions = append(sidxTransitions, sidxTransition)
		snapshotpkg.AddTransition(txn, sidxTransition)
	}

	// Prepare trace snapshot transition
	traceTransition = snapshotpkg.NewTransition(tst, func(cur *snapshot) *snapshot {
		if cur == nil {
			tst.l.Panic().Msg("current snapshot is nil")
		}
		nextSnp := cur.merge(epoch, nextIntroduction.flushed)
		nextSnp.creator = snapshotCreatorFlusher
		return &nextSnp
	})
	snapshotpkg.AddTransition(txn, traceTransition)

	tst.persistSnapshot(traceTransition.Next())
	tst.commitSnapshotTransaction(txn)

	if nextIntroduction.applied != nil {
		close(nextIntroduction.applied)
	}
}

func (tst *tsTable) introduceMerged(nextIntroduction *mergerIntroduction, epoch uint64) {
	if nextIntroduction.guard != nil {
		revalidation := &nextIntroduction.guardRevalidation
		switch {
		case !nextIntroduction.guardRevalidated || !revalidation.Publish:
			if revalidation.Reason == "" {
				revalidation.Reason = traceFragmentGuardReasonPublicationFenceMissing
			}
		case !nextIntroduction.guard.ownershipUnchanged(tst):
			revalidation.Publish = false
			revalidation.Reason = traceFragmentGuardReasonOwnershipChanged
		default:
			currentSnapshot := tst.currentSnapshot()
			if currentSnapshot == nil {
				revalidation.Publish = false
				revalidation.Reason = traceFragmentGuardReasonCatalogIncomplete
			} else {
				currentEpoch := currentSnapshot.epoch
				currentSnapshot.decRef()
				if currentEpoch != revalidation.CurrentEpoch {
					revalidation.Publish = false
					revalidation.CurrentEpoch = currentEpoch
					revalidation.Reason = traceFragmentGuardReasonSnapshotChanged
				}
			}
		}
		if !revalidation.Publish {
			nextIntroduction.guardRejected = true
			nextIntroduction.resultErr = fmt.Errorf("trace fragment guard rejected publication: %s", revalidation.Reason)
			if nextIntroduction.applied != nil {
				close(nextIntroduction.applied)
			}
			return
		}
	}
	// Create generic transaction
	txn := snapshotpkg.NewTransaction()
	var traceTransition *snapshotpkg.Transition[*snapshot]
	var sidxTransitions []*snapshotpkg.Transition[*sidx.Snapshot]
	var sidxMergeIntros []*sidx.MergerIntroduction
	defer func() {
		finalizeSnapshotTransaction(txn, traceTransition, sidxTransitions)
	}()

	// Prepare trace snapshot transition
	traceTransition = snapshotpkg.NewTransition(tst, func(cur *snapshot) *snapshot {
		if cur == nil {
			tst.l.Panic().Msg("current snapshot is nil")
		}
		nextSnp := cur.remove(epoch, nextIntroduction.merged)
		nextSnp.parts = append(nextSnp.parts, nextIntroduction.newPart)
		nextSnp.creator = nextIntroduction.creator
		return &nextSnp
	})
	snapshotpkg.AddTransition(txn, traceTransition)

	// Prepare sidx snapshot transitions
	for name, sidxMergerIntroduced := range nextIntroduction.sidxMergerIntroduced {
		sidxInstance := tst.mustGetSidx(name)
		prepareFunc := sidxInstance.PrepareMerged(sidxMergerIntroduced)
		sidxTransition := snapshotpkg.NewTransition(sidxInstance, prepareFunc)
		sidxTransitions = append(sidxTransitions, sidxTransition)
		sidxMergeIntros = append(sidxMergeIntros, sidxMergerIntroduced)
		snapshotpkg.AddTransition(txn, sidxTransition)
	}

	tst.persistSnapshot(traceTransition.Next())
	tst.commitSnapshotTransaction(txn)
	traceTransition.Current().markRemoved(nextIntroduction.merged)
	for i, sidxTransition := range sidxTransitions {
		sidxMergeIntros[i].MarkRemoved(sidxTransition.Current())
	}

	if nextIntroduction.applied != nil {
		close(nextIntroduction.applied)
	}
}

func (tst *tsTable) introduceSync(nextIntroduction *syncIntroduction, epoch uint64) {
	synced := nextIntroduction.synced

	// Create generic transaction
	txn := snapshotpkg.NewTransaction()
	var traceTransition *snapshotpkg.Transition[*snapshot]
	var sidxTransitions []*snapshotpkg.Transition[*sidx.Snapshot]
	defer func() {
		finalizeSnapshotTransaction(txn, traceTransition, sidxTransitions)
	}()

	// Prepare sidx snapshot transitions
	allSidx := tst.getAllSidx()
	for _, sidxInstance := range allSidx {
		prepareFunc := sidxInstance.PrepareSynced(synced)
		sidxTransition := snapshotpkg.NewTransition(sidxInstance, prepareFunc)
		sidxTransitions = append(sidxTransitions, sidxTransition)
		snapshotpkg.AddTransition(txn, sidxTransition)
	}

	// Prepare trace snapshot transition
	traceTransition = snapshotpkg.NewTransition(tst, func(cur *snapshot) *snapshot {
		if cur == nil {
			tst.l.Panic().Msg("current snapshot is nil")
		}
		nextSnp := cur.remove(epoch, synced)
		nextSnp.creator = snapshotCreatorSyncer
		return &nextSnp
	})
	snapshotpkg.AddTransition(txn, traceTransition)

	tst.persistSnapshot(traceTransition.Next())
	tst.commitSnapshotTransaction(txn)
	traceTransition.Current().markRemoved(synced)
	for _, sidxTransition := range sidxTransitions {
		sidxTransition.Current().MarkRemoved(synced)
	}

	if nextIntroduction.applied != nil {
		close(nextIntroduction.applied)
	}
}

// CurrentSnapshot returns the current snapshot with incremented reference count.
// Implements snapshot.Manager[*snapshot] interface.
func (tst *tsTable) CurrentSnapshot() *snapshot {
	tst.RLock()
	defer tst.RUnlock()
	if tst.snapshot == nil {
		return nil
	}
	tst.snapshot.IncRef()
	return tst.snapshot
}

// commitSnapshotTransaction publishes the core and secondary-index snapshots
// under the table-wide publication fence. Transaction commits replace several
// independently locked snapshot managers, so the fence is what makes that
// sequence atomic to two-phase trace queries.
func (tst *tsTable) commitSnapshotTransaction(txn *snapshotpkg.Transaction) {
	tst.snapshotPublicationMu.Lock()
	defer tst.snapshotPublicationMu.Unlock()
	txn.Commit()
}

// ReplaceSnapshot atomically replaces the current snapshot with next.
// Implements snapshot.Manager[*snapshot] interface.
// The old snapshot's DecRef is called automatically per the Manager contract.
func (tst *tsTable) ReplaceSnapshot(next *snapshot) {
	tst.Lock()
	defer tst.Unlock()
	if tst.snapshot != nil {
		tst.snapshot.DecRef()
	}
	tst.snapshot = next
}

func (tst *tsTable) currentEpoch() uint64 {
	s := tst.currentSnapshot()
	if s == nil {
		return 0
	}
	defer s.decRef()
	return s.epoch
}
