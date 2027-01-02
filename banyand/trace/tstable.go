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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/pool"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
	"github.com/apache/skywalking-banyandb/pkg/watcher"
)

const (
	snapshotSuffix = ".snp"
	sidxDirName    = "sidx"
)

//nolint:govet // Field grouping preserves synchronization and hot-path cache-line separation.
type tsTable struct {
	fileSystem    fs.FileSystem
	pm            protector.Memory
	inFlight      map[uint64]struct{}
	handoffCtrl   *handoffController
	metrics       *metrics
	snapshot      *snapshot
	loopCloser    *run.Closer
	getNodes      func() []string
	l             *logger.Logger
	sidxMap       map[string]sidx.SIDX
	introductions chan *introduction
	// mergeCh is the introducer loop's merged-introduction channel, retained so the
	// finalize worker (an external goroutine) can introduce its force-merged part
	// through the same serialized introducer loop the hot merges use.
	mergeCh          chan *mergerIntroduction
	mergeControl     *mergeLoopControl
	mergeBenchmark   atomic.Pointer[mergeBenchmarkObserver]
	mergeAttribution atomic.Bool
	attributionCh    chan struct{}
	benchmarkMu      sync.Mutex
	p                common.Position
	segmentTimeRange timestamp.TimeRange
	group            string
	root             string
	gc               garbageCleaner
	option           option
	curPartID        uint64
	pendingDataCount atomic.Int64
	mergeNowOverride atomic.Int64
	// finalizeGenCached mirrors the shard's persisted finalizeState.FinalizeGeneration.
	// Seeded at open, bumped by each finalize round. Read O(1) on the hot introduction
	// path to decide whether a newly-flushed part is new unsampled data.
	finalizeGenCached atomic.Uint64
	// unsampledBytes mirrors finalizeState.UnsampledBytes: uncompressed span bytes of
	// parts that arrived after this shard was first finalized. Incremented on the hot
	// introduction path (atomic add only), reset by a successful finalize round.
	unsampledBytes atomic.Int64
	inFlightMu     sync.RWMutex
	// quarantineFails counts consecutive attributable read failures per partID (Fix B).
	// Lazily initialized; guarded by quarantineMu.
	quarantineFails map[uint64]int
	quarantineMu    sync.Mutex
	// snapshotPublicationMu makes a core snapshot and its secondary-index snapshots
	// visible as one publication to queries that need both views.
	snapshotPublicationMu sync.RWMutex
	sync.RWMutex
	shardID common.ShardID
	isHot   bool
}

func (tst *tsTable) loadSnapshot(epoch uint64, loadedParts []uint64) error {
	parts, err := tst.readSnapshot(epoch)
	if err != nil {
		return err
	}
	snp := snapshot{
		epoch: epoch,
	}
	needToPersist := false
	for _, id := range loadedParts {
		var find bool
		for j := range parts {
			if id == parts[j] {
				find = true
				break
			}
		}
		if !find {
			tst.gc.removePart(id)
			continue
		}
		validateErr := validatePartMetadata(tst.fileSystem, partPath(tst.root, id))
		if validateErr != nil {
			tst.l.Info().Err(validateErr).Uint64("id", id).Msg("cannot validate part metadata. skip and delete it")
			tst.gc.removePart(id)
			needToPersist = true
			continue
		}
		p := mustOpenFilePart(id, tst.root, tst.fileSystem)
		p.partMetadata.ID = id
		snp.parts = append(snp.parts, newPartWrapper(nil, p))
		if tst.curPartID < id {
			tst.curPartID = id
		}
	}
	tst.gc.registerSnapshot(&snp)
	tst.gc.clean()
	if len(snp.parts) < 1 {
		return nil
	}
	snp.incRef()
	tst.snapshot = &snp
	tst.loadSidxMap(parts)
	if needToPersist {
		tst.persistSnapshot(&snp)
	}
	return nil
}

func (tst *tsTable) startLoop(cur uint64) {
	tst.loopCloser = run.NewCloser(1 + 3)
	tst.mergeControl = newMergeLoopControl()
	if tst.option.benchmarkMergeBlocked {
		tst.mergeControl.blockForWave()
	}
	tst.introductions = make(chan *introduction)
	flushCh := make(chan *flusherIntroduction)
	mergeCh := make(chan *mergerIntroduction)
	tst.mergeCh = mergeCh
	introducerWatcher := make(watcher.Channel, 1)
	flusherWatcher := make(watcher.Channel, 1)
	// A panic in any loop is logged and reported, then crashes the process (run.GoOrDie): a table
	// whose loop died would keep taking writes it never introduces, flushes or merges. The loop methods predate this
	// migration and use tst.loopCloser for cancellation rather than a
	// context, so contextcheck propagation from the recovery ctx is
	// suppressed at each call site.
	ctx := context.Background()
	run.GoOrDie(ctx, "trace.tstable.introducer", tst.l, func(_ context.Context) {
		tst.introducerLoop(flushCh, mergeCh, introducerWatcher, cur+1) //nolint:contextcheck
	})
	run.GoOrDie(ctx, "trace.tstable.flusher", tst.l, func(_ context.Context) {
		tst.flusherLoop(flushCh, mergeCh, introducerWatcher, flusherWatcher, cur) //nolint:contextcheck
	})
	run.GoOrDie(ctx, "trace.tstable.merger", tst.l, func(_ context.Context) {
		tst.mergeLoop(mergeCh, flusherWatcher) //nolint:contextcheck
	})
}

func (tst *tsTable) startLoopWithConditionalMerge(cur uint64) {
	tst.loopCloser = run.NewCloser(1 + 3)
	tst.introductions = make(chan *introduction)
	flushCh := make(chan *flusherIntroduction)
	syncCh := make(chan *syncIntroduction)
	mergeCh := make(chan *mergerIntroduction)
	tst.mergeCh = mergeCh
	introducerWatcher := make(watcher.Channel, 1)
	flusherWatcher := make(watcher.Channel, 1)
	// See startLoop for the rationale on routing through run.GoOrDie and the
	// contextcheck suppression.
	ctx := context.Background()
	run.GoOrDie(ctx, "trace.tstable.introducer-sync", tst.l, func(_ context.Context) {
		tst.introducerLoopWithSync(flushCh, mergeCh, syncCh, introducerWatcher, cur+1) //nolint:contextcheck
	})
	run.GoOrDie(ctx, "trace.tstable.flusher", tst.l, func(_ context.Context) {
		tst.flusherLoop(flushCh, mergeCh, introducerWatcher, flusherWatcher, cur) //nolint:contextcheck
	})
	run.GoOrDie(ctx, "trace.tstable.syncer", tst.l, func(_ context.Context) {
		tst.syncLoop(syncCh, flusherWatcher) //nolint:contextcheck
	})
}

func parseEpoch(epochStr string) (uint64, error) {
	p, err := strconv.ParseUint(epochStr, 16, 64)
	if err != nil {
		return 0, fmt.Errorf("cannot parse path %s: %w", epochStr, err)
	}
	return p, nil
}

func (tst *tsTable) mustWriteSnapshot(snapshot uint64, partNames []string) {
	data, err := json.Marshal(partNames)
	if err != nil {
		logger.Panicf("cannot marshal partNames to JSON: %s", err)
	}
	snapshotPath := filepath.Join(tst.root, snapshotName(snapshot))
	// WriteAtomic does write-tmp -> file.Sync -> rename -> dir.Sync, so a
	// crash leaves either the previous valid snapshot or only <name>.tmp,
	// never a renamed-but-not-durable snapshot. The orphan-cleanup logic
	// at startup depends on snapshots being authoritative; this closes the
	// last metadata-style write site that could undermine that assumption.
	fs.MustFlushAtomic(tst.fileSystem, data, snapshotPath, storage.FilePerm)
}

func (tst *tsTable) readSnapshot(snapshot uint64) ([]uint64, error) {
	partNames, err := storage.ReadSnapshotPartNames(tst.fileSystem, filepath.Join(tst.root, snapshotName(snapshot)))
	if err != nil {
		return nil, err
	}
	result := make([]uint64, 0, len(partNames))
	for i := range partNames {
		e, parseErr := parseEpoch(partNames[i])
		if parseErr != nil {
			return nil, fmt.Errorf("cannot parse %s: %w", partNames[i], parseErr)
		}
		result = append(result, e)
	}
	return result, nil
}

func (tst *tsTable) mustReadSnapshot(snapshot uint64) []uint64 {
	parts, err := tst.readSnapshot(snapshot)
	if err != nil {
		logger.Panicf("%s", err)
	}
	return parts
}

// initTSTable initializes a tsTable and loads parts/snapshots, but does not start any background loops.
func initTSTable(fileSystem fs.FileSystem, rootPath string, p common.Position,
	l *logger.Logger, option option, m any,
) (*tsTable, uint64) {
	if option.protector == nil {
		logger.GetLogger("trace").
			Panic().
			Msg("protector can not be nil")
	}
	tst := tsTable{
		fileSystem:    fileSystem,
		root:          rootPath,
		option:        option,
		l:             l,
		p:             p,
		group:         p.Database,
		pm:            option.protector,
		isHot:         option.isHot,
		attributionCh: make(chan struct{}, 1),
	}
	if m != nil {
		tst.metrics = m.(*metrics)
	}
	// Seed the cached finalize state from the shard's persisted finalizeState so the
	// hot introduction path and the finalize scanner see the on-disk generation and
	// unsampled-bytes counter after a restart (a missing file yields zero).
	fst := readFinalizeState(fileSystem, rootPath)
	tst.finalizeGenCached.Store(fst.FinalizeGeneration)
	tst.unsampledBytes.Store(fst.UnsampledBytes)
	tst.gc.init(&tst)
	ee := fileSystem.ReadDir(rootPath)
	if len(ee) == 0 {
		return &tst, uint64(time.Now().UnixNano())
	}
	var loadedParts []uint64
	var loadedSnapshots []uint64
	var needToDelete []string
	for i := range ee {
		if ee[i].IsDir() {
			if ee[i].Name() == sidxDirName {
				continue
			}
			if ee[i].Name() == storage.FailedPartsDirName {
				continue
			}
			p, err := parseEpoch(ee[i].Name())
			if err != nil {
				l.Info().Err(err).Msg("cannot parse part file name. skip and delete it")
				needToDelete = append(needToDelete, ee[i].Name())
				continue
			}
			err = validatePartMetadata(fileSystem, filepath.Join(rootPath, ee[i].Name()))
			if err != nil {
				l.Info().Err(err).Msg("cannot validate part metadata. skip and delete it")
				needToDelete = append(needToDelete, ee[i].Name())
				continue
			}
			loadedParts = append(loadedParts, p)
			continue
		}
		if filepath.Ext(ee[i].Name()) != snapshotSuffix {
			continue
		}
		snapshot, err := parseSnapshot(ee[i].Name())
		if err != nil {
			l.Info().Err(err).Msg("cannot parse snapshot file name. skip and delete it")
			needToDelete = append(needToDelete, ee[i].Name())
			continue
		}
		loadedSnapshots = append(loadedSnapshots, snapshot)
	}
	for i := range needToDelete {
		l.Info().Str("path", filepath.Join(rootPath, needToDelete[i])).Msg("delete invalid directory or file")
		fileSystem.MustRMAll(filepath.Join(rootPath, needToDelete[i]))
	}
	if len(loadedParts) == 0 || len(loadedSnapshots) == 0 {
		for _, id := range loadedSnapshots {
			fileSystem.MustRMAll(filepath.Join(rootPath, snapshotName(id)))
		}
		for _, id := range loadedParts {
			l.Info().Str("path", partPath(rootPath, id)).Msg("delete orphaned part without snapshot")
			fileSystem.MustRMAll(partPath(rootPath, id))
		}
		return &tst, uint64(time.Now().UnixNano())
	}
	sort.Slice(loadedSnapshots, func(i, j int) bool {
		return loadedSnapshots[i] > loadedSnapshots[j]
	})
	var failedSnapshotIDs []uint64
	for _, epoch := range loadedSnapshots {
		loadErr := tst.loadSnapshot(epoch, loadedParts)
		if loadErr != nil {
			tst.l.Warn().Err(loadErr).Uint64("epoch", epoch).Msg("cannot load snapshot, trying next older")
			failedSnapshotIDs = append(failedSnapshotIDs, epoch)
			continue
		}
		for _, id := range failedSnapshotIDs {
			tst.l.Info().Str("path", filepath.Join(rootPath, snapshotName(id))).Msg("delete unreadable snapshot file")
			fileSystem.MustRMAll(filepath.Join(rootPath, snapshotName(id)))
		}
		return &tst, epoch
	}
	for _, id := range loadedParts {
		l.Info().Str("path", partPath(rootPath, id)).Msg("delete orphaned part after all snapshots failed to load")
		fileSystem.MustRMAll(partPath(rootPath, id))
	}
	return &tst, uint64(time.Now().UnixNano())
}

func newTSTable(fileSystem fs.FileSystem, rootPath string, p common.Position,
	l *logger.Logger, segmentTimeRange timestamp.TimeRange, option option, m any,
) (*tsTable, error) {
	t, epoch := initTSTable(fileSystem, rootPath, p, l, option, m)
	t.segmentTimeRange = segmentTimeRange
	t.startLoop(epoch)
	return t, nil
}

func (tst *tsTable) getSidx(name string) (sidx.SIDX, bool) {
	tst.RLock()
	defer tst.RUnlock()
	sidxInstance, ok := tst.sidxMap[name]
	return sidxInstance, ok
}

func (tst *tsTable) mustGetSidx(name string) sidx.SIDX {
	sidxInstance, ok := tst.getSidx(name)
	if !ok {
		tst.l.Panic().Str("name", name).Msg("sidx not found")
	}
	return sidxInstance
}

func (tst *tsTable) mustGetOrCreateSidx(name string) sidx.SIDX {
	sidxInstance, err := tst.getOrCreateSidx(name)
	if err != nil {
		tst.l.Panic().Str("name", name).Msg("cannot get or create sidx")
	}
	return sidxInstance
}

func (tst *tsTable) getOrCreateSidx(name string) (sidx.SIDX, error) {
	if sidxInstance, ok := tst.getSidx(name); ok {
		return sidxInstance, nil
	}

	tst.Lock()
	defer tst.Unlock()

	// Double-check after acquiring write lock
	if sidxInstance, ok := tst.sidxMap[name]; ok {
		return sidxInstance, nil
	}

	// Create new sidx instance
	sidxPath := filepath.Join(tst.root, sidxDirName, name)
	sidxOpts, err := sidx.NewOptions(sidxPath, tst.option.protector)
	if err != nil {
		return nil, fmt.Errorf("cannot create sidx options for %s: %w", name, err)
	}
	tst.bindSidxMetrics(sidxOpts, name)

	newSidx, err := sidx.NewSIDX(tst.fileSystem, sidxOpts)
	if err != nil {
		return nil, fmt.Errorf("cannot create sidx for %s: %w", name, err)
	}
	if tst.sidxMap == nil {
		tst.sidxMap = make(map[string]sidx.SIDX)
	}

	tst.sidxMap[name] = newSidx
	return newSidx, nil
}

// getAllSidx returns all sidx instances for potential multi-sidx queries.
func (tst *tsTable) getAllSidx() map[string]sidx.SIDX {
	tst.RLock()
	defer tst.RUnlock()

	result := make(map[string]sidx.SIDX, len(tst.sidxMap))
	for name, sidxInstance := range tst.sidxMap {
		result[name] = sidxInstance
	}
	return result
}

// missedShardOwners returns the owners of the shard that are not among onlineNodes: those that are down, and those that
// are connected.
func (tst *tsTable) missedShardOwners(onlineNodes []string) ([]string, []string) {
	if tst.handoffCtrl == nil {
		return nil, nil
	}
	offlineNodes, connectedNodes := tst.handoffCtrl.nodesOutsideSync(onlineNodes, tst.group, tst.shardID)
	tst.l.Debug().
		Str("group", tst.group).
		Uint32("shardID", uint32(tst.shardID)).
		Strs("onlineNodes", onlineNodes).
		Strs("offlineNodes", offlineNodes).
		Strs("connectedNodes", connectedNodes).
		Msg("handoff enqueue evaluation")
	return offlineNodes, connectedNodes
}

// enqueueForOfflineNodes enqueues parts via the handoff controller for the offline nodes, and for the other
// candidates of delivery. delivery tells which nodes have each part.
func (tst *tsTable) enqueueForOfflineNodes(offlineNodes []string, partsToSync []*part, partIDsToSync map[uint64]struct{}, delivery *partDelivery) {
	if tst.handoffCtrl == nil || (len(offlineNodes) == 0 && !delivery.hasCandidates()) {
		return
	}

	// Prepare core parts info
	coreParts := make([]partInfo, 0, len(partsToSync))
	for _, part := range partsToSync {
		coreParts = append(coreParts, partInfo{
			partID:  part.partMetadata.ID,
			path:    part.path,
			group:   tst.group,
			shardID: tst.shardID,
		})
	}

	// Get sidx part paths from each sidx instance
	sidxMap := tst.getAllSidx()
	sidxParts := make(map[string][]partInfo)
	for sidxName, sidxInstance := range sidxMap {
		partPaths := sidxInstance.PartPaths(partIDsToSync)
		if len(partPaths) == 0 {
			continue
		}

		parts := make([]partInfo, 0, len(partPaths))
		for partID, path := range partPaths {
			parts = append(parts, partInfo{
				partID:  partID,
				path:    path,
				group:   tst.group,
				shardID: tst.shardID,
			})
		}
		sidxParts[sidxName] = parts
	}

	// Call handoff controller with offline nodes
	if err := tst.handoffCtrl.enqueueForOfflineNodes(offlineNodes, coreParts, sidxParts, delivery); err != nil {
		tst.l.Warn().Err(err).Msg("handoff enqueue completed with errors")
	}
}

func (tst *tsTable) loadSidxMap(availablePartIDs []uint64) {
	tst.sidxMap = make(map[string]sidx.SIDX)
	sidxRootPath := filepath.Join(tst.root, sidxDirName)
	if _, err := os.Stat(sidxRootPath); os.IsNotExist(err) {
		tst.l.Debug().Str("path", sidxRootPath).Msg("sidx directory does not exist")
		return
	}
	entries := tst.fileSystem.ReadDir(sidxRootPath)
	if len(entries) == 0 {
		tst.l.Debug().Str("path", sidxRootPath).Msg("no sidx entries found")
		return
	}

	for i := range entries {
		if !entries[i].IsDir() {
			continue
		}
		sidxName := entries[i].Name()
		sidxPath := filepath.Join(sidxRootPath, sidxName)
		sidxOpts, err := sidx.NewOptions(sidxPath, tst.option.protector)
		if err != nil {
			tst.l.Error().Err(err).Str("name", sidxName).Msg("failed to create sidx options, skipping")
			continue
		}
		sidxOpts.AvailablePartIDs = availablePartIDs
		tst.bindSidxMetrics(sidxOpts, sidxName)
		newSidx, err := sidx.NewSIDX(tst.fileSystem, sidxOpts)
		if err != nil {
			tst.l.Error().Err(err).Str("name", sidxName).Msg("failed to create sidx instance, skipping")
			continue
		}
		tst.sidxMap[sidxName] = newSidx
		tst.l.Debug().Str("name", sidxName).Str("path", sidxPath).Msg("loaded sidx instance")
	}
}

// bindSidxMetrics makes the sidx named name report through the table's sidx metrics, if it has any.
func (tst *tsTable) bindSidxMetrics(opts *sidx.Options, name string) {
	if tst.metrics == nil || tst.metrics.sidxMetrics == nil {
		return
	}
	opts.Metrics = tst.metrics.sidxMetrics
	opts.MetricLabels = tst.sidxMetricLabels(name)
}

func (tst *tsTable) closeSidxMap() error {
	var lastErr error
	for name, sidxInstance := range tst.sidxMap {
		if err := sidxInstance.Close(); err != nil {
			tst.l.Error().Err(err).Str("sidx", name).Msg("failed to close sidx")
			lastErr = err
		}
	}
	return lastErr
}

func (tst *tsTable) Close() error {
	if tst.loopCloser != nil {
		tst.loopCloser.Done()
		tst.loopCloser.CloseThenWait()
	}
	tst.Lock()
	defer tst.Unlock()
	tst.deleteMetrics()
	if tst.snapshot == nil {
		return tst.closeSidxMap()
	}
	tst.snapshot.decRef()
	tst.snapshot = nil
	return tst.closeSidxMap()
}

func (tst *tsTable) mustAddFilePart(partID uint64, sidxFilePartsMap map[string]string) {
	tst.mustAddFilePartWithMergeDepth(partID, sidxFilePartsMap, 0)
}

func (tst *tsTable) mustAddFilePartWithMergeDepth(partID uint64, sidxFilePartsMap map[string]string, mergeDepth uint32) {
	tst.observePartID(partID)
	p := mustOpenFilePart(partID, tst.root, tst.fileSystem)
	p.partMetadata.ID = partID

	ind := generateIntroduction()
	defer releaseIntroduction(ind)
	ind.applied = make(chan struct{})
	ind.part = newPartWrapper(nil, p)
	ind.part.mergeDepth = mergeDepth
	ind.sidxFilePartsMap = sidxFilePartsMap

	select {
	case tst.introductions <- ind:
	case <-tst.loopCloser.CloseNotify():
		ind.part.decRef()
		return
	}
	<-ind.applied
}

func (tst *tsTable) observePartID(partID uint64) {
	for {
		currentPartID := atomic.LoadUint64(&tst.curPartID)
		if currentPartID >= partID {
			return
		}
		if atomic.CompareAndSwapUint64(&tst.curPartID, currentPartID, partID) {
			return
		}
	}
}

// mustAddMemPart adds a part and returns the receipt of its series documents, or nil if it has none.
func (tst *tsTable) mustAddMemPart(mp *memPart, sidxReqsMap map[string]*sidx.MemPart) *seriesDocsReceipt {
	p := openMemPart(mp)
	receipt := p.seriesDocsReceipt

	ind := generateIntroduction()
	defer releaseIntroduction(ind)
	ind.applied = make(chan struct{})
	ind.part = newPartWrapper(mp, p)
	ind.part.p.partMetadata.ID = atomic.AddUint64(&tst.curPartID, 1)
	ind.sidxReqsMap = sidxReqsMap
	startTime := time.Now()
	totalCount := mp.partMetadata.TotalCount
	tst.addPendingDataCount(int64(totalCount))
	select {
	case tst.introductions <- ind:
	case <-tst.loopCloser.CloseNotify():
		tst.addPendingDataCount(-int64(totalCount))
		ind.part.decRef()
		return receipt
	}
	<-ind.applied
	tst.incTotalWritten(int(totalCount))
	tst.incTotalBatch(1)
	tst.incTotalBatchIntroLatency(time.Since(startTime).Seconds())
	return receipt
}

func (tst *tsTable) mustAddTraces(ts *traces, sidxReqsMap map[string]*sidx.MemPart) {
	tst.mustAddTracesWithSegmentID(ts, 0, sidxReqsMap, nil)
}

// mustAddTracesWithSegmentID adds traces as a new part. It returns the receipt of the series documents, where the caller
// records the nodes that it sends them to, or nil without documents.
func (tst *tsTable) mustAddTracesWithSegmentID(
	ts *traces, segmentID int64, sidxReqsMap map[string]*sidx.MemPart, seriesMetadata []byte,
) *seriesDocsReceipt {
	if len(ts.traceIDs) == 0 {
		return nil
	}

	mp := generateMemPart()
	mp.mustInitFromTraces(ts)
	mp.segmentID = segmentID
	if len(seriesMetadata) > 0 {
		// Write series metadata to buffer to avoid sharing the underlying slice
		_, err := mp.seriesMetadata.Write(seriesMetadata)
		if err != nil {
			logger.Panicf("cannot write series metadata to buffer: %s", err)
		}
	}

	return tst.mustAddMemPart(mp, sidxReqsMap)
}

type tstIter struct {
	err error
	// clock learns of every part that was searched. It may be nil.
	clock  *query.ScanClock
	parts  []*part
	piPool []*partIter
	idx    int
}

func (ti *tstIter) reset() {
	ti.parts = nil

	for i := range ti.piPool {
		ti.piPool[i].reset()
	}
	ti.piPool = ti.piPool[:0]

	ti.err = nil
	ti.clock = nil
	ti.idx = 0
}

func (ti *tstIter) init(bma *blockMetadataArray, parts []*part, groupedTids [][]string) {
	ti.reset()
	ti.parts = parts

	if n := len(ti.parts) - cap(ti.piPool); n > 0 {
		ti.piPool = append(ti.piPool[:cap(ti.piPool)], make([]*partIter, n)...)
	}
	ti.piPool = ti.piPool[:len(ti.parts)]
	for i, p := range ti.parts {
		ti.piPool[i] = &partIter{}
		ti.piPool[i].init(bma, p, groupedTids[i])
	}

	if len(ti.piPool) == 0 {
		ti.err = io.EOF
		return
	}
}

func (ti *tstIter) nextBlock() bool {
	if ti.err != nil {
		return false
	}

	ti.err = ti.next()
	if ti.err != nil {
		if errors.Is(ti.err, io.EOF) {
			ti.err = fmt.Errorf("cannot obtain the next block to search in the partition: %w", ti.err)
		}
		return false
	}
	return true
}

func (ti *tstIter) next() error {
	for ti.idx < len(ti.piPool) {
		pi := ti.piPool[ti.idx]
		if pi.onRead == nil && ti.clock != nil {
			// A part can read many primary blocks before it finds a block.
			pi.onRead = ti.clock.Progress
		}
		found := pi.nextBlock()
		ti.clock.Progress()
		if found {
			return nil
		}
		if err := pi.error(); err != nil {
			return err
		}
		ti.idx++
		// The parts are read one after the other. Each one would otherwise keep a primary block until the last one is done.
		pi.curBlock, pi.bms = nil, nil
		if ti.idx < len(ti.piPool) {
			ti.piPool[ti.idx].takeBuffers(pi)
		}
	}
	return io.EOF
}

// primaryBlocks returns how many primary blocks were read.
func (ti *tstIter) primaryBlocks() int {
	var n int
	for _, pi := range ti.piPool {
		n += pi.primaryBlocks
	}
	return n
}

func (ti *tstIter) Error() error {
	if errors.Is(ti.err, io.EOF) {
		return nil
	}
	return ti.err
}

func generateTstIter() *tstIter {
	v := tstIterPool.Get()
	if v == nil {
		return &tstIter{}
	}
	return v
}

func releaseTstIter(ti *tstIter) {
	ti.reset()
	tstIterPool.Put(ti)
}

var tstIterPool = pool.Register[*tstIter]("trace-tstIter")
