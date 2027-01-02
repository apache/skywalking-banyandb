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
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"time"

	"github.com/apache/skywalking-banyandb/api/data"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bytes"
	"github.com/apache/skywalking-banyandb/pkg/compress/zstd"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/watcher"
)

// PartTypeCore is the type of the core part.
const PartTypeCore = queue.PartTypeCore

func (tst *tsTable) syncLoop(syncCh chan *syncIntroduction, flusherNotifier watcher.Channel) {
	defer tst.loopCloser.Done()

	var epoch uint64
	var lastTriggerTime time.Time

	ew := flusherNotifier.Add(0, tst.loopCloser.CloseNotify())
	if ew == nil {
		return
	}

	syncTimer := time.NewTimer(tst.option.syncInterval)
	defer syncTimer.Stop()

	trySync := func(triggerTime time.Time) bool {
		defer syncTimer.Reset(tst.option.syncInterval)
		curSnapshot := tst.currentSnapshot()
		if curSnapshot == nil {
			return false
		}
		defer curSnapshot.decRef()
		if curSnapshot.epoch != epoch {
			tst.incTotalSyncLoopStarted(1)
			defer tst.incTotalSyncLoopFinished(1)
			var err error
			if err = tst.syncSnapshot(curSnapshot, syncCh); err != nil {
				if tst.loopCloser.Closed() {
					return true
				}
				tst.l.Logger.Warn().Err(err).Msgf("cannot sync snapshot: %d", curSnapshot.epoch)
				tst.incTotalSyncLoopErr(1)
				return storage.WaitSyncRetry(tst.loopCloser.CloseNotify())
			}
			epoch = curSnapshot.epoch
			lastTriggerTime = triggerTime
			if tst.currentEpoch() != epoch {
				return false
			}
		}
		ew = flusherNotifier.Add(epoch, tst.loopCloser.CloseNotify())
		return ew == nil
	}

	for {
		select {
		case <-tst.loopCloser.CloseNotify():
			return
		case <-ew.Watch():
			if trySync(time.Now()) {
				return
			}
		case <-syncTimer.C:
			now := time.Now()
			if now.Sub(lastTriggerTime) < tst.option.syncInterval {
				syncTimer.Reset(tst.option.syncInterval - now.Sub(lastTriggerTime))
				continue
			}
			if trySync(now) {
				return
			}
		}
	}
}

func createPartFileReaders(part *part) ([]queue.FileInfo, func()) {
	var files []queue.FileInfo
	var buffersToRelease []*bytes.Buffer

	buf := bigValuePool.Generate()
	// Trace metadata
	for i := range part.primaryBlockMetadata {
		buf.Buf = part.primaryBlockMetadata[i].marshal(buf.Buf)
	}
	bb := bigValuePool.Generate()
	bb.Buf = zstd.Compress(bb.Buf[:0], buf.Buf, 1)
	bigValuePool.Release(buf)
	buffersToRelease = append(buffersToRelease, bb)
	files = append(files,
		queue.FileInfo{
			Name:   traceMetaName,
			Reader: bb.SequentialRead(),
		},
		queue.FileInfo{
			Name:   tracePrimaryName,
			Reader: part.primary.SequentialRead(),
		},
		queue.FileInfo{
			Name:   traceSpansName,
			Reader: part.spans.SequentialRead(),
		},
	)

	// Trace tags data
	if part.tags != nil {
		for name, reader := range part.tags {
			files = append(files, queue.FileInfo{
				Name:   fmt.Sprintf("%s%s", traceTagsPrefix, name),
				Reader: reader.SequentialRead(),
			})
		}
		for name, reader := range part.tagMetadata {
			files = append(files, queue.FileInfo{
				Name:   fmt.Sprintf("%s%s", traceTagMetadataPrefix, name),
				Reader: reader.SequentialRead(),
			})
		}
	}

	// TraceID filter data
	if part.fileSystem != nil {
		traceIDFilterPath := filepath.Join(part.path, traceIDFilterFilename)
		if filterData, err := part.fileSystem.Read(traceIDFilterPath); err == nil && len(filterData) > 0 {
			filterBuf := bigValuePool.Generate()
			filterBuf.Buf = append(filterBuf.Buf[:0], filterData...)
			buffersToRelease = append(buffersToRelease, filterBuf)
			files = append(files, queue.FileInfo{
				Name:   traceIDFilterFilename,
				Reader: filterBuf.SequentialRead(),
			})
		}
	}

	// Tag type data
	if part.fileSystem != nil {
		tagTypePath := filepath.Join(part.path, tagTypeFilename)
		if tagTypeData, err := part.fileSystem.Read(tagTypePath); err == nil && len(tagTypeData) > 0 {
			tagTypeBuf := bigValuePool.Generate()
			tagTypeBuf.Buf = append(tagTypeBuf.Buf[:0], tagTypeData...)
			buffersToRelease = append(buffersToRelease, tagTypeBuf)
			files = append(files, queue.FileInfo{
				Name:   tagTypeFilename,
				Reader: tagTypeBuf.SequentialRead(),
			})
		}
	}

	return files, func() {
		for _, buffer := range buffersToRelease {
			bigValuePool.Release(buffer)
		}
	}
}

func (tst *tsTable) syncSnapshot(curSnapshot *snapshot, syncCh chan *syncIntroduction) error {
	startTime := time.Now()
	defer func() {
		tst.incTotalSyncLoopLatency(time.Since(startTime).Seconds())
	}()

	if tst.loopCloser != nil && tst.loopCloser.Closed() {
		return errClosed
	}

	// Collect parts to sync
	partsToSync, partIDsToSync := tst.collectPartsToSync(curSnapshot)

	if len(partsToSync) == 0 {
		return nil
	}
	// An error makes syncLoop retry: returning nil would record the snapshot as synced.
	// The sync below uses this same lookup, so nodes that leave meanwhile surface as sync failures.
	nodes := tst.getNodes()
	if len(nodes) == 0 {
		return fmt.Errorf("no nodes to sync parts")
	}

	// Initialize failed parts handler
	failedPartsHandler := storage.NewFailedPartsHandler(tst.fileSystem, tst.root, tst.l, tst.option.failedPartsMaxTotalSizeBytes)

	// Execute sync operation
	failedCount, err := tst.executeSyncOperation(partsToSync, partIDsToSync, nodes, failedPartsHandler)
	if err != nil {
		return err
	}

	// Handle sync introductions (includes both successful and permanently failed parts)
	if err = tst.handleSyncIntroductions(partsToSync, syncCh); err != nil {
		return err
	}
	// A failed part counts as dropped only once the introduction has removed it from the queue.
	tst.incTotalSyncFailedParts(failedCount)
	return nil
}

// isFilePartToSync reports whether the syncer picks pw: only flushed file parts that hold rows are synced.
func isFilePartToSync(pw *partWrapper) bool {
	return pw.mp == nil && pw.p.partMetadata.TotalCount > 0
}

// collectPartsToSync collects both core and sidx parts that need to be synchronized.
func (tst *tsTable) collectPartsToSync(curSnapshot *snapshot) ([]*part, map[uint64]struct{}) {
	// Get all parts from the current snapshot
	var partsToSync []*part
	sidxPartsToSync := make(map[uint64]struct{})
	for _, pw := range curSnapshot.parts {
		if isFilePartToSync(pw) {
			partsToSync = append(partsToSync, pw.p)
			sidxPartsToSync[pw.p.partMetadata.ID] = struct{}{}
		}
	}
	return partsToSync, sidxPartsToSync
}

// collectPartsInfo builds the part info map for the failed parts handler.
// Each part ID can have multiple entries (core + SIDX parts).
func collectPartsInfo(partsToSync []*part, partIDsToSync map[uint64]struct{}, sidxMap map[string]sidx.SIDX) map[uint64][]*storage.PartInfo {
	partsInfo := make(map[uint64][]*storage.PartInfo)
	// Add core parts
	for _, part := range partsToSync {
		partsInfo[part.partMetadata.ID] = []*storage.PartInfo{
			{
				PartID:     part.partMetadata.ID,
				SourcePath: part.path,
				PartType:   PartTypeCore,
			},
		}
	}
	// Add SIDX parts
	for sidxName, sidxInstance := range sidxMap {
		partPaths := sidxInstance.PartPaths(partIDsToSync)
		for partID, partPath := range partPaths {
			partsInfo[partID] = append(partsInfo[partID], &storage.PartInfo{
				PartID:     partID,
				SourcePath: partPath,
				PartType:   sidxName,
			})
		}
	}
	return partsInfo
}

// executeSyncOperation performs the actual synchronization of parts to nodes.
// It returns the number of parts that still failed after all retries.
func (tst *tsTable) executeSyncOperation(
	partsToSync []*part, partIDsToSync map[uint64]struct{}, nodes []string, failedPartsHandler *storage.FailedPartsHandler,
) (int, error) {
	sort.Slice(partsToSync, func(i, j int) bool {
		return partsToSync[i].partMetadata.ID < partsToSync[j].partMetadata.ID
	})

	if tst.loopCloser.Closed() {
		return 0, errClosed
	}
	// Decided before the sync: an owner that is not in nodes misses the parts, even if it recovers while the sync runs or
	// has just done so.
	offlineNodes, connectedOwners := tst.missedShardOwners(nodes)

	session := &syncSession{
		tst: tst, sidxMap: tst.getAllSidx(), nodes: nodes, parts: partsToSync,
		failures: make(map[string][]queue.FailedPart), delivery: newPartDelivery(),
	}
	session.delivery.leftOut = connectedOwners
	partsInfo := collectPartsInfo(partsToSync, partIDsToSync, session.sidxMap)
	if err := session.syncToNodes(); err != nil {
		return 0, err
	}

	var failedCount int
	if len(session.failures) > 0 {
		permanentlyFailedParts, err := failedPartsHandler.RetryFailedParts(tst.loopCloser.Ctx(), session.failedParts(), partsInfo, session.retry)
		if err != nil {
			tst.l.Warn().Err(err).Msg("error during retry process")
		}
		// Closing the table interrupts the retries. The parts stay in the write queue and are synced after a restart.
		if tst.loopCloser.Closed() {
			return 0, errClosed
		}
		if len(permanentlyFailedParts) > 0 {
			failedCount = len(permanentlyFailedParts)
			tst.l.Error().
				Uints64("partIDs", permanentlyFailedParts).
				Int("count", len(permanentlyFailedParts)).
				Msg("parts permanently failed after all retries and have been copied to failed-parts directory")
		}
		// An owner or a sync target may have gone down since the sync started.
		offlineNodes = append(offlineNodes, tst.handoffCtrl.calculateOfflineNodes(nil, tst.group, tst.shardID)...)
		session.markDisconnectedNodes()
	}

	// Only now it is known how many copies each part has. The parts are still in the write queue.
	tst.enqueueForOfflineNodes(offlineNodes, partsToSync, partIDsToSync, session.delivery)

	return failedCount, nil
}

// partDelivery tells which nodes have the parts of a sync, and which ones it could not reach. A node that answers and
// rejects a part is neither. The nodes are distinct, however often a part is sent to them.
type partDelivery struct {
	received    map[uint64][]string
	unreachable map[uint64][]string
	// leftOut are the owners that are connected, but that the sync doesn't send the parts to.
	leftOut []string
}

func newPartDelivery() *partDelivery {
	return &partDelivery{received: make(map[uint64][]string), unreachable: make(map[uint64][]string)}
}

// addReceived records that a node has the given parts, except for the failed ones.
func (d *partDelivery) addReceived(node string, parts []*part, failedParts []queue.FailedPart) {
	for _, part := range parts {
		if !containsPart(failedParts, part.partMetadata.ID) {
			addNode(d.received, part.partMetadata.ID, node)
		}
	}
}

// addUnreachable records that the given parts could not be delivered because there was no connection to the node. This
// holds even if the node is back before the sync ends, unless a retry delivers the part.
func (d *partDelivery) addUnreachable(node string, parts []*part) {
	for _, part := range parts {
		addNode(d.unreachable, part.partMetadata.ID, node)
	}
}

func (d *partDelivery) hasUnreachable() bool {
	return d != nil && len(d.unreachable) > 0
}

// hasCandidates tells whether a part may be queued for a node that is not an offline owner.
func (d *partDelivery) hasCandidates() bool {
	return d.hasUnreachable() || (d != nil && len(d.leftOut) > 0)
}

// holders returns the nodes that have a part.
func (d *partDelivery) holders(partID uint64) []string {
	if d == nil {
		return nil
	}
	return d.received[partID]
}

// handoffCandidates returns the distinct nodes that a part can be queued for: the offline owners of its shard first, then
// the nodes that it was sent to in vain, which may stand in for an offline owner, and then the owners that were left out.
func (d *partDelivery) handoffCandidates(partID uint64, offlineOwners []string) []string {
	var candidates []string
	add := func(nodes []string) {
		for _, node := range nodes {
			if !slices.Contains(candidates, node) && !slices.Contains(d.holders(partID), node) {
				candidates = append(candidates, node)
			}
		}
	}
	add(offlineOwners)
	if d != nil {
		add(d.unreachable[partID])
		add(d.leftOut)
	}
	return candidates
}

func addNode(nodes map[uint64][]string, partID uint64, node string) {
	if !slices.Contains(nodes[partID], node) {
		nodes[partID] = append(nodes[partID], node)
	}
}

func containsPart(failedParts []queue.FailedPart, partID uint64) bool {
	id := strconv.FormatUint(partID, 10)
	return slices.ContainsFunc(failedParts, func(failedPart queue.FailedPart) bool { return failedPart.PartID == id })
}

// syncSession sends a batch of parts to the nodes of the shard, and again to the nodes where parts failed.
type syncSession struct {
	tst     *tsTable
	sidxMap map[string]sidx.SIDX
	// failures holds the parts that failed on each node in the first attempt.
	failures map[string][]queue.FailedPart
	delivery *partDelivery
	nodes    []string
	parts    []*part
}

// syncToNodes makes the first attempt to send all the parts to all the nodes.
func (s *syncSession) syncToNodes() error {
	for _, node := range s.nodes {
		if s.tst.loopCloser.Closed() {
			return errClosed
		}
		if failedParts := s.syncToNode(node, s.parts); len(failedParts) > 0 {
			s.failures[node] = failedParts
		}
	}
	return nil
}

// retry sends parts again to the nodes where any of them failed.
func (s *syncSession) retry(partIDs []uint64) ([]queue.FailedPart, error) {
	var parts []*part
	for _, part := range s.parts {
		if slices.Contains(partIDs, part.partMetadata.ID) {
			parts = append(parts, part)
		}
	}
	if len(parts) == 0 {
		return nil, nil
	}
	var failedParts []queue.FailedPart
	for _, node := range s.nodes {
		if s.tst.loopCloser.Closed() {
			return failedParts, errClosed
		}
		if s.failedOn(node, parts) {
			failedParts = append(failedParts, s.syncToNode(node, parts)...)
		}
	}
	return failedParts, nil
}

func (s *syncSession) failedOn(node string, parts []*part) bool {
	return slices.ContainsFunc(parts, func(part *part) bool { return containsPart(s.failures[node], part.partMetadata.ID) })
}

func (s *syncSession) failedParts() []queue.FailedPart {
	var failedParts []queue.FailedPart
	for _, node := range s.nodes {
		failedParts = append(failedParts, s.failures[node]...)
	}
	return failedParts
}

// syncToNode sends parts to a node, records the outcome for each of them and returns the failed ones.
func (s *syncSession) syncToNode(node string, parts []*part) []queue.FailedPart {
	connected := s.tst.isNodeConnected(node)
	ready, failedParts, err := s.sendSeriesDocs(node, parts)
	if err == nil && len(ready) > 0 {
		var rejected []queue.FailedPart
		if rejected, err = s.tst.syncPartsToNode(s.tst.loopCloser.Ctx(), node, ready, s.sidxMap); err == nil {
			s.delivery.addReceived(node, ready, rejected)
			return append(failedParts, rejected...)
		}
	}
	if err == nil {
		return failedParts
	}

	s.tst.l.Error().Err(err).Str("node", node).Msg("sync error")
	// The health check may take longer than the retries to notice that the node is down, and the node may be back already.
	if !connected || s.tst.isUnreachable(node, err) {
		s.delivery.addUnreachable(node, parts)
	}
	failedParts = failedParts[:0]
	for _, part := range parts {
		failedParts = append(failedParts, newFailedPart(node, part, err))
	}
	return failedParts
}

// sendSeriesDocs makes sure that a node has the series documents of the parts, and returns the parts that are ready to be
// sent. The write path sends the documents only to the nodes that are up at the time, and a node can't find a part by its
// indexed tags without them. It returns an error if the node can't be reached, which goes for all the parts.
func (s *syncSession) sendSeriesDocs(node string, parts []*part) ([]*part, []queue.FailedPart, error) {
	ready := make([]*part, 0, len(parts))
	var failedParts []queue.FailedPart
	for _, part := range parts {
		err := s.tst.sendSeriesDocs(s.tst.loopCloser.Ctx(), node, part)
		if err == nil {
			ready = append(ready, part)
			continue
		}
		if s.tst.isUnreachable(node, err) {
			s.delivery.addUnreachable(node, parts)
			return nil, nil, err
		}
		s.tst.l.Error().Err(err).Str("node", node).Uint64("partID", part.partMetadata.ID).Msg("failed to send the series documents of a part")
		failedParts = append(failedParts, newFailedPart(node, part, err))
	}
	return ready, failedParts, nil
}

// markDisconnectedNodes records the parts that failed on a node which is down by now.
func (s *syncSession) markDisconnectedNodes() {
	for _, node := range s.nodes {
		if len(s.failures[node]) == 0 || s.tst.isNodeConnected(node) {
			continue
		}
		for _, part := range s.parts {
			if containsPart(s.failures[node], part.partMetadata.ID) {
				addNode(s.delivery.unreachable, part.partMetadata.ID, node)
			}
		}
	}
}

func newFailedPart(node string, part *part, err error) queue.FailedPart {
	return queue.FailedPart{
		PartID: strconv.FormatUint(part.partMetadata.ID, 10),
		Error:  fmt.Sprintf("node %s: %v", node, err),
	}
}

// isNodeConnected tells whether the liaison has a connection to a node. Only the handoff needs to know.
func (tst *tsTable) isNodeConnected(node string) bool {
	return tst.handoffCtrl == nil || tst.handoffCtrl.isNodeConnected(node)
}

// isUnreachable tells whether a request to a node failed because of the connection and not because of its content.
func (tst *tsTable) isUnreachable(node string, err error) bool {
	return grpchelper.IsFailoverError(err) || errors.Is(err, grpchelper.ErrClientNotFound) ||
		errors.Is(err, grpchelper.ErrCircuitBreakerOpen) || !tst.isNodeConnected(node)
}

// sendSeriesDocs sends the series documents of a part to a node that doesn't have them yet.
func (tst *tsTable) sendSeriesDocs(ctx context.Context, node string, part *part) error {
	if part.seriesMetadata == nil || part.seriesDocsReceipt.has(node) {
		return nil
	}
	docs, err := readSeriesMetadata(part.seriesMetadata)
	if err != nil {
		return err
	}
	if err = publishSeriesDocs(ctx, tst.option.tire2Client, node, tst.group, part.partMetadata.MinTimestamp, docs); err != nil {
		return err
	}
	part.seriesDocsReceipt.add(node)
	return nil
}

// syncPartsToNode sends parts with their secondary indexes to a node in one session and returns the rejected ones.
func (tst *tsTable) syncPartsToNode(ctx context.Context, node string, parts []*part, sidxMap map[string]sidx.SIDX) ([]queue.FailedPart, error) {
	// The client closes the readers of the parts, so there must be one before they are opened.
	chunkedClient, err := tst.option.tire2Client.NewChunkedSyncClient(node, 1024*1024)
	if err != nil {
		return nil, fmt.Errorf("failed to create chunked sync client for node %s: %w", node, err)
	}
	defer chunkedClient.Close()

	partIDs := make(map[uint64]struct{}, len(parts))
	for _, part := range parts {
		partIDs[part.partMetadata.ID] = struct{}{}
	}
	var streamingParts []queue.StreamingPartData
	var releaseFuncs []func()
	defer func() {
		for _, release := range releaseFuncs {
			release()
		}
	}()

	for name, sidx := range sidxMap {
		sidxStreamingParts, sidxReleaseFuncs := sidx.StreamingParts(partIDs, tst.group, uint32(tst.shardID), name)
		streamingParts = append(streamingParts, sidxStreamingParts...)
		releaseFuncs = append(releaseFuncs, sidxReleaseFuncs...)
	}
	for _, part := range parts {
		files, release := createPartFileReaders(part)
		releaseFuncs = append(releaseFuncs, release)
		streamingParts = append(streamingParts, queue.StreamingPartData{
			ID:                    part.partMetadata.ID,
			Group:                 tst.group,
			ShardID:               uint32(tst.shardID),
			Topic:                 data.TopicTracePartSync.String(),
			Files:                 files,
			CompressedSizeBytes:   part.partMetadata.CompressedSizeBytes,
			UncompressedSizeBytes: part.partMetadata.UncompressedSpanSizeBytes,
			TotalCount:            part.partMetadata.TotalCount,
			BlocksCount:           part.partMetadata.BlocksCount,
			MinTimestamp:          part.partMetadata.MinTimestamp,
			MaxTimestamp:          part.partMetadata.MaxTimestamp,
			PartType:              PartTypeCore,
		})
	}
	sort.Slice(streamingParts, func(i, j int) bool {
		if streamingParts[i].ID == streamingParts[j].ID {
			return streamingParts[i].PartType < streamingParts[j].PartType
		}
		return streamingParts[i].ID < streamingParts[j].ID
	})
	return tst.syncStreamingPartsToNode(ctx, chunkedClient, node, parts, streamingParts)
}

// handleSyncIntroductions creates and processes sync introductions for both core and sidx parts.
// Includes both successful and permanently failed parts to ensure snapshot cleanup.
func (tst *tsTable) handleSyncIntroductions(partsToSync []*part, syncCh chan *syncIntroduction) error {
	// Create core sync introduction
	si := generateSyncIntroduction()
	defer releaseSyncIntroduction(si)
	si.applied = make(chan struct{})

	// Add all parts (both successful and permanently failed)
	for _, part := range partsToSync {
		si.synced[part.partMetadata.ID] = struct{}{}
	}
	// Permanently failed parts are already included since they're in partsToSync

	select {
	case syncCh <- si:
	case <-tst.loopCloser.CloseNotify():
		return errClosed
	}

	<-si.applied
	return nil
}

// syncStreamingPartsToNode synchronizes streaming parts to a node.
// Returns the list of failed parts.
func (tst *tsTable) syncStreamingPartsToNode(
	ctx context.Context, chunkedClient queue.ChunkedSyncClient, node string, parts []*part, streamingParts []queue.StreamingPartData,
) ([]queue.FailedPart, error) {
	// Sync parts using chunked transfer with streaming
	result, err := chunkedClient.SyncStreamingParts(ctx, streamingParts)
	acknowledgedAt := time.Now()
	if err != nil {
		return nil, fmt.Errorf("failed to sync streaming parts to node %s: %w", node, err)
	}
	tst.observeAcknowledgedFileSyncParts(parts, node, result, acknowledgedAt)

	tst.incTotalSyncLoopBytes(result.TotalBytes)
	if dl := tst.l.Debug(); dl.Enabled() {
		dl.
			Str("node", node).
			Str("session", result.SessionID).
			Uint64("bytes", result.TotalBytes).
			Int64("duration_ms", result.DurationMs).
			Uint32("chunks", result.ChunksCount).
			Uint32("parts", result.PartsCount).
			Int("failed_parts", len(result.FailedParts)).
			Msg("chunked sync completed")
	}

	return result.FailedParts, nil
}

func (tst *tsTable) observeAcknowledgedFileSyncParts(parts []*part, node string, result *queue.SyncResult, acknowledgedAt time.Time) {
	if result == nil || !result.Success {
		return
	}
	failedPartIDs := make(map[string]struct{}, len(result.FailedParts))
	for _, failedPart := range result.FailedParts {
		failedPartIDs[failedPart.PartID] = struct{}{}
	}
	acknowledgedAtNanos := acknowledgedAt.UnixNano()
	for _, part := range parts {
		if _, failed := failedPartIDs[strconv.FormatUint(part.partMetadata.ID, 10)]; failed {
			continue
		}
		queuedAtUnixNano := part.partMetadata.QueuedAtUnixNano
		if queuedAtUnixNano <= 0 || queuedAtUnixNano > acknowledgedAtNanos {
			continue
		}
		tst.observeFileSyncQueueLatency(float64(acknowledgedAtNanos-queuedAtUnixNano)/float64(time.Second), node)
	}
}
