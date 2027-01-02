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
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/bytes"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/run"
)

// handoffController manages handoff queues for multiple data nodes.
type handoffController struct {
	fileSystem              fs.FileSystem
	tire2Client             queueClient
	resolveShardAssignments func(group string, shardID uint32) (nodes []string, copies int, err error)
	inFlightSends           map[string]map[handoffPartKey]struct{}
	l                       *logger.Logger
	replayTriggerChan       chan string
	nodeQueues              map[string]*handoffNodeQueue
	maxPartIDs              map[handoffShard]uint64
	replayCursors           map[string]handoffPartKey
	replayStopChan          chan struct{}
	replayCancel            context.CancelFunc
	healthyNodes            map[string]struct{}
	statusChangeChan        chan nodeStatusChange
	stopMonitor             chan struct{}
	root                    string
	allDataNodes            []string
	monitorWg               sync.WaitGroup
	replayWg                sync.WaitGroup
	checkInterval           time.Duration
	replayBatchSize         int
	replayPollInterval      time.Duration
	maxTotalSizeBytes       uint64
	currentTotalSize        uint64
	mu                      sync.RWMutex
	inFlightMu              sync.RWMutex
	sizeMu                  sync.RWMutex
}

// nodeStatusChange represents a node status transition.
type nodeStatusChange struct {
	nodeName string
	isOnline bool
}

// queueClient interface combines health checking, publishing and sync client creation.
type queueClient interface {
	bus.Publisher
	HealthyNodes() []string
	NewChunkedSyncClient(node string, chunkSize uint32) (queue.ChunkedSyncClient, error)
}

// handoffShard identifies a shard, which numbers its parts on its own.
type handoffShard struct {
	group   string
	shardID uint32
}

// newHandoffController creates a new handoff controller.
func newHandoffController(fileSystem fs.FileSystem, root string, tire2Client queueClient,
	dataNodeList []string, maxTotalSizeBytes uint64, l *logger.Logger,
	resolveShardAssignments func(group string, shardID uint32) ([]string, int, error),
) (*handoffController, error) {
	if fileSystem == nil {
		return nil, fmt.Errorf("fileSystem is nil")
	}
	if l == nil {
		return nil, fmt.Errorf("logger is nil")
	}
	if root == "" {
		return nil, fmt.Errorf("root path is empty")
	}

	handoffRoot := filepath.Join(root, "handoff", "nodes")

	hc := &handoffController{
		l:                       l,
		fileSystem:              fileSystem,
		nodeQueues:              make(map[string]*handoffNodeQueue),
		maxPartIDs:              make(map[handoffShard]uint64),
		replayCursors:           make(map[string]handoffPartKey),
		root:                    handoffRoot,
		tire2Client:             tire2Client,
		allDataNodes:            dataNodeList,
		healthyNodes:            make(map[string]struct{}),
		statusChangeChan:        make(chan nodeStatusChange, 100),
		stopMonitor:             make(chan struct{}),
		checkInterval:           5 * time.Second,
		replayStopChan:          make(chan struct{}),
		replayTriggerChan:       make(chan string, 100),
		inFlightSends:           make(map[string]map[handoffPartKey]struct{}),
		replayBatchSize:         10,
		replayPollInterval:      1 * time.Second,
		maxTotalSizeBytes:       maxTotalSizeBytes,
		currentTotalSize:        0,
		resolveShardAssignments: resolveShardAssignments,
	}

	// Create handoff root directory if it doesn't exist
	fileSystem.MkdirIfNotExist(handoffRoot, storage.DirPerm)

	// Load existing node queues from disk
	if err := hc.loadExistingQueues(); err != nil {
		l.Warn().Err(err).Msg("failed to load existing handoff queues")
	}

	// Start the node status monitor
	hc.startMonitor()

	// Start the replay worker
	hc.startReplayWorker()

	return hc, nil
}

// loadExistingQueues scans the handoff directory and loads existing node queues.
func (hc *handoffController) loadExistingQueues() error {
	if hc == nil || hc.fileSystem == nil {
		return fmt.Errorf("handoff controller is not initialized")
	}

	entries := hc.fileSystem.ReadDir(hc.root)
	var totalRecoveredSize uint64
	var errs []error

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}

		nodeRoot := filepath.Join(hc.root, entry.Name())

		// Read the original node address from .node_info file
		nodeAddr, err := readNodeInfo(hc.fileSystem, nodeRoot)
		if err != nil {
			hc.l.Warn().Err(err).Str("dir", entry.Name()).Msg("failed to read node info, skipping")
			errs = append(errs, fmt.Errorf("read node info for %s: %w", entry.Name(), err))
			continue
		}

		nodeQueue, err := newHandoffNodeQueue(nodeAddr, nodeRoot, hc.fileSystem, hc.l)
		if err != nil {
			hc.l.Warn().Err(err).Str("node", nodeAddr).Msg("failed to load node queue")
			errs = append(errs, fmt.Errorf("load node queue for %s: %w", nodeAddr, err))
			continue
		}

		hc.nodeQueues[nodeAddr] = nodeQueue

		// Calculate queue size from metadata (not from actual file sizes)
		pending, err := nodeQueue.listPending()
		if err != nil {
			hc.l.Warn().Err(err).Str("node", nodeAddr).Msg("failed to list pending parts")
			errs = append(errs, fmt.Errorf("list pending for %s: %w", nodeAddr, err))
			continue
		}
		var queueSize uint64
		for _, ptp := range pending {
			hc.observePartID(ptp.handoffPartKey)
			meta, err := nodeQueue.getMetadata(ptp.handoffPartKey, ptp.PartType)
			if err != nil {
				hc.l.Warn().Err(err).
					Str("node", nodeAddr).
					Uint64("partID", ptp.PartID).
					Str("partType", ptp.PartType).
					Msg("failed to read part metadata")
				errs = append(errs, fmt.Errorf("metadata for node %s part %x (%s): %w",
					nodeAddr, ptp.PartID, ptp.PartType, err))
				continue
			}
			if meta.PartSizeBytes > 0 {
				queueSize += meta.PartSizeBytes
			}
		}
		totalRecoveredSize += queueSize

		// Log pending parts count
		if len(pending) > 0 {
			hc.l.Info().
				Str("node", nodeAddr).
				Int("pending", len(pending)).
				Uint64("sizeMB", queueSize/1024/1024).
				Msg("loaded handoff queue with pending parts")
		}
	}

	// Update current total size
	hc.currentTotalSize = totalRecoveredSize
	if totalRecoveredSize > 0 {
		hc.l.Info().
			Uint64("totalSizeMB", totalRecoveredSize/1024/1024).
			Int("nodeCount", len(hc.nodeQueues)).
			Msg("recovered handoff queue state")
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}

	return nil
}

// enqueueForNode adds one type of a part to the handoff queue for a specific node.
func (hc *handoffController) enqueueForNode(nodeAddr string, partID uint64, partType string, sourcePath string,
	group string, shardID uint32,
) error {
	return hc.enqueuePartForNode(nodeAddr, handoffPartKey{Group: group, PartID: partID, ShardID: shardID},
		[]handoffSource{hc.newSource(partType, sourcePath)})
}

// newSource describes one type of a part to enqueue, with the size its metadata records. That size doesn't include the
// series documents, which are saved with a core part.
func (hc *handoffController) newSource(partType, sourcePath string) handoffSource {
	sizeBytes := hc.readPartSizeFromMetadata(sourcePath, partType)
	if partType == PartTypeCore {
		sizeBytes += hc.seriesDocsSize(sourcePath)
	}
	return handoffSource{partType: partType, path: sourcePath, sizeBytes: sizeBytes}
}

// seriesDocsSize returns the size of the series documents saved with a core part, or 0 if it has none.
func (hc *handoffController) seriesDocsSize(sourcePath string) uint64 {
	docsPath := filepath.Join(sourcePath, seriesMetadataFilename)
	file, err := hc.fileSystem.OpenFile(docsPath)
	if err != nil {
		var fsErr *fs.FileSystemError
		if !errors.As(err, &fsErr) || fsErr.Code != fs.IsNotExistError {
			hc.l.Warn().Err(err).Str("path", docsPath).Msg("failed to open series documents")
		}
		return 0
	}
	defer fs.MustClose(file)
	size, err := file.Size()
	if err != nil {
		hc.l.Warn().Err(err).Str("path", docsPath).Msg("failed to read the size of series documents")
		return 0
	}
	return uint64(size)
}

// enqueuePartForNode adds a part to the handoff queue for a specific node: all the given types or none.
func (hc *handoffController) enqueuePartForNode(nodeAddr string, key handoffPartKey, sources []handoffSource) error {
	var partSize uint64
	for _, source := range sources {
		partSize += source.sizeBytes
	}

	// Atomically check and reserve size to prevent TOCTOU race between check and update.
	if !hc.tryReserveSize(partSize) {
		currentSize := hc.getTotalSize()
		return fmt.Errorf("handoff queue full: current=%d MB, limit=%d MB, part=%d MB",
			currentSize/1024/1024, hc.maxTotalSizeBytes/1024/1024, partSize/1024/1024)
	}

	hc.mu.Lock()
	defer hc.mu.Unlock()

	nodeQueue, err := hc.getOrCreateNodeQueue(nodeAddr)
	if err != nil {
		hc.updateTotalSize(-int64(partSize))
		return fmt.Errorf("failed to get node queue for %s: %w", nodeAddr, err)
	}

	hc.observePartID(key)
	addedSize, err := nodeQueue.enqueue(key, sources)
	// Give back what was reserved for types that are queued already or could not be added.
	hc.updateTotalSize(-int64(partSize - addedSize))
	return err
}

// observePartID records the ID of a queued part. Caller must hold hc.mu lock, except while hc is created.
func (hc *handoffController) observePartID(key handoffPartKey) {
	shard := handoffShard{group: key.Group, shardID: key.ShardID}
	hc.maxPartIDs[shard] = max(hc.maxPartIDs[shard], key.PartID)
}

// maxPartID returns the highest ID among the parts of a shard that were queued for any node, or 0.
func (hc *handoffController) maxPartID(group string, shardID common.ShardID) uint64 {
	if hc == nil {
		return 0
	}
	hc.mu.RLock()
	defer hc.mu.RUnlock()
	return hc.maxPartIDs[handoffShard{group: group, shardID: uint32(shardID)}]
}

// getOrCreateNodeQueue gets an existing node queue or creates a new one.
// Caller must hold hc.mu lock.
func (hc *handoffController) getOrCreateNodeQueue(nodeAddr string) (*handoffNodeQueue, error) {
	// Check if queue already exists
	if queue, exists := hc.nodeQueues[nodeAddr]; exists {
		return queue, nil
	}

	// Create new queue
	sanitizedAddr := sanitizeNodeAddr(nodeAddr)
	nodeRoot := filepath.Join(hc.root, sanitizedAddr)

	nodeQueue, err := newHandoffNodeQueue(nodeAddr, nodeRoot, hc.fileSystem, hc.l)
	if err != nil {
		return nil, fmt.Errorf("failed to create node queue: %w", err)
	}

	hc.nodeQueues[nodeAddr] = nodeQueue
	return nodeQueue, nil
}

// listPendingForNode returns all pending parts with their types for a specific node.
func (hc *handoffController) listPendingForNode(nodeAddr string) ([]partTypePair, error) {
	hc.mu.RLock()
	defer hc.mu.RUnlock()

	nodeQueue, exists := hc.nodeQueues[nodeAddr]
	if !exists {
		return nil, nil // No queue means no pending parts
	}

	return nodeQueue.listPending()
}

// getPartPath returns the path to a specific part type directory in a node's handoff queue.
func (hc *handoffController) getPartPath(nodeAddr string, key handoffPartKey, partType string) string {
	hc.mu.RLock()
	defer hc.mu.RUnlock()

	nodeQueue, exists := hc.nodeQueues[nodeAddr]
	if !exists {
		return ""
	}

	return nodeQueue.getPartTypePath(key, partType)
}

// getPartMetadata returns the handoff metadata for a specific part type.
func (hc *handoffController) getPartMetadata(nodeAddr string, key handoffPartKey, partType string) (*handoffMetadata, error) {
	hc.mu.RLock()
	defer hc.mu.RUnlock()

	nodeQueue, exists := hc.nodeQueues[nodeAddr]
	if !exists {
		return nil, fmt.Errorf("node queue not found for %s", nodeAddr)
	}

	return nodeQueue.getMetadata(key, partType)
}

// completeSend removes a specific part type from a node's handoff queue after successful delivery.
func (hc *handoffController) completeSend(nodeAddr string, key handoffPartKey, partType string) error {
	// Get part size before removing
	var partSize uint64
	meta, err := hc.getPartMetadata(nodeAddr, key, partType)
	if err == nil && meta.PartSizeBytes > 0 {
		partSize = meta.PartSizeBytes
	}

	hc.mu.RLock()
	nodeQueue, exists := hc.nodeQueues[nodeAddr]
	hc.mu.RUnlock()

	if !exists {
		return fmt.Errorf("node queue not found for %s", nodeAddr)
	}

	if err := nodeQueue.complete(key, partType); err != nil {
		return err
	}

	// Update total size after successful removal
	if partSize > 0 {
		hc.updateTotalSize(-int64(partSize))
	}

	return nil
}

// getNodeQueueSize returns the total size of pending parts for a specific node.
func (hc *handoffController) getNodeQueueSize(nodeAddr string) (uint64, error) {
	hc.mu.RLock()
	defer hc.mu.RUnlock()

	nodeQueue, exists := hc.nodeQueues[nodeAddr]
	if !exists {
		return 0, nil
	}

	return nodeQueue.size()
}

// getAllNodeQueues returns a snapshot of all node addresses with handoff queues.
func (hc *handoffController) getAllNodeQueues() []string {
	hc.mu.RLock()
	defer hc.mu.RUnlock()

	nodes := make([]string, 0, len(hc.nodeQueues))
	for nodeAddr := range hc.nodeQueues {
		nodes = append(nodes, nodeAddr)
	}

	return nodes
}

// partInfo contains information about a part to be enqueued.
type partInfo struct {
	path    string
	group   string
	partID  uint64
	shardID common.ShardID
}

// calculateOfflineNodes returns the list of offline nodes responsible for the shard.
func (hc *handoffController) calculateOfflineNodes(onlineNodes []string, group string, shardID common.ShardID) []string {
	offlineNodes, _ := hc.nodesOutsideSync(onlineNodes, group, shardID)
	return offlineNodes
}

// nodesOutsideSync returns the nodes responsible for the shard that are not among onlineNodes: the offline ones and the
// connected ones. A node is connected but not online if it came back after the sync had looked up its targets, or if the
// loss of another node moved the shard away from it. There are no connected ones if the owners of the shard are unknown,
// since most of the configured nodes are not meant to have its parts.
func (hc *handoffController) nodesOutsideSync(onlineNodes []string, group string, shardID common.ShardID) ([]string, []string) {
	if hc == nil {
		return nil, nil
	}

	onlineSet := make(map[string]struct{}, len(onlineNodes))
	for _, node := range onlineNodes {
		onlineSet[node] = struct{}{}
	}

	// Ask the client instead of the polled status: a node that has just gone down still looks healthy there,
	// and its parts of that moment would be lost to it.
	healthySet := make(map[string]struct{})
	if hc.tire2Client != nil {
		for _, node := range hc.tire2Client.HealthyNodes() {
			healthySet[node] = struct{}{}
		}
	}

	candidates, _, known := hc.nodesForShard(group, uint32(shardID))
	seen := make(map[string]struct{}, len(candidates))
	var offlineNodes, connectedNodes []string
	for _, node := range candidates {
		if _, dup := seen[node]; dup {
			continue
		}
		seen[node] = struct{}{}
		// Online nodes are delivered by the syncer.
		if _, isOnline := onlineSet[node]; isOnline {
			continue
		}
		if _, isHealthy := healthySet[node]; !isHealthy {
			offlineNodes = append(offlineNodes, node)
		} else if known {
			connectedNodes = append(connectedNodes, node)
		}
	}

	return offlineNodes, connectedNodes
}

// isNodeConnected tells whether the client has a connection to a node right now.
func (hc *handoffController) isNodeConnected(node string) bool {
	return hc.tire2Client != nil && slices.Contains(hc.tire2Client.HealthyNodes(), node)
}

// enqueueForOfflineNodes enqueues the provided core and sidx parts for the offline nodes that own the shard, and for the
// other candidates of delivery. A part is queued only for as many nodes as it lacks copies.
func (hc *handoffController) enqueueForOfflineNodes(
	offlineNodes []string,
	coreParts []partInfo,
	sidxParts map[string][]partInfo,
	delivery *partDelivery,
) error {
	if hc == nil || (len(offlineNodes) == 0 && !delivery.hasCandidates()) {
		return nil
	}

	var copies int
	group, shardID, hasShardInfo := extractShardDetails(coreParts, sidxParts)
	if hasShardInfo {
		offlineNodes, copies = hc.filterNodesForShard(offlineNodes, group, shardID)
	}

	// The secondary indexes of a part are queued with it: a data node cannot use them on their own.
	sidxSources := hc.newSidxSources(sidxParts)

	// Track enqueue statistics
	totalEnqueued := 0
	var lastErr error

	for _, coreInfo := range coreParts {
		missing := copies - len(delivery.holders(coreInfo.partID))
		candidates := delivery.handoffCandidates(coreInfo.partID, offlineNodes)
		if missing <= 0 || len(candidates) == 0 {
			continue
		}
		sources := append([]handoffSource{hc.newSource(PartTypeCore, coreInfo.path)}, sidxSources[coreInfo.partID]...)
		enqueued, err := hc.enqueueCopies(candidates, missing, coreInfo, sources)
		if err != nil {
			lastErr = err
		}
		totalEnqueued += enqueued
	}
	if totalEnqueued == 0 {
		return lastErr
	}

	// Log summary
	hc.l.Info().
		Strs("offlineOwners", offlineNodes).
		Str("group", group).
		Uint32("shardID", shardID).
		Int("partsEnqueued", totalEnqueued).
		Msg("enqueued parts for offline nodes")

	return lastErr
}

// newSidxSources describes the secondary indexes to enqueue, by part ID.
func (hc *handoffController) newSidxSources(sidxParts map[string][]partInfo) map[uint64][]handoffSource {
	sources := make(map[uint64][]handoffSource)
	for sidxName, parts := range sidxParts {
		for _, sidxInfo := range parts {
			sources[sidxInfo.partID] = append(sources[sidxInfo.partID], hc.newSource(sidxName, sidxInfo.path))
		}
	}
	return sources
}

// enqueueCopies queues a part for the first nodes that take it, until the given number of copies is queued. It returns
// how many are, and the last error.
func (hc *handoffController) enqueueCopies(nodes []string, copies int, part partInfo, sources []handoffSource) (int, error) {
	key := handoffPartKey{Group: part.group, PartID: part.partID, ShardID: uint32(part.shardID)}
	enqueued := 0
	var lastErr error
	for _, nodeAddr := range nodes {
		if enqueued == copies {
			break
		}
		if err := hc.enqueuePartForNode(nodeAddr, key, sources); err != nil {
			hc.l.Warn().Err(err).
				Str("node", nodeAddr).
				Uint64("partID", part.partID).
				Msg("failed to enqueue part")
			lastErr = err
			continue
		}
		enqueued++
	}
	return enqueued, lastErr
}

func extractShardDetails(coreParts []partInfo, sidxParts map[string][]partInfo) (string, uint32, bool) {
	if len(coreParts) > 0 {
		return coreParts[0].group, uint32(coreParts[0].shardID), true
	}
	for _, parts := range sidxParts {
		if len(parts) == 0 {
			continue
		}
		return parts[0].group, uint32(parts[0].shardID), true
	}
	return "", 0, false
}

// nodesForShard returns the nodes that own a shard, the number of copies it must have, and whether the owners are known.
// If they are not, every configured node counts as one. If the number of copies is unknown too, each of them must have a
// copy, so that a part is rather queued without need than lost to a node.
func (hc *handoffController) nodesForShard(group string, shardID uint32) ([]string, int, bool) {
	if hc == nil {
		return nil, 0, false
	}
	if hc.resolveShardAssignments == nil {
		return hc.allDataNodes, len(hc.allDataNodes), false
	}
	nodes, copies, err := hc.resolveShardAssignments(group, shardID)
	if err != nil {
		if hc.l != nil {
			hc.l.Warn().
				Err(err).
				Str("group", group).
				Uint32("shardID", shardID).
				Msg("failed to resolve shard assignments, using configured node list")
		}
		if copies <= 0 {
			copies = len(hc.allDataNodes)
		}
		return hc.allDataNodes, copies, false
	}
	if len(nodes) == 0 {
		return hc.allDataNodes, copies, false
	}
	return nodes, copies, true
}

// filterNodesForShard returns the distinct nodes that own a shard and the number of copies it must have.
func (hc *handoffController) filterNodesForShard(nodes []string, group string, shardID uint32) ([]string, int) {
	candidates, copies, _ := hc.nodesForShard(group, shardID)
	if len(candidates) == 0 {
		return nil, copies
	}
	candidateSet := make(map[string]struct{}, len(candidates))
	for _, node := range candidates {
		candidateSet[node] = struct{}{}
	}
	filtered := make([]string, 0, len(nodes))
	seen := make(map[string]struct{}, len(nodes))
	for _, node := range nodes {
		if _, already := seen[node]; already {
			continue
		}
		seen[node] = struct{}{}
		if _, ok := candidateSet[node]; ok {
			filtered = append(filtered, node)
		}
	}
	return filtered, copies
}

func (hc *handoffController) deletePartsByGroup(group string) {
	hc.mu.Lock()
	defer hc.mu.Unlock()

	var totalRemoved int
	for nodeAddr, nodeQueue := range hc.nodeQueues {
		pending, listErr := nodeQueue.listPending()
		if listErr != nil {
			hc.l.Warn().Err(listErr).Str("node", nodeAddr).Msg("failed to list pending parts for group cleanup")
			continue
		}
		for _, ptp := range pending {
			meta, metaErr := nodeQueue.getMetadata(ptp.handoffPartKey, ptp.PartType)
			if metaErr != nil {
				hc.l.Warn().Err(metaErr).
					Str("node", nodeAddr).
					Uint64("partID", ptp.PartID).
					Str("partType", ptp.PartType).
					Msg("failed to read metadata during group cleanup")
				continue
			}
			if meta.Group != group {
				continue
			}
			if completeErr := nodeQueue.complete(ptp.handoffPartKey, ptp.PartType); completeErr != nil {
				hc.l.Warn().Err(completeErr).
					Str("node", nodeAddr).
					Uint64("partID", ptp.PartID).
					Str("partType", ptp.PartType).
					Msg("failed to remove part during group cleanup")
				continue
			}
			if meta.PartSizeBytes > 0 {
				hc.updateTotalSize(-int64(meta.PartSizeBytes))
			}
			totalRemoved++
		}
	}
	if totalRemoved > 0 {
		hc.l.Info().
			Str("group", group).
			Int("removedParts", totalRemoved).
			Msg("cleaned up handoff parts for deleted group")
	}
}

// close closes the handoff controller.
func (hc *handoffController) close() error {
	// Stop the monitor
	if hc.stopMonitor != nil {
		close(hc.stopMonitor)
		hc.monitorWg.Wait()
	}

	// Stop the replay worker. Cancel the worker context first so any
	// in-flight sendPartToNode unblocks, then close the channel to break
	// the loop, then wait for the goroutine to exit.
	if hc.replayCancel != nil {
		hc.replayCancel()
	}
	if hc.replayStopChan != nil {
		close(hc.replayStopChan)
		hc.replayWg.Wait()
	}

	hc.mu.Lock()
	defer hc.mu.Unlock()

	// Clear node queues
	hc.nodeQueues = nil

	// Clear in-flight tracking
	hc.inFlightSends = nil

	return nil
}

// getTotalSize returns the current total size across all node queues.
func (hc *handoffController) getTotalSize() uint64 {
	hc.sizeMu.RLock()
	defer hc.sizeMu.RUnlock()
	return hc.currentTotalSize
}

// stats returns handoff statistics including part count and total size.
func (hc *handoffController) stats() (partCount int64, totalSize int64) {
	hc.mu.RLock()
	defer hc.mu.RUnlock()
	var count int64
	for _, nodeQueue := range hc.nodeQueues {
		pending, listErr := nodeQueue.listPending()
		if listErr != nil {
			continue
		}
		count += int64(len(pending))
	}
	return count, int64(hc.getTotalSize())
}

// tryReserveSize atomically checks and reserves the given size if within the limit.
// Returns true and increments currentTotalSize if the size can be reserved.
// Returns false if adding partSize would exceed maxTotalSizeBytes.
// Callers must call updateTotalSize(-int64(partSize)) to release on failure.
func (hc *handoffController) tryReserveSize(partSize uint64) bool {
	hc.sizeMu.Lock()
	defer hc.sizeMu.Unlock()
	if hc.maxTotalSizeBytes > 0 && hc.currentTotalSize+partSize > hc.maxTotalSizeBytes {
		return false
	}
	hc.currentTotalSize += partSize
	return true
}

// readPartSizeFromMetadata reads the CompressedSizeBytes from the part's metadata file.
func (hc *handoffController) readPartSizeFromMetadata(sourcePath, partType string) uint64 {
	var metadataPath string

	// Core parts use metadata.json, sidx parts use manifest.json
	if partType == PartTypeCore {
		metadataPath = filepath.Join(sourcePath, metadataFilename) // "metadata.json"
	} else {
		metadataPath = filepath.Join(sourcePath, "manifest.json")
	}

	// Read metadata file
	data, err := hc.fileSystem.Read(metadataPath)
	if err != nil {
		hc.l.Warn().Err(err).Str("path", metadataPath).Msg("failed to read metadata file")
		return 0
	}

	// Parse metadata to get CompressedSizeBytes
	var metadata struct {
		CompressedSizeBytes uint64 `json:"compressedSizeBytes"`
	}
	if err := json.Unmarshal(data, &metadata); err != nil {
		hc.l.Warn().Err(err).Str("path", metadataPath).Msg("failed to parse metadata")
		return 0
	}

	return metadata.CompressedSizeBytes
}

// updateTotalSize atomically updates the current total size.
func (hc *handoffController) updateTotalSize(delta int64) {
	hc.sizeMu.Lock()
	defer hc.sizeMu.Unlock()

	if delta > 0 {
		// Enqueue: add to total
		hc.currentTotalSize += uint64(delta)
	} else if delta < 0 {
		// Complete: subtract from total with underflow check
		toSubtract := uint64(-delta)
		if toSubtract > hc.currentTotalSize {
			hc.l.Warn().
				Uint64("current", hc.currentTotalSize).
				Uint64("toSubtract", toSubtract).
				Msg("attempted to subtract more than current size, resetting to 0")
			hc.currentTotalSize = 0
		} else {
			hc.currentTotalSize -= toSubtract
		}
	}
}

// sanitizeNodeAddr converts a node address to a safe directory name.
// It replaces colons and other special characters with underscores.
func sanitizeNodeAddr(addr string) string {
	// Replace common special characters
	sanitized := strings.ReplaceAll(addr, ":", "_")
	sanitized = strings.ReplaceAll(sanitized, "/", "_")
	sanitized = strings.ReplaceAll(sanitized, "\\", "_")
	return sanitized
}

// startMonitor starts the background node status monitoring goroutine.
func (hc *handoffController) startMonitor() {
	if hc.tire2Client == nil || len(hc.allDataNodes) == 0 {
		hc.l.Info().Msg("node status monitor disabled (no tire2 client or data nodes)")
		return
	}

	// Initialize healthy nodes from tire2 client
	currentHealthy := hc.tire2Client.HealthyNodes()
	for _, node := range currentHealthy {
		hc.healthyNodes[node] = struct{}{}
	}

	hc.monitorWg.Add(2)

	// Goroutine 1: Periodic polling
	run.GoOrDie(context.Background(), "trace.handoff.poll-node-status", hc.l, func(_ context.Context) {
		hc.pollNodeStatus()
	})

	// Goroutine 2: Handle status changes
	run.GoOrDie(context.Background(), "trace.handoff.status-changes", hc.l, func(_ context.Context) {
		hc.handleStatusChanges()
	})

	hc.l.Info().
		Int("dataNodes", len(hc.allDataNodes)).
		Dur("checkInterval", hc.checkInterval).
		Msg("node status monitor started")
}

// pollNodeStatus periodically polls the pub client for healthy nodes.
func (hc *handoffController) pollNodeStatus() {
	defer hc.monitorWg.Done()

	ticker := time.NewTicker(hc.checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			hc.checkAndNotifyStatusChanges()
		case <-hc.stopMonitor:
			return
		}
	}
}

// checkAndNotifyStatusChanges compares current vs previous health status.
func (hc *handoffController) checkAndNotifyStatusChanges() {
	if hc.tire2Client == nil {
		return
	}

	currentHealthy := hc.tire2Client.HealthyNodes()
	currentHealthySet := make(map[string]struct{})
	for _, node := range currentHealthy {
		currentHealthySet[node] = struct{}{}
	}

	hc.mu.Lock()
	previousHealthy := hc.healthyNodes
	hc.healthyNodes = currentHealthySet
	hc.mu.Unlock()

	// Detect nodes that came online (in current but not in previous)
	for node := range currentHealthySet {
		if _, wasHealthy := previousHealthy[node]; !wasHealthy {
			select {
			case hc.statusChangeChan <- nodeStatusChange{nodeName: node, isOnline: true}:
				hc.l.Info().Str("node", node).Msg("detected node coming online")
			default:
				hc.l.Warn().Str("node", node).Msg("status change channel full")
			}
		}
	}

	// Detect nodes that went offline (in previous but not in current)
	for node := range previousHealthy {
		if _, isHealthy := currentHealthySet[node]; !isHealthy {
			select {
			case hc.statusChangeChan <- nodeStatusChange{nodeName: node, isOnline: false}:
				hc.l.Info().Str("node", node).Msg("detected node going offline")
			default:
				hc.l.Warn().Str("node", node).Msg("status change channel full")
			}
		}
	}
}

// handleStatusChanges processes node status changes.
func (hc *handoffController) handleStatusChanges() {
	defer hc.monitorWg.Done()

	for {
		select {
		case change := <-hc.statusChangeChan:
			if change.isOnline {
				hc.onNodeOnline(change.nodeName)
			} else {
				hc.onNodeOffline(change.nodeName)
			}
		case <-hc.stopMonitor:
			return
		}
	}
}

// onNodeOnline handles a node coming online.
func (hc *handoffController) onNodeOnline(nodeName string) {
	hc.mu.RLock()
	_, hasQueue := hc.nodeQueues[nodeName]
	hc.mu.RUnlock()

	if !hasQueue {
		hc.l.Debug().Str("node", nodeName).Msg("node online but no handoff queue")
		return
	}

	// Trigger replay for this node
	select {
	case hc.replayTriggerChan <- nodeName:
		hc.l.Info().Str("node", nodeName).Msg("triggered replay for recovered node")
	default:
		hc.l.Warn().Str("node", nodeName).Msg("replay trigger channel full")
	}
}

// onNodeOffline handles a node going offline.
func (hc *handoffController) onNodeOffline(nodeName string) {
	hc.l.Info().Str("node", nodeName).Msg("node went offline")
	// No immediate action needed - syncer will detect send failures
}

// isNodeHealthy checks if a specific node is currently healthy.
func (hc *handoffController) isNodeHealthy(nodeName string) bool {
	hc.mu.RLock()
	defer hc.mu.RUnlock()
	_, healthy := hc.healthyNodes[nodeName]
	return healthy
}

// startReplayWorker starts the background replay worker goroutine.
func (hc *handoffController) startReplayWorker() {
	if hc.tire2Client == nil {
		hc.l.Info().Msg("replay worker disabled (no tire2 client)")
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	hc.replayCancel = cancel

	hc.replayWg.Add(1)
	run.GoOrDie(ctx, "trace.handoff.replay-worker", hc.l, func(workerCtx context.Context) {
		hc.replayWorkerLoop(workerCtx)
	})

	hc.l.Info().
		Int("batchSize", hc.replayBatchSize).
		Dur("pollInterval", hc.replayPollInterval).
		Msg("replay worker started")
}

// replayWorkerLoop is the main replay worker loop.
func (hc *handoffController) replayWorkerLoop(ctx context.Context) {
	defer hc.replayWg.Done()

	ticker := time.NewTicker(hc.replayPollInterval)
	defer ticker.Stop()

	// Track nodes that have been triggered for replay
	triggeredNodes := make(map[string]struct{})

	for {
		select {
		case nodeAddr := <-hc.replayTriggerChan:
			// Node came online, mark for immediate processing
			triggeredNodes[nodeAddr] = struct{}{}
			hc.l.Debug().Str("node", nodeAddr).Msg("node marked for replay")

		case <-ticker.C:
			// Periodic check for work
			nodesWithWork := hc.getNodesWithPendingParts()

			// Process triggered nodes first, then round-robin through all nodes with work
			nodesToProcess := make([]string, 0, len(triggeredNodes)+len(nodesWithWork))
			for node := range triggeredNodes {
				nodesToProcess = append(nodesToProcess, node)
			}
			for _, node := range nodesWithWork {
				if _, alreadyTriggered := triggeredNodes[node]; !alreadyTriggered {
					nodesToProcess = append(nodesToProcess, node)
				}
			}

			// Process each node with pending parts (round-robin)
			for _, nodeAddr := range nodesToProcess {
				select {
				case <-hc.replayStopChan:
					return
				default:
				}

				// Check if node is healthy
				if !hc.isNodeHealthy(nodeAddr) {
					continue
				}

				// Process a batch for this node
				processed, err := hc.replayBatchForNode(ctx, nodeAddr, hc.replayBatchSize)
				if err != nil {
					hc.l.Warn().Err(err).Str("node", nodeAddr).Msg("replay batch failed")
				}

				// If we processed parts successfully, remove from triggered list
				if processed > 0 {
					delete(triggeredNodes, nodeAddr)
				}

				// If node has no more pending parts, remove from triggered list
				pending, _ := hc.listPendingForNode(nodeAddr)
				if len(pending) == 0 {
					delete(triggeredNodes, nodeAddr)
				}
			}

		case <-hc.replayStopChan:
			return
		}
	}
}

// replayBatchForNode processes a batch of parts for a specific node. Each batch continues after the last one and starts
// over at the end of the queue, so parts that the node keeps rejecting stay queued without blocking the others.
// Returns the number of parts successfully replayed and any error.
func (hc *handoffController) replayBatchForNode(ctx context.Context, nodeAddr string, maxParts int) (int, error) {
	// Get pending parts for this node
	pending, err := hc.listPendingForNode(nodeAddr)
	if err != nil {
		return 0, fmt.Errorf("failed to list pending parts: %w", err)
	}

	if len(pending) == 0 {
		return 0, nil
	}

	// A part travels with its secondary indexes, so the batch counts parts and not part types
	parts := hc.nextReplayParts(nodeAddr, groupPendingParts(pending), maxParts)

	successCount := 0

	for _, part := range parts {
		if ctx.Err() != nil {
			return successCount, fmt.Errorf("stopped replaying parts: %w", ctx.Err())
		}
		hc.setReplayCursor(nodeAddr, part.key)

		// Check if already in-flight
		if hc.isInFlight(nodeAddr, part.key) {
			hc.l.Debug().
				Str("node", nodeAddr).
				Uint64("partID", part.key.PartID).
				Msg("skipping in-flight part")
			continue
		}

		hc.markInFlight(nodeAddr, part.key, true)
		replayErr := hc.replayPart(ctx, nodeAddr, part)
		hc.markInFlight(nodeAddr, part.key, false)
		if replayErr != nil {
			hc.l.Warn().Err(replayErr).
				Str("node", nodeAddr).
				Str("group", part.key.Group).
				Uint32("shardID", part.key.ShardID).
				Uint64("partID", part.key.PartID).
				Strs("partTypes", part.partTypes).
				Msg("failed to replay part")
			continue
		}

		successCount++
	}

	return successCount, nil
}

// nextReplayParts returns up to maxParts of the sorted parts, beginning after the one that was tried last.
func (hc *handoffController) nextReplayParts(nodeAddr string, parts []pendingPart, maxParts int) []pendingPart {
	hc.mu.RLock()
	cursor, ok := hc.replayCursors[nodeAddr]
	hc.mu.RUnlock()
	if ok {
		next := slices.IndexFunc(parts, func(part pendingPart) bool { return part.key.compare(cursor) > 0 })
		if next > 0 {
			parts = slices.Concat(parts[next:], parts[:next])
		}
	}
	return parts[:min(len(parts), maxParts)]
}

func (hc *handoffController) setReplayCursor(nodeAddr string, key handoffPartKey) {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	hc.replayCursors[nodeAddr] = key
}

// pendingPart is a part in a handoff queue with all its types, the core part first.
type pendingPart struct {
	partTypes []string
	key       handoffPartKey
}

// groupPendingParts gathers the types of each part and keeps the order of the parts.
func groupPendingParts(pending []partTypePair) []pendingPart {
	var parts []pendingPart
	index := make(map[handoffPartKey]int, len(pending))
	for _, ptp := range pending {
		i, ok := index[ptp.handoffPartKey]
		if !ok {
			i = len(parts)
			index[ptp.handoffPartKey] = i
			parts = append(parts, pendingPart{key: ptp.handoffPartKey})
		}
		if ptp.PartType == PartTypeCore {
			parts[i].partTypes = append([]string{PartTypeCore}, parts[i].partTypes...)
			continue
		}
		parts[i].partTypes = append(parts[i].partTypes, ptp.PartType)
	}
	return parts
}

// replayPart sends a part and its secondary indexes to a node in one session, because the node gives up
// indexes that arrive without their core part, and then removes them from the queue.
func (hc *handoffController) replayPart(ctx context.Context, nodeAddr string, part pendingPart) error {
	if part.partTypes[0] != PartTypeCore {
		// Left by an earlier version, which sent and removed each type on its own, or by an interrupted completePart.
		hc.l.Warn().
			Str("node", nodeAddr).
			Uint64("partID", part.key.PartID).
			Strs("partTypes", part.partTypes).
			Msg("dropping queued secondary indexes without a core part")
		return hc.completePart(nodeAddr, part)
	}

	streamingParts := make([]queue.StreamingPartData, 0, len(part.partTypes))
	for _, partType := range part.partTypes {
		streamingPart, release, err := hc.readPartFromHandoff(nodeAddr, part.key, partType)
		if err != nil {
			return fmt.Errorf("failed to read part type %s from handoff: %w", partType, err)
		}
		defer release()
		streamingParts = append(streamingParts, *streamingPart)
	}

	if err := hc.sendSeriesDocs(ctx, nodeAddr, part.key, streamingParts[0].MinTimestamp); err != nil {
		return err
	}
	if err := hc.sendPartsToNode(ctx, nodeAddr, streamingParts); err != nil {
		return err
	}
	if err := hc.completePart(nodeAddr, part); err != nil {
		return err
	}

	hc.l.Info().
		Str("node", nodeAddr).
		Str("group", part.key.Group).
		Uint32("shardID", part.key.ShardID).
		Uint64("partID", part.key.PartID).
		Strs("partTypes", part.partTypes).
		Msg("successfully replayed part")
	return nil
}

// sendSeriesDocs sends the series documents saved in a queued core part to a node. The write path publishes them
// only to the nodes that are up, and a node can't resolve the series of its secondary indexes without them.
// Inserting a document that exists is a no-op, so they may be sent again when the replay is retried.
func (hc *handoffController) sendSeriesDocs(ctx context.Context, nodeAddr string, key handoffPartKey, minTimestamp int64) error {
	docsPath := filepath.Join(hc.getPartPath(nodeAddr, key, PartTypeCore), seriesMetadataFilename)
	docs, err := hc.fileSystem.Read(docsPath)
	if err != nil {
		var fsErr *fs.FileSystemError
		if errors.As(err, &fsErr) && fsErr.Code == fs.IsNotExistError {
			return nil
		}
		return fmt.Errorf("failed to read series documents from handoff: %w", err)
	}
	return publishSeriesDocs(ctx, hc.tire2Client, nodeAddr, key.Group, minTimestamp, docs)
}

// completePart removes all types of a part from a node's handoff queue. The core part goes first: if a
// crash interrupts this, the indexes left behind are dropped, while a core part would be sent without them.
func (hc *handoffController) completePart(nodeAddr string, part pendingPart) error {
	for _, partType := range part.partTypes {
		if err := hc.completeSend(nodeAddr, part.key, partType); err != nil {
			return fmt.Errorf("failed to mark part as complete: %w", err)
		}
	}
	return nil
}

// markInFlight marks a part as being sent (or removes the mark).
func (hc *handoffController) markInFlight(nodeAddr string, key handoffPartKey, inFlight bool) {
	hc.inFlightMu.Lock()
	defer hc.inFlightMu.Unlock()

	if inFlight {
		// Add to in-flight set
		if hc.inFlightSends[nodeAddr] == nil {
			hc.inFlightSends[nodeAddr] = make(map[handoffPartKey]struct{})
		}
		hc.inFlightSends[nodeAddr][key] = struct{}{}
	} else {
		// Remove from in-flight set
		if nodeSet, exists := hc.inFlightSends[nodeAddr]; exists {
			delete(nodeSet, key)
			if len(nodeSet) == 0 {
				delete(hc.inFlightSends, nodeAddr)
			}
		}
	}
}

// isInFlight checks if a part is currently being sent to a node.
func (hc *handoffController) isInFlight(nodeAddr string, key handoffPartKey) bool {
	hc.inFlightMu.RLock()
	defer hc.inFlightMu.RUnlock()

	if nodeSet, exists := hc.inFlightSends[nodeAddr]; exists {
		_, inFlight := nodeSet[key]
		return inFlight
	}
	return false
}

// getNodesWithPendingParts returns all node addresses that have pending parts in their queues.
func (hc *handoffController) getNodesWithPendingParts() []string {
	hc.mu.RLock()
	defer hc.mu.RUnlock()

	var nodes []string
	for nodeAddr, queue := range hc.nodeQueues {
		pending, _ := queue.listPending()
		if len(pending) > 0 {
			nodes = append(nodes, nodeAddr)
		}
	}

	return nodes
}

// readPartFromHandoff reads a part from the handoff queue and prepares it for sending.
func (hc *handoffController) readPartFromHandoff(nodeAddr string, key handoffPartKey, partType string) (*queue.StreamingPartData, func(), error) {
	// Get the path to the hard-linked part
	partPath := hc.getPartPath(nodeAddr, key, partType)
	if partPath == "" {
		return nil, func() {}, fmt.Errorf("part not found in handoff queue")
	}

	// Get the metadata for this part
	meta, err := hc.getPartMetadata(nodeAddr, key, partType)
	if err != nil {
		return nil, func() {}, fmt.Errorf("failed to get part metadata: %w", err)
	}

	// Read files directly from the filesystem (both core and sidx parts)
	entries := hc.fileSystem.ReadDir(partPath)
	var files []queue.FileInfo
	var buffers []*bytes.Buffer

	for _, entry := range entries {
		if entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
			continue
		}

		streamName, include := mapStreamingFileName(partType, entry.Name())
		if !include {
			continue
		}

		filePath := filepath.Join(partPath, entry.Name())
		data, err := hc.fileSystem.Read(filePath)
		if err != nil {
			hc.l.Warn().Err(err).Str("file", entry.Name()).Msg("failed to read file")
			continue
		}

		// Create a buffer and use its sequential reader
		buf := bigValuePool.Generate()
		buf.Buf = append(buf.Buf[:0], data...)
		buffers = append(buffers, buf)

		files = append(files, queue.FileInfo{
			Name:   streamName,
			Reader: buf.SequentialRead(),
		})
	}

	if len(files) == 0 {
		for _, buf := range buffers {
			bigValuePool.Release(buf)
		}
		return nil, func() {}, fmt.Errorf("no files found in part directory")
	}

	// Create streaming part data
	streamingPart := &queue.StreamingPartData{
		ID:       key.PartID,
		Group:    meta.Group,
		ShardID:  meta.ShardID,
		Topic:    data.TopicTracePartSync.String(),
		Files:    files,
		PartType: partType,
	}

	release := func() {
		for _, buf := range buffers {
			bigValuePool.Release(buf)
		}
	}

	// For core parts, read additional metadata from metadata.json.
	if partType == PartTypeCore {
		metadataPath := filepath.Join(partPath, metadataFilename)
		metadataBytes, readErr := hc.fileSystem.Read(metadataPath)
		if readErr != nil {
			release()
			return nil, func() {}, fmt.Errorf("failed to read %s: %w", metadataFilename, readErr)
		}
		var pm partMetadata
		if parseErr := json.Unmarshal(metadataBytes, &pm); parseErr != nil {
			release()
			return nil, func() {}, fmt.Errorf("failed to parse %s: %w", metadataFilename, parseErr)
		}
		streamingPart.CompressedSizeBytes = pm.CompressedSizeBytes
		streamingPart.UncompressedSizeBytes = pm.UncompressedSpanSizeBytes
		streamingPart.TotalCount = pm.TotalCount
		streamingPart.BlocksCount = pm.BlocksCount
		streamingPart.MinTimestamp = pm.MinTimestamp
		streamingPart.MaxTimestamp = pm.MaxTimestamp
	} else {
		// For sidx parts, read manifest.json and populate timestamps using the same
		// fallback logic as streaming sync: MinTimestamp pointer → SegmentID legacy → warn.
		manifestPath := filepath.Join(partPath, "manifest.json")
		manifestBytes, readErr := hc.fileSystem.Read(manifestPath)
		if readErr != nil {
			release()
			return nil, func() {}, fmt.Errorf("failed to read manifest.json: %w", readErr)
		}
		var pm struct {
			MinTimestamp          *int64 `json:"minTimestamp,omitempty"`
			MaxTimestamp          *int64 `json:"maxTimestamp,omitempty"`
			CompressedSizeBytes   uint64 `json:"compressedSizeBytes"`
			UncompressedSizeBytes uint64 `json:"uncompressedSizeBytes"`
			TotalCount            uint64 `json:"totalCount"`
			BlocksCount           uint64 `json:"blocksCount"`
			MinKey                int64  `json:"minKey"`
			MaxKey                int64  `json:"maxKey"`
			SegmentID             int64  `json:"segmentID"`
		}
		if parseErr := json.Unmarshal(manifestBytes, &pm); parseErr != nil {
			release()
			return nil, func() {}, fmt.Errorf("failed to parse manifest.json: %w", parseErr)
		}
		streamingPart.CompressedSizeBytes = pm.CompressedSizeBytes
		streamingPart.UncompressedSizeBytes = pm.UncompressedSizeBytes
		streamingPart.TotalCount = pm.TotalCount
		streamingPart.BlocksCount = pm.BlocksCount
		streamingPart.MinKey = pm.MinKey
		streamingPart.MaxKey = pm.MaxKey
		switch {
		case pm.MinTimestamp != nil:
			streamingPart.MinTimestamp = *pm.MinTimestamp
		case pm.SegmentID > 0:
			streamingPart.MinTimestamp = pm.SegmentID
		default:
			release()
			return nil, func() {}, fmt.Errorf("sidx part %d has no valid timestamp (MinTimestamp=nil, SegmentID=0)", key.PartID)
		}
		if pm.MaxTimestamp != nil {
			streamingPart.MaxTimestamp = *pm.MaxTimestamp
		} else {
			streamingPart.MaxTimestamp = streamingPart.MinTimestamp
		}
	}

	return streamingPart, release, nil
}

func mapStreamingFileName(partType, fileName string) (string, bool) {
	if partType == PartTypeCore {
		switch fileName {
		case primaryFilename:
			return tracePrimaryName, true
		case spansFilename:
			return traceSpansName, true
		case metaFilename:
			return traceMetaName, true
		case traceIDFilterFilename, tagTypeFilename:
			return fileName, true
		case metadataFilename:
			return "", false
		}

		if strings.HasSuffix(fileName, tagsFilenameExt) {
			tagName := strings.TrimSuffix(fileName, tagsFilenameExt)
			return traceTagsPrefix + tagName, true
		}
		if strings.HasSuffix(fileName, tagsMetadataFilenameExt) {
			tagName := strings.TrimSuffix(fileName, tagsMetadataFilenameExt)
			return traceTagMetadataPrefix + tagName, true
		}

		return "", false
	}

	switch fileName {
	case sidx.SidxPrimaryName + ".bin":
		return sidx.SidxPrimaryName, true
	case sidx.SidxDataName + ".bin":
		return sidx.SidxDataName, true
	case sidx.SidxKeysName + ".bin":
		return sidx.SidxKeysName, true
	case sidx.SidxMetaName + ".bin":
		return sidx.SidxMetaName, true
	case "manifest.json":
		return "", false
	}

	if strings.HasSuffix(fileName, ".td") {
		tagName := strings.TrimSuffix(fileName, ".td")
		return sidx.TagDataPrefix + tagName, true
	}
	if strings.HasSuffix(fileName, ".tm") {
		tagName := strings.TrimSuffix(fileName, ".tm")
		return sidx.TagMetadataPrefix + tagName, true
	}
	if strings.HasSuffix(fileName, ".tf") {
		tagName := strings.TrimSuffix(fileName, ".tf")
		return sidx.TagFilterPrefix + tagName, true
	}

	return "", false
}

// sendPartsToNode sends the types of one part to a node in a single ChunkedSyncClient session.
func (hc *handoffController) sendPartsToNode(ctx context.Context, nodeAddr string, streamingParts []queue.StreamingPartData) error {
	// Create chunked sync client
	chunkedClient, err := hc.tire2Client.NewChunkedSyncClient(nodeAddr, 1024*1024)
	if err != nil {
		return fmt.Errorf("failed to create chunked sync client: %w", err)
	}
	defer chunkedClient.Close()

	result, err := chunkedClient.SyncStreamingParts(ctx, streamingParts)
	if err != nil {
		return fmt.Errorf("failed to sync streaming parts: %w", err)
	}

	// The client reports success as long as one of the parts arrived
	if !result.Success || len(result.FailedParts) > 0 {
		return fmt.Errorf("sync failed: %v", result.FailedParts)
	}

	hc.l.Debug().
		Str("node", nodeAddr).
		Int("parts", len(streamingParts)).
		Str("session", result.SessionID).
		Uint64("bytes", result.TotalBytes).
		Msg("part sent successfully during replay")

	return nil
}
