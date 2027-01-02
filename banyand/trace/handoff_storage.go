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
	"cmp"
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

const (
	handoffMetaFilename = ".handoff_meta"
	nodeInfoFilename    = ".node_info"
	// handoffStagingDirname holds a part while it is added to or removed from a queue, so that a crash
	// never leaves half of it among the pending parts.
	handoffStagingDirname = ".staging.tmp"
)

// handoffMetadata contains metadata for a handoff queue entry.
type handoffMetadata struct {
	Group            string `json:"group"`
	PartType         string `json:"part_type"`
	EnqueueTimestamp int64  `json:"enqueue_timestamp"`
	PartSizeBytes    uint64 `json:"part_size_bytes"`
	ShardID          uint32 `json:"shard_id"`
}

// handoffPartKey identifies a part in the queue of a node. Every shard of every group numbers its parts on
// its own, so a part ID alone does not.
type handoffPartKey struct {
	Group   string
	PartID  uint64
	ShardID uint32
	// legacy marks a part queued by a version that named its directory after the part ID only.
	legacy bool
}

// compare orders the parts of a queue: the oldest of a shard first.
func (k handoffPartKey) compare(other handoffPartKey) int {
	if order := cmp.Or(cmp.Compare(k.PartID, other.PartID), cmp.Compare(k.ShardID, other.ShardID), cmp.Compare(k.Group, other.Group)); order != 0 {
		return order
	}
	switch {
	case k.legacy == other.legacy:
		return 0
	case k.legacy:
		return -1
	default:
		return 1
	}
}

// handoffSource is one part type of a part to enqueue: the core part or one of its secondary indexes.
type handoffSource struct {
	partType  string
	path      string
	sizeBytes uint64
}

// handoffNodeQueue manages the handoff queue for a single data node.
// It uses a per-node directory with hard-linked part directories.
type handoffNodeQueue struct {
	fileSystem fs.FileSystem
	l          *logger.Logger
	nodeAddr   string
	root       string
	mu         sync.RWMutex
}

// newHandoffNodeQueue creates a new handoff queue for a specific node.
func newHandoffNodeQueue(nodeAddr, root string, fileSystem fs.FileSystem, l *logger.Logger) (*handoffNodeQueue, error) {
	if fileSystem == nil {
		return nil, fmt.Errorf("fileSystem is nil")
	}
	if l == nil {
		return nil, fmt.Errorf("logger is nil")
	}
	if nodeAddr == "" {
		return nil, fmt.Errorf("node address is empty")
	}
	if root == "" {
		return nil, fmt.Errorf("queue root path is empty")
	}

	hnq := &handoffNodeQueue{
		nodeAddr:   nodeAddr,
		root:       root,
		fileSystem: fileSystem,
		l:          l,
	}

	// Create node queue directory if it doesn't exist
	fileSystem.MkdirIfNotExist(root, storage.DirPerm)

	// Drop what a crash left half added or half removed
	fileSystem.MustRMAll(hnq.stagingPath())

	// Write node info file to persist the original node address
	if err := hnq.writeNodeInfo(); err != nil {
		l.Warn().Err(err).Msg("failed to write node info")
	}

	return hnq, nil
}

// writeNodeInfo writes the original node address to a metadata file.
func (hnq *handoffNodeQueue) writeNodeInfo() error {
	nodeInfoPath := filepath.Join(hnq.root, nodeInfoFilename)

	// Check if already exists. A crash may have left an empty file, which would hide the queue after a restart.
	if data, err := hnq.fileSystem.Read(nodeInfoPath); err == nil && len(data) > 0 {
		return nil // Already exists
	}

	if _, err := hnq.fileSystem.WriteAtomic([]byte(hnq.nodeAddr), nodeInfoPath, storage.FilePerm); err != nil {
		return fmt.Errorf("failed to create node info file: %w", err)
	}
	return nil
}

// readNodeInfo reads the original node address from the metadata file.
func readNodeInfo(fileSystem fs.FileSystem, root string) (string, error) {
	nodeInfoPath := filepath.Join(root, nodeInfoFilename)
	data, err := fileSystem.Read(nodeInfoPath)
	if err != nil {
		return "", fmt.Errorf("failed to read node info: %w", err)
	}
	return string(data), nil
}

// enqueue adds the given types of a part to the queue by creating hard links and writing metadata, and
// returns the size of those it added. Types that are queued already are skipped. The types show up
// together: a replay never sees a core part whose secondary indexes are still on their way.
// Uses nested structure: <nodeRoot>/<partID>_<shardID>/<group>/<partType>/.
func (hnq *handoffNodeQueue) enqueue(key handoffPartKey, sources []handoffSource) (uint64, error) {
	hnq.mu.Lock()
	defer hnq.mu.Unlock()

	partDir := hnq.getPartDir(key)
	staging := hnq.stagingPath()
	hnq.fileSystem.MustRMAll(staging)
	defer hnq.fileSystem.MustRMAll(staging)

	var addedBytes uint64
	added := make([]string, 0, len(sources))
	for _, source := range sources {
		if hnq.fileSystem.IsExist(filepath.Join(partDir, source.partType)) {
			continue // Already enqueued
		}
		if err := hnq.stage(key, source, filepath.Join(staging, source.partType)); err != nil {
			return 0, err
		}
		added = append(added, source.partType)
		addedBytes += source.sizeBytes
	}
	if len(added) == 0 {
		return 0, nil
	}
	if err := hnq.publish(staging, partDir, added); err != nil {
		return 0, err
	}

	hnq.l.Info().
		Str("node", hnq.nodeAddr).
		Str("group", key.Group).
		Uint32("shardID", key.ShardID).
		Uint64("partId", key.PartID).
		Strs("partTypes", added).
		Str("path", partDir).
		Msg("part enqueued to handoff queue")

	return addedBytes, nil
}

// stage hard-links one part type into dstPath and writes its metadata next to it.
func (hnq *handoffNodeQueue) stage(key handoffPartKey, source handoffSource, dstPath string) error {
	if err := copyPartDirectory(hnq.fileSystem, source.path, dstPath); err != nil {
		return fmt.Errorf("failed to hardlink part: %w", err)
	}
	metaBytes, err := json.Marshal(&handoffMetadata{
		EnqueueTimestamp: time.Now().UnixNano(),
		Group:            key.Group,
		ShardID:          key.ShardID,
		PartType:         source.partType,
		PartSizeBytes:    source.sizeBytes,
	})
	if err != nil {
		return fmt.Errorf("failed to marshal metadata: %w", err)
	}
	if _, err = hnq.fileSystem.WriteAtomic(metaBytes, filepath.Join(dstPath, handoffMetaFilename), storage.FilePerm); err != nil {
		return fmt.Errorf("failed to write metadata: %w", err)
	}
	return nil
}

// publish moves the staged part types to partDir: with a single rename for a part that is not queued yet. The caller
// drops its own copy of the part afterward, so every directory entry on the way to the part is synced.
func (hnq *handoffNodeQueue) publish(staging, partDir string, partTypes []string) error {
	parentDir := filepath.Dir(partDir)
	if err := hnq.fileSystem.MkdirAll(parentDir, storage.DirPerm); err != nil {
		return fmt.Errorf("failed to create part directory: %w", err)
	}
	hnq.fileSystem.SyncPath(hnq.root)
	if !hnq.fileSystem.IsExist(partDir) {
		hnq.fileSystem.SyncPath(staging)
		if err := hnq.fileSystem.Rename(staging, partDir); err != nil {
			return fmt.Errorf("failed to publish part: %w", err)
		}
		hnq.fileSystem.SyncPath(parentDir)
		return nil
	}
	for _, partType := range partTypes {
		if err := hnq.fileSystem.Rename(filepath.Join(staging, partType), filepath.Join(partDir, partType)); err != nil {
			return fmt.Errorf("failed to publish part type %s: %w", partType, err)
		}
	}
	hnq.fileSystem.SyncPath(partDir)
	return nil
}

// partTypePair represents a pending part with its type.
type partTypePair struct {
	PartType string
	handoffPartKey
}

// listPending returns a sorted list of all pending parts with their types.
func (hnq *handoffNodeQueue) listPending() ([]partTypePair, error) {
	hnq.mu.RLock()
	defer hnq.mu.RUnlock()

	entries := hnq.fileSystem.ReadDir(hnq.root)
	var pairs []partTypePair

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}

		// Skip temp directories
		if filepath.Ext(entry.Name()) == ".tmp" {
			continue
		}

		key, err := parsePartDir(entry.Name())
		if err != nil {
			hnq.l.Warn().Err(err).Str("name", entry.Name()).Msg("invalid part directory")
			continue
		}
		if key.legacy {
			pairs = append(pairs, hnq.listLegacyPart(key.PartID)...)
			continue
		}
		for _, groupEntry := range hnq.fileSystem.ReadDir(filepath.Join(hnq.root, entry.Name())) {
			if !groupEntry.IsDir() {
				continue
			}
			key.Group = groupEntry.Name()
			for _, partType := range hnq.listPartTypes(hnq.getPartDir(key)) {
				pairs = append(pairs, partTypePair{handoffPartKey: key, PartType: partType})
			}
		}
	}

	slices.SortFunc(pairs, func(a, b partTypePair) int {
		return cmp.Or(a.compare(b.handoffPartKey), cmp.Compare(a.PartType, b.PartType))
	})

	return pairs, nil
}

// listLegacyPart lists the part types in a directory named after the part ID only. Parts of several shards
// may have met there, so each type belongs to the group and shard that its own metadata names.
func (hnq *handoffNodeQueue) listLegacyPart(partID uint64) []partTypePair {
	partDir := hnq.getPartDir(handoffPartKey{PartID: partID, legacy: true})
	var pairs []partTypePair
	for _, partType := range hnq.listPartTypes(partDir) {
		meta, err := hnq.readMetadata(filepath.Join(partDir, partType))
		if err != nil {
			hnq.l.Warn().Err(err).Uint64("partID", partID).Str("partType", partType).Msg("skipping handoff part without metadata")
			continue
		}
		pairs = append(pairs, partTypePair{
			handoffPartKey: handoffPartKey{Group: meta.Group, PartID: partID, ShardID: meta.ShardID, legacy: true},
			PartType:       partType,
		})
	}
	return pairs
}

func (hnq *handoffNodeQueue) listPartTypes(partDir string) []string {
	var partTypes []string
	for _, entry := range hnq.fileSystem.ReadDir(partDir) {
		if entry.IsDir() {
			partTypes = append(partTypes, entry.Name())
		}
	}
	return partTypes
}

// getMetadata reads the handoff metadata for a specific part type.
func (hnq *handoffNodeQueue) getMetadata(key handoffPartKey, partType string) (*handoffMetadata, error) {
	hnq.mu.RLock()
	defer hnq.mu.RUnlock()

	return hnq.readMetadata(hnq.getPartTypePath(key, partType))
}

func (hnq *handoffNodeQueue) readMetadata(partTypePath string) (*handoffMetadata, error) {
	data, err := hnq.fileSystem.Read(filepath.Join(partTypePath, handoffMetaFilename))
	if err != nil {
		return nil, fmt.Errorf("failed to read metadata: %w", err)
	}

	var meta handoffMetadata
	if err := json.Unmarshal(data, &meta); err != nil {
		return nil, fmt.Errorf("failed to unmarshal metadata: %w", err)
	}

	return &meta, nil
}

func (hnq *handoffNodeQueue) stagingPath() string {
	return filepath.Join(hnq.root, handoffStagingDirname)
}

// getPartDir returns the directory path for a part (contains all part types).
func (hnq *handoffNodeQueue) getPartDir(key handoffPartKey) string {
	if key.legacy {
		return filepath.Join(hnq.root, partName(key.PartID))
	}
	return filepath.Join(hnq.root, fmt.Sprintf("%s_%08x", partName(key.PartID), key.ShardID), key.Group)
}

// getPartTypePath returns the full path to a specific part type directory.
func (hnq *handoffNodeQueue) getPartTypePath(key handoffPartKey, partType string) string {
	return filepath.Join(hnq.getPartDir(key), partType)
}

// complete removes a specific part type from the handoff queue after successful delivery.
func (hnq *handoffNodeQueue) complete(key handoffPartKey, partType string) error {
	hnq.mu.Lock()
	defer hnq.mu.Unlock()

	// Move the part type away first, so that a crash cannot leave it pending with some files missing
	staging := hnq.stagingPath()
	hnq.fileSystem.MustRMAll(staging)
	if err := hnq.fileSystem.Rename(hnq.getPartTypePath(key, partType), staging); err != nil {
		return fmt.Errorf("failed to remove part type %s: %w", partType, err)
	}
	hnq.fileSystem.MustRMAll(staging)

	// Remove the directories that are now empty
	for dir := hnq.getPartDir(key); dir != hnq.root; dir = filepath.Dir(dir) {
		if len(hnq.fileSystem.ReadDir(dir)) > 0 {
			break
		}
		hnq.fileSystem.MustRMAll(dir)
	}

	hnq.l.Info().
		Str("node", hnq.nodeAddr).
		Str("group", key.Group).
		Uint32("shardID", key.ShardID).
		Uint64("partId", key.PartID).
		Str("partType", partType).
		Msg("part type removed from handoff queue")

	return nil
}

// size returns the total size of all pending parts in bytes.
func (hnq *handoffNodeQueue) size() (uint64, error) {
	pending, err := hnq.listPending()
	if err != nil {
		return 0, err
	}

	hnq.mu.RLock()
	defer hnq.mu.RUnlock()

	var totalSize uint64
	for _, ptp := range pending {
		partTypePath := hnq.getPartTypePath(ptp.handoffPartKey, ptp.PartType)
		if !hnq.fileSystem.IsExist(partTypePath) {
			continue // Completed in the meantime
		}
		for _, partFile := range hnq.fileSystem.ReadDir(partTypePath) {
			if partFile.IsDir() {
				continue
			}

			file, err := hnq.fileSystem.OpenFile(filepath.Join(partTypePath, partFile.Name()))
			if err != nil {
				continue // Skip files we can't open
			}
			size, _ := file.Size()
			fs.MustClose(file)
			if size > 0 {
				totalSize += uint64(size)
			}
		}
	}

	return totalSize, nil
}

// copyPartDirectory creates hardlinks from srcDir to dstDir using fs.CreateHardLink.
func copyPartDirectory(fileSystem fs.FileSystem, srcDir, dstDir string) error {
	if err := fileSystem.CreateHardLink(srcDir, dstDir, nil); err != nil {
		return fmt.Errorf("failed to create hardlinks from %s to %s: %w", srcDir, dstDir, err)
	}
	return nil
}

// parsePartID parses a part ID from a hex string directory name.
func parsePartID(name string) (uint64, error) {
	partID, err := strconv.ParseUint(name, 16, 64)
	if err != nil {
		return 0, fmt.Errorf("cannot parse part ID %s: %w", name, err)
	}
	return partID, nil
}

// parsePartDir parses the name of a part directory: "<partID>_<shardID>", or only the part ID in a queue
// written by an earlier version.
func parsePartDir(name string) (handoffPartKey, error) {
	partIDName, shardIDName, hasShard := strings.Cut(name, "_")
	partID, err := parsePartID(partIDName)
	if err != nil {
		return handoffPartKey{}, err
	}
	if !hasShard {
		return handoffPartKey{PartID: partID, legacy: true}, nil
	}
	shardID, err := strconv.ParseUint(shardIDName, 16, 32)
	if err != nil {
		return handoffPartKey{}, fmt.Errorf("cannot parse shard ID %s: %w", shardIDName, err)
	}
	return handoffPartKey{PartID: partID, ShardID: uint32(shardID)}, nil
}
