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
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/liaison/grpc"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/node"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
)

// recordingSyncClient records which parts each sync session carried.
type recordingSyncClient struct {
	publishErr error
	healthy    []string
	failed     []queue.FailedPart
	sessions   [][]string
	published  []bus.Message
	mu         sync.Mutex
}

// publishedFuture is the response to a message a fake client accepted.
type publishedFuture struct{}

func (publishedFuture) Get() (bus.Message, error) { return bus.Message{}, nil }

func (publishedFuture) GetAll() ([]bus.Message, error) { return nil, nil }

func (c *recordingSyncClient) Publish(_ context.Context, _ bus.Topic, messages ...bus.Message) (bus.Future, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.publishErr != nil {
		return nil, c.publishErr
	}
	c.published = append(c.published, messages...)
	return publishedFuture{}, nil
}

func (c *recordingSyncClient) HealthyNodes() []string { return c.healthy }

func (c *recordingSyncClient) NewChunkedSyncClient(string, uint32) (queue.ChunkedSyncClient, error) {
	return c, nil
}

func (c *recordingSyncClient) SyncStreamingParts(_ context.Context, parts []queue.StreamingPartData) (*queue.SyncResult, error) {
	partTypes := make([]string, 0, len(parts))
	for i := range parts {
		partTypes = append(partTypes, parts[i].PartType)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sessions = append(c.sessions, partTypes)
	return &queue.SyncResult{Success: true, PartsCount: uint32(len(parts)), FailedParts: c.failed}, nil
}

func (c *recordingSyncClient) Close() error { return nil }

// TestHandoffRegression_OfflineOwnerIsDetected wires the controller the way liaison.PreRun and
// queueSupplier.OpenDB do: the syncer's node list comes from the active nodes of the selector, and the
// controller's shard owners from the configured ones too. A shard owner that leaves the active nodes
// must be offline.
func TestHandoffRegression_OfflineOwnerIsDetected(t *testing.T) {
	tempDir, fileSystem, l := setupHandoffTest(t)
	const (
		group  = "group1"
		copies = 2
	)
	dataNodes := []string{"node1", "node2", "node3"}

	pipeline := queue.NewMockClient(gomock.NewController(t))
	pipeline.EXPECT().Register(gomock.Any(), gomock.Any()).AnyTimes()
	sel := node.NewRoundRobinSelector("test", nil)
	groupHandler, ok := sel.(interface{ OnAddOrUpdate(schema.Metadata) })
	require.True(t, ok)
	groupHandler.OnAddOrUpdate(schema.Metadata{
		TypeMeta: schema.TypeMeta{Kind: schema.KindGroup, Name: group},
		Spec: &commonv1.Group{
			Metadata:     &commonv1.Metadata{Name: group},
			Catalog:      commonv1.Catalog_CATALOG_TRACE,
			ResourceOpts: &commonv1.ResourceOpts{ShardNum: 1, Replicas: copies - 1},
		},
	})
	for _, name := range dataNodes {
		sel.AddNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: name}})
	}
	registry := grpc.NewClusterNodeRegistry(data.TopicTracePartSync, pipeline, sel)

	owners, err := registry.LocateAll(group, 0, copies)
	require.NoError(t, err)
	require.Equal(t, []string{"node1", "node2"}, owners)

	// The connection manager reports node2 inactive, which removes it from the selector.
	sel.RemoveNode(&databasev1.Node{Metadata: &commonv1.Metadata{Name: "node2"}})
	client := &recordingSyncClient{healthy: []string{"node1", "node3"}}
	hc, err := newHandoffController(fileSystem, tempDir, client, dataNodes, 0, l,
		func(group string, shardID uint32) ([]string, int, error) {
			shardOwners, ownersErr := sel.Owners(group, shardID, copies, dataNodes)
			return shardOwners, copies, ownersErr
		})
	require.NoError(t, err)
	defer hc.close()

	syncerNodes, err := registry.LocateAll(group, 0, copies)
	require.NoError(t, err)
	require.Equal(t, []string{"node2"}, hc.calculateOfflineNodes(syncerNodes, group, common.ShardID(0)),
		"the shard owner that went offline must get the part through handoff")
}

// TestHandoffRegression_PartIDsOfShardsDoNotCollide queues the same part ID for two shards. Every
// shard's write queue numbers its parts on its own, while one controller serves all of them.
func TestHandoffRegression_PartIDsOfShardsDoNotCollide(t *testing.T) {
	tempDir, fileSystem, l := setupHandoffTest(t)
	hc, err := newHandoffController(fileSystem, tempDir, nil, []string{testNodeAddrPrimary}, 0, l, nil)
	require.NoError(t, err)
	defer hc.close()

	const partID = uint64(1)
	for shardID := uint32(0); shardID < 2; shardID++ {
		root := filepath.Join(tempDir, "source", partName(uint64(shardID)))
		fileSystem.MkdirIfNotExist(root, storage.DirPerm)
		sourcePath := createTestPart(t, fileSystem, root, partID)
		require.NoError(t, hc.enqueueForNode(testNodeAddrPrimary, partID, PartTypeCore, sourcePath, "group1", shardID))
	}

	pending, err := hc.listPendingForNode(testNodeAddrPrimary)
	require.NoError(t, err)
	require.Len(t, pending, 2, "both shards reported a successful enqueue, so both parts must be queued")
}

// TestHandoffRegression_ReplaySendsIndexWithCorePart checks that a part and its secondary index
// travel in one session: the data node discards a session that carries only index parts.
func TestHandoffRegression_ReplaySendsIndexWithCorePart(t *testing.T) {
	tempDir, fileSystem, l := setupHandoffTest(t)
	client := &recordingSyncClient{healthy: []string{testNodeAddrPrimary}}
	hc, err := newHandoffController(fileSystem, tempDir, client, []string{testNodeAddrPrimary}, 0, l, nil)
	require.NoError(t, err)
	defer hc.close()

	const (
		partID    = uint64(1)
		indexName = "duration"
	)
	coreRoot := filepath.Join(tempDir, "source", "core")
	indexRoot := filepath.Join(tempDir, "source", "sidx")
	fileSystem.MkdirIfNotExist(coreRoot, storage.DirPerm)
	fileSystem.MkdirIfNotExist(indexRoot, storage.DirPerm)
	corePath := createTestPart(t, fileSystem, coreRoot, partID)
	indexPath := createTestSidxPart(t, fileSystem, indexRoot, partID, []byte(`{"minTimestamp":1000,"maxTimestamp":2000}`))
	require.NoError(t, hc.enqueueForNode(testNodeAddrPrimary, partID, PartTypeCore, corePath, "group1", 0))
	require.NoError(t, hc.enqueueForNode(testNodeAddrPrimary, partID, indexName, indexPath, "group1", 0))

	_, err = hc.replayBatchForNode(context.Background(), testNodeAddrPrimary, 10)
	require.NoError(t, err)

	client.mu.Lock()
	defer client.mu.Unlock()
	require.Len(t, client.sessions, 1, "a part and its index must be sent in one session")
	require.ElementsMatch(t, []string{PartTypeCore, indexName}, client.sessions[0])
}

// handoffFixture is a part with one secondary index, each with the size its metadata records.
type handoffFixture struct {
	core handoffSource
	sidx handoffSource
}

const (
	fixturePartID   = uint64(1)
	fixtureCoreSize = uint64(3 * megabyte)
	fixtureSidxSize = uint64(2 * megabyte)
)

func newHandoffFixture(t *testing.T, fileSystem fs.FileSystem, root string) handoffFixture {
	t.Helper()
	coreRoot := filepath.Join(root, "source", "core")
	indexRoot := filepath.Join(root, "source", "sidx")
	fileSystem.MkdirIfNotExist(coreRoot, storage.DirPerm)
	fileSystem.MkdirIfNotExist(indexRoot, storage.DirPerm)
	corePath := createTestPart(t, fileSystem, coreRoot, fixturePartID)
	require.NoError(t, os.WriteFile(filepath.Join(corePath, metadataFilename),
		[]byte(fmt.Sprintf(`{"totalCount":1,"compressedSizeBytes":%d}`, fixtureCoreSize)), 0o600))
	indexPath := createTestSidxPart(t, fileSystem, indexRoot, fixturePartID,
		[]byte(fmt.Sprintf(`{"minTimestamp":1000,"maxTimestamp":2000,"compressedSizeBytes":%d}`, fixtureSidxSize)))
	return handoffFixture{
		core: handoffSource{partType: PartTypeCore, path: corePath, sizeBytes: fixtureCoreSize},
		sidx: handoffSource{partType: "duration", path: indexPath, sizeBytes: fixtureSidxSize},
	}
}

func (f handoffFixture) enqueue(hc *handoffController) error {
	return hc.enqueueForOfflineNodes([]string{testNodeAddrPrimary},
		[]partInfo{{partID: fixturePartID, path: f.core.path, group: "group1"}},
		map[string][]partInfo{f.sidx.partType: {{partID: fixturePartID, path: f.sidx.path, group: "group1"}}}, nil)
}

// TestHandoffController_NodeThatJustWentDownIsOffline covers the time until the next status poll.
func TestHandoffController_NodeThatJustWentDownIsOffline(t *testing.T) {
	tempDir, fileSystem, l := setupHandoffTest(t)
	nodes := []string{testNodeAddrPrimary, testNodeAddrSecondary}
	client := newSimpleMockClient(nodes)
	hc, err := newHandoffController(fileSystem, tempDir, client, nodes, 0, l, nil)
	require.NoError(t, err)
	defer hc.close()

	client.mu.Lock()
	client.healthyNodes = []string{testNodeAddrPrimary}
	client.mu.Unlock()

	require.Equal(t, []string{testNodeAddrSecondary},
		hc.calculateOfflineNodes([]string{testNodeAddrPrimary}, "group1", common.ShardID(0)))
}

// TestHandoffController_PartsOfGroupsDoNotCollide queues the same part ID for the same shard of two groups.
func TestHandoffController_PartsOfGroupsDoNotCollide(t *testing.T) {
	tempDir, fileSystem, l := setupHandoffTest(t)
	hc, err := newHandoffController(fileSystem, tempDir, nil, []string{testNodeAddrPrimary}, 0, l, nil)
	require.NoError(t, err)
	defer hc.close()

	fixture := newHandoffFixture(t, fileSystem, tempDir)
	for _, group := range []string{"group1", "group2"} {
		require.NoError(t, hc.enqueueForNode(testNodeAddrPrimary, fixturePartID, PartTypeCore, fixture.core.path, group, 0))
	}
	require.Equal(t, 2*fixtureCoreSize, hc.getTotalSize())

	hc.deletePartsByGroup("group1")

	pending, err := hc.listPendingForNode(testNodeAddrPrimary)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	require.Equal(t, "group2", pending[0].Group)
	require.Equal(t, fixtureCoreSize, hc.getTotalSize())
}

// TestHandoffController_PartIsQueuedWholeOrNotAtAll has room for a core part but not for its index.
func TestHandoffController_PartIsQueuedWholeOrNotAtAll(t *testing.T) {
	tempDir, fileSystem, l := setupHandoffTest(t)
	hc, err := newHandoffController(fileSystem, tempDir, nil, []string{testNodeAddrPrimary}, fixtureCoreSize, l, nil)
	require.NoError(t, err)
	defer hc.close()

	require.ErrorContains(t, newHandoffFixture(t, fileSystem, tempDir).enqueue(hc), "handoff queue full")

	pending, err := hc.listPendingForNode(testNodeAddrPrimary)
	require.NoError(t, err)
	require.Empty(t, pending)
	require.Zero(t, hc.getTotalSize())
}

// TestHandoffController_EnqueueTwiceCountsOnce queues a part again, as a sync that is retried does.
func TestHandoffController_EnqueueTwiceCountsOnce(t *testing.T) {
	tempDir, fileSystem, l := setupHandoffTest(t)
	hc, err := newHandoffController(fileSystem, tempDir, nil, []string{testNodeAddrPrimary}, 0, l, nil)
	require.NoError(t, err)
	defer hc.close()

	fixture := newHandoffFixture(t, fileSystem, tempDir)
	require.NoError(t, fixture.enqueue(hc))
	require.NoError(t, fixture.enqueue(hc))

	pending, err := hc.listPendingForNode(testNodeAddrPrimary)
	require.NoError(t, err)
	require.Len(t, pending, 2)
	require.Equal(t, fixtureCoreSize+fixtureSidxSize, hc.getTotalSize())
}

// TestHandoffController_FailedPartStaysQueued replays to a node that reports a failed part in a
// session that succeeded otherwise.
func TestHandoffController_FailedPartStaysQueued(t *testing.T) {
	tempDir, fileSystem, l := setupHandoffTest(t)
	client := &recordingSyncClient{failed: []queue.FailedPart{{PartID: "1", Error: "disk full"}}}
	hc, err := newHandoffController(fileSystem, tempDir, client, []string{testNodeAddrPrimary}, 0, l, nil)
	require.NoError(t, err)
	defer hc.close()

	require.NoError(t, newHandoffFixture(t, fileSystem, tempDir).enqueue(hc))
	replayed, err := hc.replayBatchForNode(context.Background(), testNodeAddrPrimary, 10)
	require.NoError(t, err)
	require.Zero(t, replayed)

	pending, err := hc.listPendingForNode(testNodeAddrPrimary)
	require.NoError(t, err)
	require.Len(t, pending, 2)
}

// TestHandoffController_ReplaySendsSeriesDocs replays a part that carries series documents. The write path
// didn't send them to the node, and the node can't resolve the series of the index without them.
func TestHandoffController_ReplaySendsSeriesDocs(t *testing.T) {
	tempDir, fileSystem, l := setupHandoffTest(t)
	client := &recordingSyncClient{publishErr: errors.New("group is not loaded")}
	hc, err := newHandoffController(fileSystem, tempDir, client, []string{testNodeAddrPrimary}, 0, l, nil)
	require.NoError(t, err)
	defer hc.close()

	docs, err := index.Documents{{DocID: 7, EntityValues: []byte("service")}}.Marshal()
	require.NoError(t, err)
	fixture := newHandoffFixture(t, fileSystem, tempDir)
	require.NoError(t, os.WriteFile(filepath.Join(fixture.core.path, metadataFilename), []byte(`{"totalCount":1,"minTimestamp":1000}`), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(fixture.core.path, seriesMetadataFilename), docs, 0o600))
	require.NoError(t, fixture.enqueue(hc))

	replayed, err := hc.replayBatchForNode(context.Background(), testNodeAddrPrimary, 10)
	require.NoError(t, err)
	require.Zero(t, replayed)
	require.Empty(t, client.sessions, "the part must wait for its series documents")
	pending, err := hc.listPendingForNode(testNodeAddrPrimary)
	require.NoError(t, err)
	require.Len(t, pending, 2)

	client.mu.Lock()
	client.publishErr = nil
	client.mu.Unlock()
	replayed, err = hc.replayBatchForNode(context.Background(), testNodeAddrPrimary, 10)
	require.NoError(t, err)
	require.Equal(t, 1, replayed)
	require.Len(t, client.sessions, 1)
	require.Len(t, client.published, 1)
	require.Equal(t, testNodeAddrPrimary, client.published[0].Node())
	require.Equal(t, encodeSeriesIndexMessage("group1", 1000, docs), client.published[0].Data())
}

// TestMergeKeepsSeriesDocs merges a part in memory with a flushed one, and with one that has no documents.
func TestMergeKeepsSeriesDocs(t *testing.T) {
	tempDir, fileSystem, l := setupHandoffTest(t)
	newPart := func(id uint64, flushed bool, docs index.Documents) *partWrapper {
		mp := generateMemPart()
		mp.mustInitFromTraces(tsTS1)
		mp.partMetadata.ID = id
		if len(docs) > 0 {
			content, err := docs.Marshal()
			require.NoError(t, err)
			_, err = mp.seriesMetadata.Write(content)
			require.NoError(t, err)
		}
		if !flushed {
			return newPartWrapper(mp, openMemPart(mp))
		}
		defer releaseMemPart(mp)
		mp.mustFlush(fileSystem, partPath(tempDir, id))
		return newPartWrapper(nil, mustOpenFilePart(id, tempDir, fileSystem))
	}
	first, second, third := index.Document{DocID: 1, EntityValues: []byte("a")},
		index.Document{DocID: 2, EntityValues: []byte("b")}, index.Document{DocID: 3, EntityValues: []byte("c")}
	withDocs := []*partWrapper{
		newPart(1, false, index.Documents{first, second}),
		newPart(2, true, index.Documents{second, third}),
	}
	withoutDocs := []*partWrapper{newPart(3, false, nil), newPart(4, true, nil)}
	defer func() {
		for _, pw := range append(withDocs, withoutDocs...) {
			pw.decRef()
		}
	}()

	tst := &tsTable{pm: protector.Nop{}, l: l}
	closeCh := make(chan struct{})
	defer close(closeCh)
	merged, _, err := tst.mergeParts(fileSystem, closeCh, append(withDocs[:2:2], withoutDocs[0]), 100, tempDir, nil, nil)
	require.NoError(t, err)
	defer merged.decRef()
	require.NotNil(t, merged.p.seriesMetadata)
	docs, err := readSeriesDocs(merged.p.seriesMetadata)
	require.NoError(t, err)
	got := make(map[uint64]string, len(docs))
	for i := range docs {
		got[docs[i].DocID] = string(docs[i].EntityValues)
	}
	require.Len(t, docs, 3)
	require.Equal(t, map[uint64]string{1: "a", 2: "b", 3: "c"}, got)

	plain, _, err := tst.mergeParts(fileSystem, closeCh, withoutDocs, 101, tempDir, nil, nil)
	require.NoError(t, err)
	defer plain.decRef()
	require.Nil(t, plain.p.seriesMetadata)
}

// writeQueueFixture opens the write queues of a liaison whose only healthy data node is testNodeAddrPrimary.
type writeQueueFixture struct {
	fileSystem fs.FileSystem
	l          *logger.Logger
	hc         *handoffController
	root       string
}

func (f *writeQueueFixture) open(t *testing.T, offlineNodes ...string) {
	t.Helper()
	var err error
	f.hc, err = newHandoffController(f.fileSystem, f.root, &recordingSyncClient{healthy: []string{testNodeAddrPrimary}},
		append([]string{testNodeAddrPrimary}, offlineNodes...), 0, f.l, nil)
	require.NoError(t, err)
}

func (f *writeQueueFixture) openShard(t *testing.T, group string, shardID common.ShardID, nodes ...string) *tsTable {
	t.Helper()
	client := queue.NewMockClient(gomock.NewController(t))
	client.EXPECT().NewChunkedSyncClient(gomock.Any(), gomock.Any()).Return(&mockChunkedSyncClient{}, nil).AnyTimes()
	root := filepath.Join(f.root, group, fmt.Sprintf("shard-%d", shardID))
	f.fileSystem.MkdirIfNotExist(filepath.Dir(root), storage.DirPerm)
	f.fileSystem.MkdirIfNotExist(root, storage.DirPerm)
	tst, err := newWriteQueue(f.fileSystem, root, common.Position{}, f.l,
		option{tire2Client: client, protector: protector.Nop{}, syncInterval: 10 * time.Millisecond}, nil,
		group, shardID, func() []string { return nodes }, f.hc)
	require.NoError(t, err)
	return tst
}

// tracesWithSpans returns traces with the given number of spans, at least 3.
func tracesWithSpans(spans int) *traces {
	return generateHugeTraces(spans - 2)
}

// waitForLocalParts waits until the write queue holds the given number of parts, all of them on disk.
func waitForLocalParts(t *testing.T, tst *tsTable, want int) {
	t.Helper()
	require.Eventually(t, func() bool {
		snp := tst.currentSnapshot()
		if snp == nil {
			return false
		}
		defer snp.decRef()
		for _, pw := range snp.parts {
			if pw.mp != nil {
				return false
			}
		}
		return len(snp.parts) == want
	}, flags.EventuallyTimeout, 10*time.Millisecond)
}

// queuedCounts returns the number of spans in each core part queued for a node, by shard. The tests write
// a different number each time to tell the parts apart.
func (f *writeQueueFixture) queuedCounts(t *testing.T, node string) map[string][]int {
	t.Helper()
	pending, err := f.hc.listPendingForNode(node)
	require.NoError(t, err)
	counts := make(map[string][]int)
	for _, ptp := range pending {
		if ptp.PartType != PartTypeCore {
			continue
		}
		var pm partMetadata
		pm.mustReadMetadata(f.fileSystem, f.hc.getPartPath(node, ptp.handoffPartKey, PartTypeCore))
		shard := fmt.Sprintf("%s-%d", ptp.Group, ptp.ShardID)
		counts[shard] = append(counts[shard], int(pm.TotalCount))
	}
	return counts
}

// TestHandoffController_RestartDoesNotReusePartIDs restarts the liaison after its write queues are synced and
// empty, so nothing in them tells which part IDs are still waiting in the handoff queue.
func TestHandoffController_RestartDoesNotReusePartIDs(t *testing.T) {
	tempDir, fileSystem, l := setupHandoffTest(t)
	const otherOffline = "node3.example.com:17912"
	f := &writeQueueFixture{fileSystem: fileSystem, l: l, root: tempDir}
	shards := []struct {
		group   string
		shardID common.ShardID
	}{{"group1", 0}, {"group1", 1}, {"group2", 0}}

	spans := 2
	want := make(map[string][]int)
	for restart := range 4 {
		f.open(t, testNodeAddrSecondary, otherOffline)
		if restart == 2 {
			// The queue of one node is partly replayed: the other still holds all the parts.
			replayed, err := f.hc.replayBatchForNode(context.Background(), testNodeAddrSecondary, 4)
			require.NoError(t, err)
			require.Equal(t, 4, replayed)
		}
		for _, shard := range shards {
			spans++
			tst := f.openShard(t, shard.group, shard.shardID, testNodeAddrPrimary)
			tst.mustAddTraces(tracesWithSpans(spans), nil)
			waitForLocalParts(t, tst, 0)
			require.NoError(t, tst.Close())
			name := fmt.Sprintf("%s-%d", shard.group, shard.shardID)
			want[name] = append(want[name], spans)
		}
		require.Equal(t, want, f.queuedCounts(t, otherOffline), "after %d restarts", restart)
		if restart < 3 {
			require.NoError(t, f.hc.close())
		}
	}
	// Parts 1 to 3 and the first of the second round are gone.
	require.Equal(t, map[string][]int{"group1-0": {9, 12}, "group1-1": {7, 10, 13}, "group2-0": {8, 11, 14}},
		f.queuedCounts(t, testNodeAddrSecondary))
	require.NoError(t, f.hc.close())
}

// TestHandoffController_RetryAfterRestartIsNotQueuedTwice stops the liaison after it queued a part and before it
// removed the part from the write queue, so the part is synced again.
func TestHandoffController_RetryAfterRestartIsNotQueuedTwice(t *testing.T) {
	tempDir, fileSystem, l := setupHandoffTest(t)
	const group = "group1"
	f := &writeQueueFixture{fileSystem: fileSystem, l: l, root: tempDir}
	f.open(t, testNodeAddrSecondary)
	tst := f.openShard(t, group, 0) // Without a node the part isn't synced and stays.
	tst.mustAddTraces(tracesWithSpans(3), nil)
	waitForLocalParts(t, tst, 1)
	snp := tst.currentSnapshot()
	parts, partIDs := tst.collectPartsToSync(snp)
	tst.enqueueForOfflineNodes([]string{testNodeAddrSecondary}, parts, partIDs, nil)
	snp.decRef()
	require.Equal(t, map[string][]int{"group1-0": {3}}, f.queuedCounts(t, testNodeAddrSecondary))
	queuedSize := f.hc.getTotalSize()
	require.NoError(t, tst.Close())
	require.NoError(t, f.hc.close())

	f.open(t, testNodeAddrSecondary)
	defer f.hc.close()
	tst = f.openShard(t, group, 0, testNodeAddrPrimary)
	waitForLocalParts(t, tst, 0)
	require.Equal(t, map[string][]int{"group1-0": {3}}, f.queuedCounts(t, testNodeAddrSecondary))
	require.Equal(t, queuedSize, f.hc.getTotalSize())

	tst.mustAddTraces(tracesWithSpans(4), nil)
	waitForLocalParts(t, tst, 0)
	require.NoError(t, tst.Close())
	require.Equal(t, map[string][]int{"group1-0": {3, 4}}, f.queuedCounts(t, testNodeAddrSecondary))
}

// TestHandoffController_ReplaysQueueOfEarlierVersion loads a queue with the <fixturePartID>/<partType> layout. In
// it the core part of shard 0 met an index of shard 1, whose own core part was lost to the collision.
func TestHandoffController_ReplaysQueueOfEarlierVersion(t *testing.T) {
	tempDir, fileSystem, l := setupHandoffTest(t)
	fixture := newHandoffFixture(t, fileSystem, tempDir)
	nodeRoot := filepath.Join(tempDir, "handoff", "nodes", sanitizeNodeAddr(testNodeAddrPrimary))
	require.NoError(t, os.MkdirAll(nodeRoot, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(nodeRoot, nodeInfoFilename), []byte(testNodeAddrPrimary), 0o600))
	// What a crash left behind while a part was added.
	require.NoError(t, os.MkdirAll(filepath.Join(nodeRoot, handoffStagingDirname, PartTypeCore), 0o755))
	for _, queued := range []struct {
		partType string
		source   handoffSource
		shardID  uint32
	}{
		{partType: PartTypeCore, source: fixture.core},
		{partType: "duration", source: fixture.sidx},
		{partType: "latency", source: fixture.sidx, shardID: 1},
	} {
		dir := filepath.Join(nodeRoot, partName(fixturePartID), queued.partType)
		require.NoError(t, copyPartDirectory(fileSystem, queued.source.path, dir))
		meta, err := json.Marshal(&handoffMetadata{
			Group: "group1", PartType: queued.partType, PartSizeBytes: queued.source.sizeBytes, ShardID: queued.shardID,
		})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, handoffMetaFilename), meta, 0o600))
	}

	client := &recordingSyncClient{}
	hc, err := newHandoffController(fileSystem, tempDir, client, []string{testNodeAddrPrimary}, 0, l, nil)
	require.NoError(t, err)
	defer hc.close()
	require.Equal(t, fixtureCoreSize+2*fixtureSidxSize, hc.getTotalSize())
	require.Equal(t, fixturePartID, hc.maxPartID("group1", 0))
	require.Equal(t, fixturePartID, hc.maxPartID("group1", 1))
	require.Zero(t, hc.maxPartID("group2", 0))

	_, err = hc.replayBatchForNode(context.Background(), testNodeAddrPrimary, 10)
	require.NoError(t, err)

	require.Equal(t, [][]string{{PartTypeCore, "duration"}}, client.sessions)
	require.Zero(t, hc.getTotalSize())
	entries, err := os.ReadDir(nodeRoot)
	require.NoError(t, err)
	require.Len(t, entries, 1, "only the node info may remain")
}
