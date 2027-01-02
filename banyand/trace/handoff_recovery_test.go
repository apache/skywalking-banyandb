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
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/encoding"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/pool"
)

// TestHandoffRecovery_UnreachableStandInIsQueued loses an owner, which moves the shard to other nodes, and then one of
// these. The lost copy can only be restored on that node: the owner that is up is not a target of the sync.
func TestHandoffRecovery_UnreachableStandInIsQueued(t *testing.T) {
	unavailable := func(c *handoffCluster, target string) {
		c.onSync = func(name string, _ int, _ []queue.StreamingPartData) ([]queue.FailedPart, error) {
			if name == target {
				return nil, status.Error(codes.Unavailable, "connection refused")
			}
			return nil, nil
		}
	}
	goesDown := func(c *handoffCluster, target string) {
		c.onSync = func(name string, attempt int, _ []queue.StreamingPartData) ([]queue.FailedPart, error) {
			if name == target && attempt == 1 {
				c.setUp(target, false)
			}
			return nil, nil
		}
	}
	rejectsAndGoesDown := func(c *handoffCluster, target string) {
		c.onSync = func(name string, attempt int, parts []queue.StreamingPartData) ([]queue.FailedPart, error) {
			if name != target {
				return nil, nil
			}
			if attempt == 4 {
				defer c.setUp(target, false)
				return failParts(parts, 3), errors.New("node is stopping")
			}
			return failParts(parts, 3), nil
		}
	}
	for _, tt := range []struct {
		fail     func(c *handoffCluster, target string)
		name     string
		nodes    []string
		replicas uint32
	}{
		{name: "one replica, still looks healthy", replicas: 1, nodes: []string{"a", "b", "c", "d"}, fail: unavailable},
		{name: "one replica, goes down", replicas: 1, nodes: []string{"a", "b", "c", "d"}, fail: goesDown},
		{name: "one replica, rejects the part before it goes down", replicas: 1, nodes: []string{"a", "b", "c", "d"}, fail: rejectsAndGoesDown},
		{name: "no replica, still looks healthy", replicas: 0, nodes: []string{"a", "b", "c"}, fail: unavailable},
		{name: "two replicas, goes down", replicas: 2, nodes: []string{"a", "b", "c", "d", "e"}, fail: goesDown},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			// The shard of group1 starts at the first node and that of group2 at the second.
			c := newHandoffCluster(t, map[string]uint32{"group1": tt.replicas, "group2": tt.replicas}, tt.nodes...)
			copies := int(tt.replicas) + 1
			c.setUp("a", false)
			owners, _, err := c.liaison.shardAssignments("group2", 0)
			require.NoError(t, err)
			targets, err := c.registry.LocateAll("group2", 0, copies)
			require.NoError(t, err)
			standIn := targets[copies-1]
			require.NotContains(t, owners, standIn)
			tt.fail(c, standIn)

			tst := c.openQueue("group2")
			c.write(tst, 3)
			c.waitSynced(tst)
			require.NoError(t, tst.Close())
			for _, name := range tt.nodes {
				var received, queued []int
				switch {
				case name == standIn:
					queued = []int{3}
				case slices.Contains(targets, name):
					received = []int{3}
				}
				require.Equal(t, received, c.received(name), "received by %s", name)
				require.Equal(t, queued, c.queued(name), "queued for %s", name)
			}

			c.mu.Lock()
			c.onSync = nil
			c.mu.Unlock()
			c.recover(standIn)
			require.Equal(t, []int{3}, c.received(standIn))
			require.Zero(t, c.hc.getTotalSize())
		})
	}
}

// TestHandoffRecovery_OfflineOwnerComesBeforeStandIn lacks one copy and has two nodes that could hold it.
func TestHandoffRecovery_OfflineOwnerComesBeforeStandIn(t *testing.T) {
	t.Parallel()
	c := newHandoffCluster(t, map[string]uint32{copiesGroup: 1}, "a", "b", "c")
	c.setUp("b", false)
	c.onSync = func(name string, _ int, _ []queue.StreamingPartData) ([]queue.FailedPart, error) {
		if name == "c" {
			return nil, status.Error(codes.Unavailable, "connection refused")
		}
		return nil, nil
	}
	tst := c.openQueue(copiesGroup)
	c.write(tst, 3)
	c.waitSynced(tst)
	require.NoError(t, tst.Close())
	require.Equal(t, []int{3}, c.queued("b"))
	require.Empty(t, c.queued("c"), "one copy is missing, not two")
}

// TestHandoffRecovery_ReconnectedOwnerIsNotATarget connects an owner right after the sync has looked up its targets. The
// owner is healthy by the time the sync looks for the offline ones, but it doesn't get the part from the sync.
func TestHandoffRecovery_ReconnectedOwnerIsNotATarget(t *testing.T) {
	all := []string{"a", "b", "c", "d"}
	for _, tt := range []struct {
		want     map[string][]int
		name     string
		rejects  string
		targets  []string
		nodes    int
		down     bool
		noGroup  bool
		wantFail bool
	}{
		{name: "too few copies", nodes: 2, targets: []string{"a"}, want: map[string][]int{"a": {3}, "b": {3}}},
		{name: "enough copies", nodes: 3, targets: []string{"a", "c"}, want: map[string][]int{"a": {3}, "c": {3}}},
		{name: "already a target", nodes: 3, targets: []string{"a", "b"}, want: map[string][]int{"a": {3}, "b": {3}}},
		{
			name: "stand-in rejects the part", nodes: 3, targets: []string{"a", "c"}, rejects: "c", wantFail: true,
			want: map[string][]int{"a": {3}, "b": {3}},
		},
		{
			name: "owner rejects the part", nodes: 3, targets: []string{"a", "b"}, rejects: "b", wantFail: true,
			want: map[string][]int{"a": {3}},
		},
		{name: "offline owner comes first", nodes: 4, targets: []string{"c"}, down: true, want: map[string][]int{"a": {3}, "c": {3}}},
		{name: "unknown owners", nodes: 4, targets: []string{"a", "c"}, noGroup: true, want: map[string][]int{"a": {3}, "c": {3}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			nodes := all[:tt.nodes]
			c := newHandoffCluster(t, map[string]uint32{copiesGroup: 1}, nodes...)
			if tt.down {
				c.setUp("a", false)
			}
			if tt.noGroup {
				delete(c.groups, copiesGroup)
			}
			c.onSync = func(name string, _ int, parts []queue.StreamingPartData) ([]queue.FailedPart, error) {
				if name == tt.rejects {
					return failParts(parts, 3), nil
				}
				return nil, nil
			}
			tst := c.openQueueWithNodes(copiesGroup, func() []string { return tt.targets })
			c.write(tst, 3)
			c.waitSynced(tst)
			require.NoError(t, tst.Close())
			failedParts, err := filepath.Glob(filepath.Join(c.root, copiesGroup, "shard-0", storage.FailedPartsDirName, "*"))
			require.NoError(t, err)
			require.Equal(t, tt.wantFail, len(failedParts) > 0)

			got := make(map[string][]int)
			for _, name := range nodes {
				c.recover(name)
				if spans := c.received(name); len(spans) > 0 {
					got[name] = spans
				}
			}
			require.Equal(t, tt.want, got)
		})
	}
}

// TestHandoffRecovery_ReconnectedOwnerGetsSeriesDocs checks that an owner which the sync left out can find the part by its
// indexed tags after the replay.
func TestHandoffRecovery_ReconnectedOwnerGetsSeriesDocs(t *testing.T) {
	t.Parallel()
	c := newHandoffCluster(t, map[string]uint32{copiesGroup: 1}, "a", "b")
	c.setUp("b", false)
	targets, err := c.registry.LocateAll(copiesGroup, 0, 2)
	require.NoError(t, err)
	require.NotContains(t, targets, "b")
	c.setUp("b", true)
	tst := c.openQueueWithNodes(copiesGroup, func() []string { return targets })
	c.writeWithDocs(tst, 3)
	c.waitSynced(tst)
	require.NoError(t, tst.Close())
	c.recover("b")
	c.mu.Lock()
	defer c.mu.Unlock()
	require.Len(t, c.deliveries, 2)
	for i, name := range []string{"a", "b"} {
		require.Equal(t, name, c.deliveries[i].node)
		require.Equal(t, 1, c.deliveries[i].docs, "the documents must come before the part")
	}
}

// TestHandoffRecovery_OwnerBackDuringRetries brings an owner back after the retries of one part are used up. The other
// part gets there with a retry, and the health check at the end finds nothing wrong.
func TestHandoffRecovery_OwnerBackDuringRetries(t *testing.T) {
	for _, tt := range []struct {
		onSync func(c *handoffCluster, attempt int) error
		name   string
	}{
		{name: "before the retries of the other part", onSync: func(c *handoffCluster, attempt int) error {
			switch attempt {
			case 1:
				c.setUp("b", false)
			case 5: // The first attempt with both parts and three retries of one of them are over.
				c.setUp("b", true)
			}
			return nil
		}},
		{name: "while the last retry fails", onSync: func(c *handoffCluster, attempt int) error {
			switch attempt {
			case 1:
				c.setUp("b", false)
			case 4:
				c.setUp("b", true)
				return errors.New("connection reset")
			}
			return nil
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := newHandoffCluster(t, map[string]uint32{copiesGroup: 1}, "a", "b")
			c.onSync = func(name string, attempt int, _ []queue.StreamingPartData) ([]queue.FailedPart, error) {
				if name == "b" {
					return nil, tt.onSync(c, attempt)
				}
				return nil, nil
			}
			tst := c.writeBatch(copiesGroup, 3, 4)
			c.waitSynced(tst)
			require.NoError(t, tst.Close())
			require.Equal(t, []int{3, 4}, c.received("a")[:2], "both parts must be in one batch")

			c.recover("b")
			received := c.received("b")
			slices.Sort(received)
			require.Equal(t, []int{3, 4}, received)
		})
	}
}

// TestHandoffRecovery_MissingClientIsUnreachable has no connection to an owner that the health check lists all the time.
func TestHandoffRecovery_MissingClientIsUnreachable(t *testing.T) {
	t.Parallel()
	c := newHandoffCluster(t, map[string]uint32{copiesGroup: 1}, "a", "b")
	c.onConnect = func(name string) error {
		if name == "b" {
			return fmt.Errorf("no active client for node %s: %w", name, grpchelper.ErrClientNotFound)
		}
		return nil
	}
	tst := c.openQueue(copiesGroup)
	c.write(tst, 3)
	c.waitSynced(tst)
	require.NoError(t, tst.Close())
	require.Equal(t, []int{3}, c.queued("b"))
}

// TestHandoffRecovery_MissingClientLeaksNoReaders syncs a part on disk to a node without a client. It compares a global
// counter, so it must not run in parallel with other tests.
func TestHandoffRecovery_MissingClientLeaksNoReaders(t *testing.T) {
	c := newHandoffCluster(t, map[string]uint32{copiesGroup: 1}, "a")
	noClient := fmt.Errorf("no active client: %w", grpchelper.ErrClientNotFound)
	c.onConnect = func(string) error { return noClient }
	mp := generateMemPart()
	defer releaseMemPart(mp)
	mp.mustInitFromTraces(tracesWithSpans(3))
	mp.mustFlush(c.fileSystem, partPath(c.root, 1))
	pw := newPartWrapper(nil, mustOpenFilePart(1, c.root, c.fileSystem))
	defer pw.decRef()

	const readers = "fs-bufReader"
	before := pool.AllRefsCount()[readers]
	tst := &tsTable{l: c.l, group: copiesGroup, option: option{tire2Client: c.client}}
	_, err := tst.syncPartsToNode(context.Background(), "a", []*part{pw.p}, nil)
	require.ErrorIs(t, err, noClient)
	require.Equal(t, before, pool.AllRefsCount()[readers])
}

// seriesDocs returns documents with IDs from 1 and entity values of the given size.
func seriesDocs(t *testing.T, count, entityBytes int) []byte {
	t.Helper()
	docs := make(index.Documents, count)
	for i := range docs {
		docs[i] = index.Document{DocID: uint64(i + 1), EntityValues: fmt.Appendf(nil, "%0*d", entityBytes, i+1)}
	}
	data, err := docs.Marshal()
	require.NoError(t, err)
	return data
}

// writeWithDocs adds a part with series documents while the write path can't reach any node.
func (c *handoffCluster) writeWithDocs(tst *tsTable, spans int) {
	c.t.Helper()
	tst.mustAddTracesWithSegmentID(tracesWithSpans(spans), 1, nil, seriesDocs(c.t, 2, 10))
}

// TestHandoffRecovery_SeriesDocsComeBeforeThePart syncs a part to nodes that were down when it was written.
func TestHandoffRecovery_SeriesDocsComeBeforeThePart(t *testing.T) {
	for _, tt := range []struct {
		onDocs  func(attempt int) error
		name    string
		down    string
		targets []string
	}{
		{name: "owners", targets: []string{"a", "b"}},
		{name: "stand-in", down: "b", targets: []string{"a", "c"}},
		{name: "documents fail once", targets: []string{"a", "b"}, onDocs: func(attempt int) error {
			if attempt == 1 {
				return errors.New("group is not loaded")
			}
			return nil
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := newHandoffCluster(t, map[string]uint32{copiesGroup: 1}, "a", "b", "c")
			if tt.down != "" {
				c.setUp(tt.down, false)
			}
			var attempts atomic.Int32
			c.onDocs = func(string) error {
				if tt.onDocs == nil {
					return nil
				}
				return tt.onDocs(int(attempts.Add(1)))
			}
			tst := c.openQueue(copiesGroup)
			c.writeWithDocs(tst, 3)
			c.waitSynced(tst)
			require.NoError(t, tst.Close())

			for _, name := range tt.targets {
				require.Equal(t, []int{3}, c.received(name))
				require.Len(t, c.docs[name], 1)
			}
			for _, d := range c.deliveries {
				require.Equal(t, 1, d.docs, "node %s got the part without its documents", d.node)
			}
			require.Zero(t, c.hc.getTotalSize())
		})
	}
}

// TestHandoffRecovery_PartWithoutDocsIsNoCopy never gets the documents to one of the owners.
func TestHandoffRecovery_PartWithoutDocsIsNoCopy(t *testing.T) {
	t.Parallel()
	c := newHandoffCluster(t, map[string]uint32{copiesGroup: 1}, "a", "b")
	c.onDocs = func(name string) error {
		if name == "b" {
			return status.Error(codes.Unavailable, "connection refused")
		}
		return nil
	}
	tst := c.openQueue(copiesGroup)
	c.writeWithDocs(tst, 3)
	c.waitSynced(tst)
	require.NoError(t, tst.Close())
	require.Equal(t, []int{3}, c.received("a"))
	require.Empty(t, c.received("b"))
	require.Equal(t, map[string][]int{"group1-0": {3}}, c.queuedCounts(t, "b"))
}

// replayQueue fills the queue of testNodeAddrPrimary. The queued parts are 1 to parts, each in a group of its own.
func replayQueue(t *testing.T, client queueClient, parts int, docs []byte) *handoffController {
	t.Helper()
	tempDir, fileSystem, l := setupHandoffTest(t)
	hc, err := newHandoffController(fileSystem, tempDir, client, []string{testNodeAddrPrimary}, 0, l, nil)
	require.NoError(t, err)
	for i := range parts {
		require.NoError(t, hc.enqueueForNode(testNodeAddrPrimary, uint64(i+1), PartTypeCore,
			partWithDocs(t, fileSystem, tempDir, uint64(i+1), 1000, docs), fmt.Sprintf("group%d", i+1), 0))
	}
	return hc
}

// partWithDocs creates a core part whose metadata records dataBytes.
func partWithDocs(t *testing.T, fileSystem fs.FileSystem, tempDir string, partID uint64, dataBytes int, docs []byte) string {
	t.Helper()
	root := filepath.Join(tempDir, "source")
	fileSystem.MkdirIfNotExist(root, storage.DirPerm)
	path := createTestPart(t, fileSystem, root, partID)
	require.NoError(t, os.WriteFile(filepath.Join(path, metadataFilename),
		fmt.Appendf(nil, `{"totalCount":1,"minTimestamp":1000,"compressedSizeBytes":%d}`, dataBytes), 0o600))
	if len(docs) > 0 {
		require.NoError(t, os.WriteFile(filepath.Join(path, seriesMetadataFilename), docs, 0o600))
	}
	return path
}

func pendingPartIDs(t *testing.T, hc *handoffController) []uint64 {
	t.Helper()
	pending, err := hc.listPendingForNode(testNodeAddrPrimary)
	require.NoError(t, err)
	var ids []uint64
	for _, part := range groupPendingParts(pending) {
		ids = append(ids, part.key.PartID)
	}
	return ids
}

// scriptedClient is a data node whose answers a test decides.
type scriptedClient struct {
	onPublish func(ctx context.Context) error
	onSync    func(parts []queue.StreamingPartData) []queue.FailedPart
	sent      []uint64
	recordingSyncClient
}

func (c *scriptedClient) Publish(ctx context.Context, topic bus.Topic, messages ...bus.Message) (bus.Future, error) {
	if c.onPublish != nil {
		if err := c.onPublish(ctx); err != nil {
			return nil, err
		}
	}
	return c.recordingSyncClient.Publish(ctx, topic, messages...)
}

func (c *scriptedClient) NewChunkedSyncClient(string, uint32) (queue.ChunkedSyncClient, error) {
	return c, nil
}

func (c *scriptedClient) SyncStreamingParts(_ context.Context, parts []queue.StreamingPartData) (*queue.SyncResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sent = append(c.sent, parts[0].ID)
	var failed []queue.FailedPart
	if c.onSync != nil {
		failed = c.onSync(parts)
	}
	return &queue.SyncResult{Success: true, PartsCount: uint32(len(parts)), FailedParts: failed}, nil
}

// TestHandoffRecovery_ReplayStopsWhenCanceled stops the replay while it sends the documents of the first of ten parts.
func TestHandoffRecovery_ReplayStopsWhenCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client := &scriptedClient{onPublish: func(context.Context) error {
		cancel()
		return nil
	}}
	hc := replayQueue(t, client, 10, seriesDocs(t, 1, 10))
	defer hc.close()
	replayed, _ := hc.replayBatchForNode(ctx, testNodeAddrPrimary, 10)

	require.Len(t, client.published, 1)
	require.LessOrEqual(t, replayed, 1)
	require.Len(t, pendingPartIDs(t, hc), 10-replayed, "only an acknowledged part may leave the queue")
}

// contextClient answers only when it is released or, like the production client, when the context of PublishContext ends.
type contextClient struct {
	waiting  chan struct{}
	released chan struct{}
	recordingSyncClient
	once sync.Once
}

func (c *contextClient) Publish(context.Context, bus.Topic, ...bus.Message) (bus.Future, error) {
	// The production client ignores the context here.
	return c.PublishContext(context.Background(), 0, bus.Topic{}) //nolint:contextcheck // See above.
}

func (c *contextClient) PublishContext(ctx context.Context, _ time.Duration, _ bus.Topic, _ ...bus.Message) (bus.Future, error) {
	c.once.Do(func() { close(c.waiting) })
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.released:
		return nil, errors.New("timed out")
	}
}

// TestHandoffRecovery_CloseInterruptsSeriesDocs closes the controller while a node doesn't answer.
func TestHandoffRecovery_CloseInterruptsSeriesDocs(t *testing.T) {
	client := &contextClient{
		recordingSyncClient: recordingSyncClient{healthy: []string{testNodeAddrPrimary}},
		waiting:             make(chan struct{}), released: make(chan struct{}),
	}
	hc := replayQueue(t, client, 2, seriesDocs(t, 1, 10))
	root, fileSystem, l := filepath.Dir(filepath.Dir(hc.root)), hc.fileSystem, hc.l
	<-client.waiting

	closed := make(chan error, 1)
	go func() { closed <- hc.close() }()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		close(client.released)
		<-closed
		t.Fatal("close waited for the node")
	}

	hc, err := newHandoffController(fileSystem, root, nil, []string{testNodeAddrPrimary}, 0, l, nil)
	require.NoError(t, err)
	defer hc.close()
	require.Equal(t, []uint64{1, 2}, pendingPartIDs(t, hc))
}

// TestHandoffRecovery_ReplaySplitsSeriesDocs replays more documents than a data node takes in one message.
func TestHandoffRecovery_ReplaySplitsSeriesDocs(t *testing.T) {
	const count, receiveLimit = 120_000, 10 << 20
	docs := seriesDocs(t, count, 100)
	require.Greater(t, len(docs), receiveLimit)
	client := &scriptedClient{}
	hc := replayQueue(t, client, 1, docs)
	defer hc.close()

	// The node stops answering after some of the messages, so the next replay sends all of them again.
	calls := 0
	client.onPublish = func(context.Context) error {
		calls++
		if calls == 3 {
			return errors.New("connection reset")
		}
		return nil
	}
	replayed, err := hc.replayBatchForNode(context.Background(), testNodeAddrPrimary, 10)
	require.NoError(t, err)
	require.Zero(t, replayed)
	require.Empty(t, client.sent, "the part must wait for all its documents")
	require.Equal(t, []uint64{1}, pendingPartIDs(t, hc))

	client.published = nil
	replayed, err = hc.replayBatchForNode(context.Background(), testNodeAddrPrimary, 10)
	require.NoError(t, err)
	require.Equal(t, 1, replayed)
	next := uint64(1)
	for _, message := range client.published {
		payload := message.Data().([]byte)
		require.Less(t, len(payload), receiveLimit)
		tail, group, decodeErr := encoding.DecodeBytes(payload)
		require.NoError(t, decodeErr)
		require.Equal(t, "group1", string(group))
		require.Equal(t, int64(1000), encoding.BytesToInt64(tail[:8]))
		var received index.Documents
		require.NoError(t, received.Unmarshal(tail[8:]))
		for i := range received {
			require.Equal(t, next, received[i].DocID)
			next++
		}
	}
	require.Equal(t, uint64(count+1), next)
}

// TestHandoffRecovery_FailingPartsDoNotBlockOthers has more parts that the node rejects than fit in a batch.
func TestHandoffRecovery_FailingPartsDoNotBlockOthers(t *testing.T) {
	client := &scriptedClient{}
	rejected := true
	client.onSync = func(parts []queue.StreamingPartData) []queue.FailedPart {
		if rejected && parts[0].ID <= 10 {
			return []queue.FailedPart{{PartID: strconv.FormatUint(parts[0].ID, 10), Error: "rejected"}}
		}
		return nil
	}
	hc := replayQueue(t, client, 11, nil)
	defer hc.close()
	failing := []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	for range 2 {
		_, err := hc.replayBatchForNode(context.Background(), testNodeAddrPrimary, 10)
		require.NoError(t, err)
	}
	require.Equal(t, failing, pendingPartIDs(t, hc), "only the accepted part may leave the queue")
	require.Len(t, client.sent, 20, "a batch must stay within its limit")

	rejected = false
	_, err := hc.replayBatchForNode(context.Background(), testNodeAddrPrimary, 10)
	require.NoError(t, err)
	require.Empty(t, pendingPartIDs(t, hc), "every rejected part must be tried again")
	require.Zero(t, hc.getTotalSize())
}

// TestHandoffRecovery_LimitCountsSeriesDocs has room for the data of four parts, but for the documents of only one.
func TestHandoffRecovery_LimitCountsSeriesDocs(t *testing.T) {
	const limit, dataBytes = 4 * megabyte, 1 << 10
	tempDir, fileSystem, l := setupHandoffTest(t)
	docs := make([]byte, 3*megabyte)
	client := &scriptedClient{}
	open := func() *handoffController {
		hc, err := newHandoffController(fileSystem, tempDir, client, []string{testNodeAddrPrimary}, limit, l, nil)
		require.NoError(t, err)
		return hc
	}
	hc := open()
	sources := make(map[uint64]string)
	for id := uint64(1); id <= 4; id++ {
		sources[id] = partWithDocs(t, fileSystem, tempDir, id, dataBytes, docs)
		err := hc.enqueueForNode(testNodeAddrPrimary, id, PartTypeCore, sources[id], "group1", 0)
		if id == 1 {
			require.NoError(t, err)
		} else {
			require.ErrorContains(t, err, "handoff queue full")
		}
	}
	const size = uint64(3*megabyte + dataBytes)
	require.Equal(t, []uint64{1}, pendingPartIDs(t, hc))
	require.Equal(t, size, hc.getTotalSize())

	require.NoError(t, hc.close())
	hc = open()
	require.Equal(t, size, hc.getTotalSize(), "after a restart")
	hc.deletePartsByGroup("group1")
	require.Zero(t, hc.getTotalSize(), "after the group is deleted")

	docs, err := index.Documents{{DocID: 1, EntityValues: make([]byte, 3*megabyte)}}.Marshal()
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(sources[2], seriesMetadataFilename), docs, 0o600))
	require.NoError(t, hc.enqueueForNode(testNodeAddrPrimary, 2, PartTypeCore, sources[2], "group1", 0))
	require.Equal(t, uint64(dataBytes+len(docs)), hc.getTotalSize())
	replayed, err := hc.replayBatchForNode(context.Background(), testNodeAddrPrimary, 10)
	require.NoError(t, err)
	require.Equal(t, 1, replayed)
	require.Zero(t, hc.getTotalSize(), "after the replay")
	require.NoError(t, hc.close())
}

// syncTrackingFS knows the directories that a crash could lose entries of.
type syncTrackingFS struct {
	fs.FileSystem
	unsynced map[string]struct{}
	// unsafe holds the directories that were renamed before their own entries were synced.
	unsafe []string
}

func (f *syncTrackingFS) MkdirAll(path string, permission fs.Mode) error {
	for dir := path; !f.IsExist(dir); dir = filepath.Dir(dir) {
		f.unsynced[filepath.Dir(dir)] = struct{}{}
	}
	return f.FileSystem.MkdirAll(path, permission)
}

func (f *syncTrackingFS) CreateHardLink(srcPath, destPath string, filter func(string) bool) error {
	for dir := destPath; !f.IsExist(dir); dir = filepath.Dir(dir) {
		f.unsynced[filepath.Dir(dir)] = struct{}{}
	}
	f.unsynced[destPath] = struct{}{}
	return f.FileSystem.CreateHardLink(srcPath, destPath, filter)
}

func (f *syncTrackingFS) WriteAtomic(buffer []byte, name string, permission fs.Mode) (int, error) {
	delete(f.unsynced, filepath.Dir(name))
	return f.FileSystem.WriteAtomic(buffer, name, permission)
}

func (f *syncTrackingFS) Rename(oldPath, newPath string) error {
	if _, ok := f.unsynced[oldPath]; ok {
		f.unsafe = append(f.unsafe, oldPath)
		delete(f.unsynced, oldPath)
	}
	f.unsynced[filepath.Dir(newPath)] = struct{}{}
	return f.FileSystem.Rename(oldPath, newPath)
}

func (f *syncTrackingFS) SyncPath(path string) {
	delete(f.unsynced, path)
	f.FileSystem.SyncPath(path)
}

// TestHandoffRecovery_EnqueueIsDurable checks every directory between the queue and the files of a part, because the
// write queue removes its own copy as soon as the part is queued.
func TestHandoffRecovery_EnqueueIsDurable(t *testing.T) {
	tempDir, fileSystem, l := setupHandoffTest(t)
	fixture := newHandoffFixture(t, fileSystem, tempDir)
	tracking := &syncTrackingFS{FileSystem: fileSystem, unsynced: make(map[string]struct{})}
	root := filepath.Join(tempDir, "queue")
	hnq, err := newHandoffNodeQueue(testNodeAddrPrimary, root, tracking, l)
	require.NoError(t, err)
	key := handoffPartKey{Group: "group1", PartID: fixturePartID}
	check := func(what string) {
		// The staging directory is gone, and its parent matters only for the part.
		delete(tracking.unsynced, hnq.stagingPath())
		require.Empty(t, tracking.unsynced, what)
		require.Empty(t, tracking.unsafe, what)
	}

	_, err = hnq.enqueue(key, []handoffSource{fixture.core})
	require.NoError(t, err)
	check("first type of a part")
	_, err = hnq.enqueue(key, []handoffSource{fixture.core, fixture.sidx})
	require.NoError(t, err)
	check("another type of a queued part")
	_, err = hnq.enqueue(handoffPartKey{Group: "group2", PartID: fixturePartID}, []handoffSource{fixture.core, fixture.sidx})
	require.NoError(t, err)
	check("the same part ID in another group")
}

// TestHandoffRecovery_CutOffNodeInfo starts with the file that names the node of a queue as a crash can leave it, and
// must find the queue again after the next restart.
func TestHandoffRecovery_CutOffNodeInfo(t *testing.T) {
	tempDir, fileSystem, l := setupHandoffTest(t)
	nodeRoot := filepath.Join(tempDir, "handoff", "nodes", sanitizeNodeAddr(testNodeAddrPrimary))
	require.NoError(t, os.MkdirAll(nodeRoot, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(nodeRoot, nodeInfoFilename), nil, 0o600))
	open := func() *handoffController {
		hc, err := newHandoffController(fileSystem, tempDir, nil, []string{testNodeAddrPrimary}, 0, l, nil)
		require.NoError(t, err)
		return hc
	}
	hc := open()
	require.NoError(t, newHandoffFixture(t, fileSystem, tempDir).enqueue(hc))
	require.NoError(t, hc.close())
	hc = open()
	require.Equal(t, []uint64{fixturePartID}, pendingPartIDs(t, hc))
	require.Equal(t, fixtureCoreSize+fixtureSidxSize, hc.getTotalSize())
	require.NoError(t, hc.close())
}

// TestHandoffRecovery_EnqueueWhileReplaying adds parts while others leave the queue.
func TestHandoffRecovery_EnqueueWhileReplaying(t *testing.T) {
	const parts = 40
	tempDir, fileSystem, l := setupHandoffTest(t)
	client := &scriptedClient{}
	hc, err := newHandoffController(fileSystem, tempDir, client, []string{testNodeAddrPrimary}, 0, l, nil)
	require.NoError(t, err)
	defer hc.close()
	docs := seriesDocs(t, 1, 10)
	enqueued := make(chan error, 1)
	go func() {
		var errs error
		for id := uint64(1); id <= parts; id++ {
			path := partWithDocs(t, fileSystem, tempDir, id, 1000, docs)
			errs = errors.Join(errs, hc.enqueueForNode(testNodeAddrPrimary, id, PartTypeCore, path, "group1", 0))
		}
		enqueued <- errs
	}()
	done := false
	for !done || len(pendingPartIDs(t, hc)) > 0 {
		select {
		case err = <-enqueued:
			require.NoError(t, err)
			done = true
		default:
		}
		_, err = hc.replayBatchForNode(context.Background(), testNodeAddrPrimary, 3)
		require.NoError(t, err)
	}
	slices.Sort(client.sent)
	require.Len(t, slices.Compact(client.sent), parts)
	require.Zero(t, hc.getTotalSize())
}

func TestHandoffRecovery_SyncOversizedSeriesDoc(t *testing.T) {
	c := newHandoffCluster(t, map[string]uint32{copiesGroup: 1}, "a", "b")
	c.onDocs = func(node string) error {
		if node == "b" {
			return fmt.Errorf("publish: %w", status.Error(codes.ResourceExhausted, "trying to send message larger than max"))
		}
		return nil
	}
	tst := c.openQueue(copiesGroup)
	tst.mustAddTracesWithSegmentID(tracesWithSpans(3), 1, nil, seriesDocs(t, 1, 11<<20))
	c.waitSynced(tst)
	require.NoError(t, tst.Close())
	require.Len(t, c.docs["a"], 1, "a node with a higher limit still gets the document")
	require.Empty(t, c.docs["b"])
	for _, node := range []string{"a", "b"} {
		require.Equal(t, []int{3}, c.received(node))
	}
	require.Zero(t, c.hc.getTotalSize())
}

type rejectedSeriesDocs struct{ publishedFuture }

func (rejectedSeriesDocs) Get() (bus.Message, error) {
	return bus.Message{}, status.Error(codes.ResourceExhausted, "grpc: received message larger than max")
}

// limitedDocsClient rejects messages over the node's receive limit when the publisher waits for the response.
type limitedDocsClient struct {
	scriptedClient
	limit int
}

func (c *limitedDocsClient) Publish(ctx context.Context, topic bus.Topic, messages ...bus.Message) (bus.Future, error) {
	if len(messages[0].Data().([]byte)) > c.limit {
		return rejectedSeriesDocs{}, nil
	}
	return c.scriptedClient.Publish(ctx, topic, messages...)
}

func receivedDocIDs(t *testing.T, messages []bus.Message) []uint64 {
	t.Helper()
	var ids []uint64
	for _, message := range messages {
		tail, _, err := encoding.DecodeBytes(message.Data().([]byte))
		require.NoError(t, err)
		var docs index.Documents
		require.NoError(t, docs.Unmarshal(tail[8:]))
		for i := range docs {
			ids = append(ids, docs[i].DocID)
		}
	}
	return ids
}

func TestHandoffRecovery_ReplayOversizedSeriesDoc(t *testing.T) {
	tempDir, fileSystem, l := setupHandoffTest(t)
	client := &limitedDocsClient{limit: 10 << 20}
	docs, err := index.Documents{{DocID: 1}, {DocID: 2, EntityValues: make([]byte, 11<<20)}, {DocID: 3}}.Marshal()
	require.NoError(t, err)
	size := uint64(1000 + len(docs))
	hc, err := newHandoffController(fileSystem, tempDir, client, []string{testNodeAddrPrimary}, size, l, nil)
	require.NoError(t, err)
	defer hc.close()
	enqueue := func(id uint64, group string, metadata []byte) error {
		path := partWithDocs(t, fileSystem, tempDir, id, 1000, metadata)
		return hc.enqueueForNode(testNodeAddrPrimary, id, PartTypeCore, path, group, 0)
	}
	require.NoError(t, enqueue(1, "group1", docs))
	require.ErrorContains(t, enqueue(2, "group2", nil), "handoff queue full")

	// The valid document after the oversized one must still gate delivery on a transient failure.
	calls := 0
	client.onPublish = func(context.Context) error {
		calls++
		if calls == 2 {
			return status.Error(codes.ResourceExhausted, "queue depth larger than max")
		}
		return nil
	}
	replayed, err := hc.replayBatchForNode(context.Background(), testNodeAddrPrimary, 10)
	require.NoError(t, err)
	require.Zero(t, replayed)
	require.Empty(t, client.sent)
	require.Equal(t, []uint64{1}, pendingPartIDs(t, hc))
	require.Equal(t, size, hc.getTotalSize())

	client.published = nil
	replayed, err = hc.replayBatchForNode(context.Background(), testNodeAddrPrimary, 10)
	require.NoError(t, err)
	require.Equal(t, 1, replayed)
	require.Equal(t, []uint64{1, 3}, receivedDocIDs(t, client.published))
	require.Equal(t, []uint64{1}, client.sent)
	require.Empty(t, pendingPartIDs(t, hc))
	require.Zero(t, hc.getTotalSize())
	require.NoError(t, enqueue(3, "group2", nil))
	require.Equal(t, uint64(1000), hc.getTotalSize())
}

func TestPublishSeriesDocs_BatchLimits(t *testing.T) {
	for _, docs := range [][]byte{nil, seriesDocs(t, 0, 0)} {
		client := &scriptedClient{}
		require.NoError(t, publishSeriesDocs(context.Background(), client, "a", "group1", 1, docs))
		require.Empty(t, client.published)
	}

	// A node may have a smaller receive limit than the publisher's batch size.
	docs, err := index.Documents{{DocID: 1}, {DocID: 2, EntityValues: make([]byte, 1024)}, {DocID: 3}}.Marshal()
	require.NoError(t, err)
	client := &limitedDocsClient{limit: 512}
	require.NoError(t, publishSeriesDocs(context.Background(), client, "a", "group1", 1, docs))
	require.Equal(t, []uint64{1, 3}, receivedDocIDs(t, client.published))
}
