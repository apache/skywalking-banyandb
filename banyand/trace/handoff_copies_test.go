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
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/liaison/grpc"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/node"
)

const (
	copiesGroup     = "group1"
	copiesIndexName = "duration"
	// copiesTimeout covers the delays between the retries of several parts, which add up to 7 seconds for each,
	// and the replay worker.
	copiesTimeout = 60 * time.Second
)

// delivery is a part that a data node acknowledged, with the part types of its session.
type delivery struct {
	node      string
	partTypes []string
	spans     int
	// docs is the number of messages with series documents that the node had got by then.
	docs int
}

// handoffCluster runs the write queues of a liaison against fake data nodes. Everything that decides where a part
// goes is the production code: the selector, the node registry, the group configuration and the handoff controller.
type handoffCluster struct {
	selector node.Selector
	registry grpc.NodeRegistry
	t        *testing.T
	client   *queue.MockClient
	liaison  *liaison
	groups   map[string]*commonv1.Group
	// onSync decides the outcome of a sync session to a healthy node. attempt counts the sessions of the node from 1.
	onSync func(node string, attempt int, parts []queue.StreamingPartData) ([]queue.FailedPart, error)
	// onConnect and onDocs can fail the creation of a sync client, and a message with series documents.
	onConnect func(node string) error
	onDocs    func(node string) error
	// docs holds the series documents that each node got, one message after the other.
	docs     map[string][][]byte
	attempts map[string]int
	healthy  map[string]struct{}
	writeQueueFixture
	deliveries []delivery
	mu         sync.Mutex
}

// newHandoffCluster starts the given data nodes. Each group has one shard and the given number of replicas. The
// shards of the groups start at consecutive nodes, in the order of the group names.
func newHandoffCluster(t *testing.T, replicas map[string]uint32, nodes ...string) *handoffCluster {
	t.Helper()
	tempDir, fileSystem, l := setupHandoffTest(t)
	c := &handoffCluster{
		t: t, groups: make(map[string]*commonv1.Group), attempts: make(map[string]int), healthy: make(map[string]struct{}),
		docs:              make(map[string][][]byte),
		selector:          node.NewRoundRobinSelector("test", nil),
		writeQueueFixture: writeQueueFixture{fileSystem: fileSystem, l: l, root: tempDir},
	}
	ctrl := gomock.NewController(t)
	c.client = queue.NewMockClient(ctrl)
	c.client.EXPECT().Register(gomock.Any(), gomock.Any()).AnyTimes()
	c.client.EXPECT().HealthyNodes().DoAndReturn(c.healthyNodes).AnyTimes()
	c.client.EXPECT().NewChunkedSyncClient(gomock.Any(), gomock.Any()).DoAndReturn(
		func(node string, _ uint32) (queue.ChunkedSyncClient, error) {
			if c.onConnect != nil {
				if err := c.onConnect(node); err != nil {
					return nil, err
				}
			}
			return &clusterSyncClient{cluster: c, node: node}, nil
		}).AnyTimes()
	c.client.EXPECT().Publish(gomock.Any(), data.TopicTraceSidxSeriesWrite, gomock.Any()).DoAndReturn(c.publishDocs).AnyTimes()
	c.registry = grpc.NewClusterNodeRegistry(data.TopicTracePartSync, c.client, c.selector)

	groupRegistry := schema.NewMockGroup(ctrl)
	groupRegistry.EXPECT().GetGroup(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, name string) (*commonv1.Group, error) {
			c.mu.Lock()
			defer c.mu.Unlock()
			if group, ok := c.groups[name]; ok {
				return group, nil
			}
			return nil, errors.New("metadata is unavailable")
		}).AnyTimes()
	repo := metadata.NewMockRepo(ctrl)
	repo.EXPECT().GroupRegistry().Return(groupRegistry).AnyTimes()
	c.liaison = &liaison{metadata: repo, dataNodeSelector: c.selector, dataNodeList: nodes}

	groupHandler, ok := c.selector.(interface{ OnAddOrUpdate(schema.Metadata) })
	require.True(t, ok)
	for name, count := range replicas {
		c.groups[name] = &commonv1.Group{
			Metadata:     &commonv1.Metadata{Name: name},
			Catalog:      commonv1.Catalog_CATALOG_TRACE,
			ResourceOpts: &commonv1.ResourceOpts{ShardNum: 1, Replicas: count},
		}
		groupHandler.OnAddOrUpdate(schema.Metadata{
			TypeMeta: schema.TypeMeta{Kind: schema.KindGroup, Name: name},
			Spec:     c.groups[name],
		})
	}
	for _, name := range nodes {
		c.setUp(name, true)
	}
	c.openController()
	t.Cleanup(func() { require.NoError(t, c.hc.close()) })
	return c
}

func (c *handoffCluster) openController() {
	c.t.Helper()
	var err error
	c.hc, err = newHandoffController(c.fileSystem, c.root, c.client, c.liaison.dataNodeList, 0, c.l, c.liaison.shardAssignments)
	require.NoError(c.t, err)
}

// setUp makes a node healthy or not, which also adds it to the selector or removes it.
func (c *handoffCluster) setUp(name string, up bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	registered := &databasev1.Node{Metadata: &commonv1.Metadata{Name: name}}
	if up {
		c.healthy[name] = struct{}{}
		c.selector.AddNode(registered)
		return
	}
	delete(c.healthy, name)
	c.selector.RemoveNode(registered)
}

func (c *handoffCluster) healthyNodes() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	nodes := make([]string, 0, len(c.healthy))
	for name := range c.healthy {
		nodes = append(nodes, name)
	}
	return nodes
}

func (c *handoffCluster) publishDocs(_ context.Context, _ bus.Topic, messages ...bus.Message) (bus.Future, error) {
	for _, message := range messages {
		name := message.Node()
		if c.onDocs != nil {
			if err := c.onDocs(name); err != nil {
				return nil, err
			}
		}
		c.mu.Lock()
		_, up := c.healthy[name]
		if up {
			c.docs[name] = append(c.docs[name], message.Data().([]byte))
		}
		c.mu.Unlock()
		if !up {
			return nil, fmt.Errorf("node %s is down", name)
		}
	}
	return publishedFuture{}, nil
}

// openQueue opens the write queue of the only shard of a group the way queueSupplier.OpenDB does.
func (c *handoffCluster) openQueue(group string) *tsTable {
	return c.openQueueWithNodes(group, func() []string {
		nodes, err := c.registry.LocateAll(group, 0, int(c.groups[group].ResourceOpts.Replicas)+1)
		if err != nil {
			return nil
		}
		return nodes
	})
}

func (c *handoffCluster) openQueueWithNodes(group string, getNodes func() []string) *tsTable {
	c.t.Helper()
	root := filepath.Join(c.root, group, "shard-0")
	c.fileSystem.MkdirIfNotExist(filepath.Dir(root), storage.DirPerm)
	c.fileSystem.MkdirIfNotExist(root, storage.DirPerm)
	tst, err := newWriteQueue(c.fileSystem, root, common.Position{}, c.l,
		option{tire2Client: c.client, protector: protector.Nop{}, syncInterval: 10 * time.Millisecond}, nil,
		group, 0, getNodes, c.hc)
	require.NoError(c.t, err)
	return tst
}

// write adds a part with the given number of spans, at least 3, and a secondary index.
func (c *handoffCluster) write(tst *tsTable, spans int) {
	c.t.Helper()
	index := mustBuildSidxMemPart(gomega.NewWithT(c.t), tst, copiesIndexName,
		[]sidx.WriteRequest{{SeriesID: 1, Key: int64(spans), Data: []byte("trace1")}}, 1, 1)
	tst.mustAddTraces(tracesWithSpans(spans), map[string]*sidx.MemPart{copiesIndexName: index})
}

// writeBatch opens a write queue that syncs the given parts in one batch.
func (c *handoffCluster) writeBatch(group string, spans ...int) *tsTable {
	c.t.Helper()
	tst := c.openQueueWithNodes(group, func() []string { return nil })
	for i, count := range spans {
		c.write(tst, count)
		waitForLocalParts(c.t, tst, i+1)
	}
	require.NoError(c.t, tst.Close())
	return c.openQueue(group)
}

// waitSynced waits until the write queue has synced and removed all its parts.
func (c *handoffCluster) waitSynced(tst *tsTable) {
	c.t.Helper()
	require.Eventually(c.t, func() bool {
		snp := tst.currentSnapshot()
		if snp == nil {
			return false
		}
		defer snp.decRef()
		return snp.creator == snapshotCreatorSyncer && len(snp.parts) == 0
	}, copiesTimeout, 10*time.Millisecond)
}

// queued returns the number of spans in each part queued for a node, and checks that its index is queued with it.
func (c *handoffCluster) queued(name string) []int {
	c.t.Helper()
	pending, err := c.hc.listPendingForNode(name)
	require.NoError(c.t, err)
	for _, part := range groupPendingParts(pending) {
		require.Equal(c.t, []string{PartTypeCore, copiesIndexName}, part.partTypes)
	}
	var spans []int
	for _, counts := range c.queuedCounts(c.t, name) {
		spans = append(spans, counts...)
	}
	slices.Sort(spans)
	return spans
}

// received returns the number of spans in each part a node acknowledged, in order.
func (c *handoffCluster) received(name string) []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	var spans []int
	for _, d := range c.deliveries {
		if d.node == name {
			spans = append(spans, d.spans)
		}
	}
	return spans
}

// recover brings a node back and waits until the replay worker has emptied its queue.
func (c *handoffCluster) recover(name string) {
	c.t.Helper()
	c.setUp(name, true)
	c.hc.checkAndNotifyStatusChanges() // Don't wait for the next status poll.
	require.Eventually(c.t, func() bool {
		pending, err := c.hc.listPendingForNode(name)
		return err == nil && len(pending) == 0
	}, copiesTimeout, 10*time.Millisecond)
}

type clusterSyncClient struct {
	cluster *handoffCluster
	node    string
}

func (s *clusterSyncClient) SyncStreamingParts(_ context.Context, parts []queue.StreamingPartData) (*queue.SyncResult, error) {
	c := s.cluster
	c.mu.Lock()
	c.attempts[s.node]++
	attempt, onSync := c.attempts[s.node], c.onSync
	c.mu.Unlock()
	var failed []queue.FailedPart
	if onSync != nil {
		var err error
		if failed, err = onSync(s.node, attempt, parts); err != nil {
			return nil, err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, up := c.healthy[s.node]; !up {
		return nil, fmt.Errorf("node %s is down", s.node)
	}
	for i := range parts {
		if parts[i].PartType != PartTypeCore || slices.ContainsFunc(failed, func(f queue.FailedPart) bool {
			return f.PartID == strconv.FormatUint(parts[i].ID, 10)
		}) {
			continue
		}
		d := delivery{node: s.node, spans: int(parts[i].TotalCount), docs: len(c.docs[s.node])}
		for j := range parts {
			if parts[j].ID == parts[i].ID {
				d.partTypes = append(d.partTypes, parts[j].PartType)
			}
		}
		slices.Sort(d.partTypes)
		c.deliveries = append(c.deliveries, d)
	}
	return &queue.SyncResult{Success: true, PartsCount: uint32(len(parts)), FailedParts: failed}, nil
}

func (s *clusterSyncClient) Close() error { return nil }

// failParts reports the core parts with the given number of spans as failed.
func failParts(parts []queue.StreamingPartData, spans ...int) []queue.FailedPart {
	var failed []queue.FailedPart
	for i := range parts {
		if parts[i].PartType == PartTypeCore && slices.Contains(spans, int(parts[i].TotalCount)) {
			failed = append(failed, queue.FailedPart{PartID: strconv.FormatUint(parts[i].ID, 10), Error: "rejected"})
		}
	}
	return failed
}

// TestHandoffCopies_EnoughCopiesAreNotQueued loses a shard owner while another node takes its place.
func TestHandoffCopies_EnoughCopiesAreNotQueued(t *testing.T) {
	for _, tt := range []struct {
		name     string
		down     string
		nodes    []string
		received []string
		replicas uint32
	}{
		{name: "one replica", replicas: 1, nodes: []string{"a", "b", "c"}, down: "b", received: []string{"a", "c"}},
		{name: "no replica", replicas: 0, nodes: []string{"a", "b"}, down: "a", received: []string{"b"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := newHandoffCluster(t, map[string]uint32{copiesGroup: tt.replicas}, tt.nodes...)
			owners, err := c.registry.LocateAll(copiesGroup, 0, int(tt.replicas)+1)
			require.NoError(t, err)
			require.Contains(t, owners, tt.down, "the stopped node must own the shard")
			c.setUp(tt.down, false)

			tst := c.openQueue(copiesGroup)
			c.write(tst, 3)
			c.waitSynced(tst)
			require.NoError(t, tst.Close())

			for _, name := range tt.received {
				require.Equal(t, []int{3}, c.received(name))
			}
			require.Empty(t, c.queued(tt.down))
			require.Zero(t, c.hc.getTotalSize())
		})
	}
}

// TestHandoffCopies_MissingCopyIsQueuedAndReplayed loses a shard owner that no other node can replace, and restarts
// the liaison before the owner is back.
func TestHandoffCopies_MissingCopyIsQueuedAndReplayed(t *testing.T) {
	c := newHandoffCluster(t, map[string]uint32{copiesGroup: 1}, "a", "b")
	c.setUp("b", false)
	tst := c.openQueue(copiesGroup)
	c.write(tst, 3)
	c.waitSynced(tst)
	require.Equal(t, []int{3}, c.received("a"))
	require.Equal(t, []int{3}, c.queued("b"))
	require.Empty(t, c.queued("a"))

	require.NoError(t, tst.Close())
	require.NoError(t, c.hc.close())
	c.openController()
	require.Equal(t, []int{3}, c.queued("b"))

	c.recover("b")
	require.Equal(t, []int{3}, c.received("a"), "only the node that missed the part may get it again")
	require.Equal(t, []int{3}, c.received("b"))
	for _, d := range c.deliveries {
		require.Equal(t, []string{PartTypeCore, copiesIndexName}, d.partTypes)
	}
	require.Zero(t, c.hc.getTotalSize())
}

// TestHandoffCopies_QueuesOnlyTheMissingCopies loses two of the three owners of a shard.
func TestHandoffCopies_QueuesOnlyTheMissingCopies(t *testing.T) {
	for _, tt := range []struct {
		name  string
		nodes []string
		want  int
	}{
		{name: "another node holds one of the copies", nodes: []string{"a", "b", "c", "d"}, want: 1},
		{name: "no other node", nodes: []string{"a", "b", "c"}, want: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := newHandoffCluster(t, map[string]uint32{copiesGroup: 2}, tt.nodes...)
			c.setUp("b", false)
			c.setUp("c", false)
			tst := c.openQueue(copiesGroup)
			c.write(tst, 3)
			c.waitSynced(tst)
			require.NoError(t, tst.Close())
			require.Len(t, append(c.queued("b"), c.queued("c")...), tt.want)
		})
	}
}

// TestHandoffCopies_CountsEachPartOfABatch syncs two parts at once. The node that stands in for the offline owner
// takes one of them and keeps rejecting the other.
func TestHandoffCopies_CountsEachPartOfABatch(t *testing.T) {
	c := newHandoffCluster(t, map[string]uint32{copiesGroup: 1}, "a", "b", "c")
	c.setUp("b", false)
	c.onSync = func(name string, _ int, parts []queue.StreamingPartData) ([]queue.FailedPart, error) {
		if name == "c" {
			return failParts(parts, 4), nil
		}
		return nil, nil
	}
	tst := c.writeBatch(copiesGroup, 3, 4)
	c.waitSynced(tst)
	require.NoError(t, tst.Close())

	require.Equal(t, []int{3, 4}, c.received("a"), "both parts must be in one batch")
	require.Equal(t, []int{3}, c.received("c"))
	require.Equal(t, []int{4}, c.queued("b"))
}

// TestHandoffCopies_RetryCompletesTheCopies fails the first attempt and accepts the retry.
func TestHandoffCopies_RetryCompletesTheCopies(t *testing.T) {
	for _, tt := range []struct {
		err  error
		name string
	}{
		{name: "rejected part"},
		{name: "broken connection", err: errors.New("connection reset")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := newHandoffCluster(t, map[string]uint32{copiesGroup: 1}, "a", "b", "c")
			c.setUp("b", false)
			c.onSync = func(name string, attempt int, parts []queue.StreamingPartData) ([]queue.FailedPart, error) {
				if name != "c" || attempt > 1 {
					return nil, nil
				}
				return failParts(parts, 3), tt.err
			}
			tst := c.openQueue(copiesGroup)
			c.write(tst, 3)
			c.waitSynced(tst)
			require.NoError(t, tst.Close())

			require.Equal(t, []int{3}, c.received("a"))
			require.Equal(t, []int{3}, c.received("c"))
			require.Empty(t, c.queued("b"))
		})
	}
}

// TestHandoffCopies_RepeatedDeliveryIsOneCopy needs three copies. One node gets the part with each retry that is
// meant for another one, which never takes it.
func TestHandoffCopies_RepeatedDeliveryIsOneCopy(t *testing.T) {
	c := newHandoffCluster(t, map[string]uint32{copiesGroup: 2}, "a", "b", "c", "d")
	c.setUp("b", false)
	c.onSync = func(name string, attempt int, parts []queue.StreamingPartData) ([]queue.FailedPart, error) {
		if name == "d" || (name == "c" && attempt == 1) {
			return failParts(parts, 3), nil
		}
		return nil, nil
	}
	tst := c.openQueue(copiesGroup)
	c.write(tst, 3)
	c.waitSynced(tst)
	require.NoError(t, tst.Close())

	require.Greater(t, len(c.received("a"))+len(c.received("c")), 2, "a node must have received the part repeatedly")
	require.Empty(t, c.received("d"))
	require.Equal(t, []int{3}, c.queued("b"))
}

// TestHandoffCopies_OwnerGoesDownDuringSync stops an owner that was up when the sync started.
func TestHandoffCopies_OwnerGoesDownDuringSync(t *testing.T) {
	for _, tt := range []struct {
		name     string
		replicas uint32
	}{{name: "one replica", replicas: 1}, {name: "no replica", replicas: 0}} {
		t.Run(tt.name, func(t *testing.T) {
			c := newHandoffCluster(t, map[string]uint32{copiesGroup: tt.replicas}, "a", "b")
			c.onSync = func(name string, attempt int, _ []queue.StreamingPartData) ([]queue.FailedPart, error) {
				if name == "a" && attempt == 1 {
					c.setUp("a", false)
				}
				return nil, nil
			}
			tst := c.openQueue(copiesGroup)
			c.write(tst, 3)
			c.waitSynced(tst)
			require.NoError(t, tst.Close())
			require.Equal(t, []int{3}, c.queued("a"))

			c.recover("a")
			require.Equal(t, []int{3}, c.received("a"))
		})
	}
}

// TestHandoffCopies_UnreachableOwnerStillLooksHealthy can't reach an owner that the health check hasn't missed yet.
func TestHandoffCopies_UnreachableOwnerStillLooksHealthy(t *testing.T) {
	c := newHandoffCluster(t, map[string]uint32{copiesGroup: 1}, "a", "b")
	c.onSync = func(name string, _ int, _ []queue.StreamingPartData) ([]queue.FailedPart, error) {
		if name == "b" {
			return nil, fmt.Errorf("failed to create sync stream: %w", status.Error(codes.Unavailable, "connection refused"))
		}
		return nil, nil
	}
	tst := c.openQueue(copiesGroup)
	c.write(tst, 3)
	c.waitSynced(tst)
	require.NoError(t, tst.Close())
	require.Contains(t, c.healthyNodes(), "b")
	require.Equal(t, []int{3}, c.queued("b"))

	c.mu.Lock()
	c.onSync = nil
	c.mu.Unlock()
	c.recover("b")
	require.Equal(t, []int{3}, c.received("b"))
}

// TestHandoffCopies_HealthyOwnerThatRejectsIsNotQueued keeps the failed part out of the queue, which would send it
// to the node over and over. It stays in the failed-parts directory.
func TestHandoffCopies_HealthyOwnerThatRejectsIsNotQueued(t *testing.T) {
	c := newHandoffCluster(t, map[string]uint32{copiesGroup: 1}, "a", "b")
	c.onSync = func(name string, _ int, parts []queue.StreamingPartData) ([]queue.FailedPart, error) {
		if name == "b" {
			return failParts(parts, 3), nil
		}
		return nil, nil
	}
	tst := c.openQueue(copiesGroup)
	c.write(tst, 3)
	c.waitSynced(tst)
	require.NoError(t, tst.Close())
	require.Empty(t, c.queued("b"))
	failedParts, err := filepath.Glob(filepath.Join(c.root, copiesGroup, "shard-0", storage.FailedPartsDirName, "*"))
	require.NoError(t, err)
	require.Len(t, failedParts, 2, "the core part and its index")
}

// TestHandoffCopies_OwnerRecoversDuringSync brings the offline owner back while the part is sent to the other one.
// The sync doesn't include the owner, so it still needs the queue.
func TestHandoffCopies_OwnerRecoversDuringSync(t *testing.T) {
	c := newHandoffCluster(t, map[string]uint32{copiesGroup: 1}, "a", "b")
	c.setUp("b", false)
	c.onSync = func(name string, attempt int, _ []queue.StreamingPartData) ([]queue.FailedPart, error) {
		if name == "a" && attempt == 1 {
			c.setUp("b", true)
		}
		return nil, nil
	}
	tst := c.openQueue(copiesGroup)
	c.write(tst, 3)
	c.waitSynced(tst)
	require.NoError(t, tst.Close())
	c.recover("b")
	require.Equal(t, []int{3}, c.received("a"))
	require.Equal(t, []int{3}, c.received("b"))
}

// TestHandoffCopies_GroupsNeedDifferentCopies writes to two groups whose shards both lost an owner.
func TestHandoffCopies_GroupsNeedDifferentCopies(t *testing.T) {
	c := newHandoffCluster(t, map[string]uint32{"group1": 0, "group2": 1}, "a", "b")
	c.setUp("a", false)
	for i, group := range []string{"group1", "group2"} {
		tst := c.openQueue(group)
		c.write(tst, 3+i)
		c.waitSynced(tst)
		require.NoError(t, tst.Close())
	}
	require.Equal(t, []int{3, 4}, c.received("b"))
	require.Equal(t, map[string][]int{"group2-0": {4}}, c.queuedCounts(t, "a"))
}

// TestHandoffCopies_UnknownCopiesAreQueued can't read the group, so it can't tell that the copies are enough.
func TestHandoffCopies_UnknownCopiesAreQueued(t *testing.T) {
	c := newHandoffCluster(t, map[string]uint32{copiesGroup: 1}, "a", "b", "c")
	c.setUp("b", false)
	tst := c.openQueueWithNodes(copiesGroup, func() []string { return []string{"a", "c"} })
	c.mu.Lock()
	delete(c.groups, copiesGroup)
	c.mu.Unlock()
	c.write(tst, 3)
	c.waitSynced(tst)
	require.NoError(t, tst.Close())
	require.Equal(t, []int{3}, c.queued("b"))
}

// TestHandoffCopies_UnknownOwnersKeepTheCopies can read the group, but can't look up the owners of the shard. The
// part still needs replicas + 1 copies, and not one on every configured node.
func TestHandoffCopies_UnknownOwnersKeepTheCopies(t *testing.T) {
	for _, tt := range []struct {
		name   string
		down   []string
		online []string
		queued []int
	}{
		{name: "enough copies", down: []string{"b"}, online: []string{"a", "c"}},
		{name: "one copy is missing", down: []string{"b", "c"}, online: []string{"a"}, queued: []int{3}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := newHandoffCluster(t, map[string]uint32{copiesGroup: 1}, "a", "b", "c")
			c.liaison.dataNodeSelector = node.NewRoundRobinSelector("without groups", nil)
			owners, copies, err := c.liaison.shardAssignments(copiesGroup, 0)
			require.Error(t, err)
			require.Empty(t, owners)
			require.Equal(t, 2, copies)
			for _, name := range tt.down {
				c.setUp(name, false)
			}

			tst := c.openQueueWithNodes(copiesGroup, func() []string { return tt.online })
			c.write(tst, 3)
			c.waitSynced(tst)
			require.NoError(t, tst.Close())
			for _, name := range tt.online {
				require.Equal(t, []int{3}, c.received(name))
			}
			require.Equal(t, tt.queued, c.queued("b"))
			require.Empty(t, c.queued("c"), "no second node may get the part")

			c.recover("b")
			require.Equal(t, tt.queued, c.received("b"))
		})
	}
}

// TestHandoffCopies_InterruptedRetryKeepsThePart stops the liaison while it retries, before it is known how many
// nodes receive the part. The decision is made after the restart.
func TestHandoffCopies_InterruptedRetryKeepsThePart(t *testing.T) {
	c := newHandoffCluster(t, map[string]uint32{copiesGroup: 1}, "a", "b", "c")
	c.setUp("b", false)
	failing := make(chan struct{})
	c.onSync = func(name string, attempt int, parts []queue.StreamingPartData) ([]queue.FailedPart, error) {
		if name != "c" {
			return nil, nil
		}
		if attempt == 1 {
			close(failing)
		}
		return failParts(parts, 3), nil
	}
	tst := c.openQueue(copiesGroup)
	c.write(tst, 3)
	<-failing
	require.NoError(t, tst.Close())
	require.Empty(t, c.queued("b"))

	c.mu.Lock()
	c.onSync = nil
	c.mu.Unlock()
	tst = c.openQueue(copiesGroup)
	c.waitSynced(tst)
	require.NoError(t, tst.Close())
	require.Equal(t, []int{3}, c.received("c"))
	require.Empty(t, c.queued("b"))
}
