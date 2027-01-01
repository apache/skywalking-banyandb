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
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/internal/wqueue"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	resourceSchema "github.com/apache/skywalking-banyandb/pkg/schema"
)

// TestSeriesDocsReceipt_Merge merges parts that reached different nodes.
func TestSeriesDocsReceipt_Merge(t *testing.T) {
	newPart := func(inMemory, docs bool, nodes ...string) *partWrapper {
		pw := &partWrapper{p: &part{}}
		if inMemory {
			pw.mp = &memPart{}
		}
		if docs {
			pw.p.seriesMetadata = &(&memPart{}).seriesMetadata
			pw.p.seriesDocsReceipt = &seriesDocsReceipt{}
			for _, node := range nodes {
				pw.p.seriesDocsReceipt.add(node)
			}
		}
		return pw
	}
	first, second, plain := newPart(true, true, "a", "b"), newPart(true, true, "b", "c"), newPart(true, false)
	inMemory := mergeSeriesDocsReceipts([]*partWrapper{first, second, plain})
	require.False(t, inMemory.has("a"))
	require.True(t, inMemory.has("b"))
	require.ElementsMatch(t, []string{"b"}, inMemory.holders())

	// The write path hears from the node after the merge.
	second.p.seriesDocsReceipt.add("a")
	require.True(t, inMemory.has("a"))
	// The syncer sends the documents of the merged part itself.
	inMemory.add("c")
	require.True(t, inMemory.has("c"))
	require.ElementsMatch(t, []string{"a", "b", "c"}, inMemory.holders())

	flushed := mergeSeriesDocsReceipts([]*partWrapper{newPart(false, true, "a", "b", "c"), newPart(false, true, "a", "c"), newPart(false, false)})
	require.Empty(t, flushed.merged, "receipts must not pile up over the merges")
	require.ElementsMatch(t, []string{"a", "c"}, flushed.holders())

	unknown := newPart(false, true)
	unknown.p.seriesDocsReceipt = nil
	require.Empty(t, mergeSeriesDocsReceipts([]*partWrapper{first, unknown}).holders())

	var none *seriesDocsReceipt
	none.add("a")
	require.False(t, none.has("a"))
}

// TestSeriesDocsReceipt_DocsAreSentOnce syncs a part whose documents the write path has sent to one of the two nodes.
func TestSeriesDocsReceipt_DocsAreSentOnce(t *testing.T) {
	c := newHandoffCluster(t, map[string]uint32{copiesGroup: 1}, "a", "b")
	var ready atomic.Bool
	tst := c.openQueueWithNodes(copiesGroup, func() []string {
		if !ready.Load() {
			return nil
		}
		return []string{"a", "b"}
	})
	tst.mustAddTracesWithSegmentID(tracesWithSpans(3), 1, nil, seriesDocs(t, 2, 10)).add("a")
	waitForLocalParts(t, tst, 1)
	ready.Store(true)
	// The first part keeps its receipt when it is flushed. Another one wakes up the syncer.
	tst.mustAddTracesWithSegmentID(tracesWithSpans(4), 1, nil, seriesDocs(t, 2, 10)).add("a")
	c.waitSynced(tst)
	require.NoError(t, tst.Close())
	require.Empty(t, c.docs["a"])
	require.NotEmpty(t, c.docs["b"])
	require.NotEmpty(t, c.received("a"))
}

// queueRepository has one trace, and a group with a write queue.
type queueRepository struct {
	queue *wqueue.Queue[*tsTable, option]
	processingRepository
}

func (r queueRepository) LoadGroup(string) (resourceSchema.Group, bool) {
	return tsdbGroup{db: r.queue}, true
}

// TestSeriesDocsReceipt_WritePath writes a row while one of the two nodes doesn't take its documents.
func TestSeriesDocsReceipt_WritePath(t *testing.T) {
	repo, stm, _, _ := newProcessingBatch(t)
	c := newHandoffCluster(t, map[string]uint32{heldGroup: 1}, "a", "b")
	c.onDocs = func(name string) error {
		if name == "b" {
			return errors.New("connection reset")
		}
		return nil
	}
	position := common.Position{Module: "trace", Database: heldGroup}
	writeQueue, err := wqueue.Open(common.SetPosition(context.Background(), func(common.Position) common.Position { return position }),
		wqueue.Opts[*tsTable, option]{
			Group: heldGroup, ShardNum: 1, Location: filepath.Join(c.root, heldGroup),
			SegmentInterval: storage.IntervalRule{Unit: storage.DAY, Num: 1},
			Option:          option{tire2Client: c.client, protector: protector.Nop{}, syncInterval: 10 * time.Millisecond},
			GetNodes:        func(common.ShardID) []string { return []string{"a", "b"} },
			SubQueueCreator: func(fileSystem fs.FileSystem, root string, position common.Position, l *logger.Logger, opt option,
				metrics any, group string, shardID common.ShardID, _ func() []string,
			) (*tsTable, error) {
				// Without a node the part stays in the queue.
				return newWriteQueue(fileSystem, root, position, l, opt, metrics, group, shardID, func() []string { return nil }, c.hc)
			},
		}, heldGroup)
	require.NoError(t, err)
	defer func() { require.NoError(t, writeQueue.Close()) }()
	repo.Repository = queueRepository{processingRepository: processingRepository{trace: stm}, queue: writeQueue}

	w := &writeQueueCallback{l: c.l, schemaRepo: repo, tire2Client: c.client, drops: common.NewWriteDrops[resourceSchema.Group](nil, repo)}
	w.Rev(context.Background(), bus.NewMessage(1, []any{processingRow("span-1")}))
	require.Len(t, c.docs["a"], 1)

	shard, err := writeQueue.GetOrCreateShard(0)
	require.NoError(t, err)
	snp := shard.SubQueue().currentSnapshot()
	require.NotNil(t, snp)
	defer snp.decRef()
	require.Len(t, snp.parts, 1)
	require.Equal(t, []string{"a"}, snp.parts[0].p.seriesDocsReceipt.holders())
}

// TestPartDelivery_HandoffCandidates lists the offline owners first and never a node that has the part.
func TestPartDelivery_HandoffCandidates(t *testing.T) {
	p := &part{partMetadata: partMetadata{ID: 7}}
	other := &part{partMetadata: partMetadata{ID: 8}}
	d := newPartDelivery()
	require.False(t, d.hasUnreachable())
	d.addReceived("a", []*part{p, other}, []queue.FailedPart{{PartID: "8"}})
	d.addReceived("a", []*part{p}, nil)
	d.addUnreachable("b", []*part{p, other})
	d.addUnreachable("c", []*part{p})
	d.addReceived("c", []*part{p}, nil)
	d.addUnreachable("d", []*part{p})
	require.Equal(t, []string{"a", "c"}, d.holders(7))
	require.Empty(t, d.holders(8))
	require.Equal(t, []string{"e", "b", "d"}, d.handoffCandidates(7, []string{"c", "e", "b"}))
	require.Equal(t, []string{"a", "b"}, d.handoffCandidates(8, []string{"a"}))

	var unknown *partDelivery
	require.False(t, unknown.hasUnreachable())
	require.Equal(t, []string{"e"}, unknown.handoffCandidates(7, []string{"e"}))
}
