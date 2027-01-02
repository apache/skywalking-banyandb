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
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/internal/wqueue"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
)

// Parts queued before a restart must be synced when a data node joins later, without needing another write.
func TestWriteQueue_PendingPartsSyncWhenNodeJoinsAfterRestart(t *testing.T) {
	require.NoError(t, logger.Init(logger.Logging{Env: "dev", Level: flags.LogLevel}))
	location := filepath.Join(t.TempDir(), "group")
	client := &fakeTier2Client{syncFn: func(int32) (*queue.SyncResult, error) {
		return &queue.SyncResult{Success: true}, nil
	}}
	var nodesUp atomic.Bool
	var lookups atomic.Int32
	open := func() *wqueue.Queue[*tsTable, option] {
		opt := traceSnapshotOption()
		opt.tire2Client = client
		opt.syncInterval = 100 * time.Millisecond
		opt.flushTimeout = 10 * time.Millisecond
		q, err := wqueue.Open(context.Background(), wqueue.Opts[*tsTable, option]{
			Group:           "group",
			ShardNum:        1,
			SegmentInterval: storage.IntervalRule{Unit: storage.DAY, Num: 1},
			Location:        location,
			Option:          opt,
			SubQueueCreator: func(fileSystem fs.FileSystem, root string, position common.Position,
				l *logger.Logger, o option, m any, group string, shardID common.ShardID, getNodes func() []string,
			) (*tsTable, error) {
				return newWriteQueue(fileSystem, root, position, l, o, m, group, shardID, getNodes, nil)
			},
			GetNodes: func(common.ShardID) []string {
				lookups.Add(1)
				if nodesUp.Load() {
					return []string{"data-1"}
				}
				return nil
			},
		}, "group")
		require.NoError(t, err)
		return q
	}

	q := open()
	shard, err := q.GetOrCreateShard(0)
	require.NoError(t, err)
	tst := shard.SubQueue()
	tst.mustAddTraces(tsTS1, nil)
	require.Eventually(t, func() bool {
		s := tst.currentSnapshot()
		if s == nil {
			return false
		}
		defer s.decRef()
		return len(s.parts) == 1 && s.parts[0].mp == nil
	}, 10*time.Second, 10*time.Millisecond, "part was not flushed to the queue")
	require.NoError(t, q.Close())

	// Restart while the data node is still down, and bring it up after the first sync attempt.
	lookups.Store(0)
	q = open()
	defer func() { require.NoError(t, q.Close()) }()
	require.Eventually(t, func() bool { return lookups.Load() > 0 }, 10*time.Second, 10*time.Millisecond, "no sync attempt")
	require.Zero(t, client.calls.Load())
	nodesUp.Store(true)
	require.Eventually(t, func() bool { return client.calls.Load() > 0 }, 10*time.Second, 50*time.Millisecond,
		"the part queued before the restart was never synced")
}
