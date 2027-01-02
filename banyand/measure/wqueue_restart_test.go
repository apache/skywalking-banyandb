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

package measure

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/internal/wqueue"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/panicdiag"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
)

// Parts queued on a liaison before a restart must be synced after it, without needing another write.
func TestWriteQueue_PendingPartsSyncAfterRestart(t *testing.T) {
	require.NoError(t, logger.Init(logger.Logging{Env: "dev", Level: flags.LogLevel}))
	location := filepath.Join(t.TempDir(), "group")
	client := &fakeTier2Client{syncFn: func(int32) (*queue.SyncResult, error) {
		return &queue.SyncResult{Success: true}, nil
	}}
	var nodesUp atomic.Bool
	open := func() *wqueue.Queue[*tsTable, option] {
		opt := testSnapshotOption()
		opt.tire2Client = client
		opt.syncInterval = 100 * time.Millisecond
		opt.flushTimeout = 10 * time.Millisecond
		q, err := wqueue.Open(context.Background(), wqueue.Opts[*tsTable, option]{
			Group:           "group",
			ShardNum:        1,
			SegmentInterval: storage.IntervalRule{Unit: storage.DAY, Num: 1},
			Location:        location,
			Option:          opt,
			SubQueueCreator: newWriteQueue,
			GetNodes: func(common.ShardID) []string {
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
	tst.mustAddDataPoints(makeTestDataPoints(1_000_000_000))
	require.Eventually(t, func() bool {
		s := tst.currentSnapshot()
		if s == nil {
			return false
		}
		defer s.decRef()
		return len(s.parts) == 1 && s.parts[0].mp == nil
	}, 10*time.Second, 10*time.Millisecond, "part was not flushed to the queue")
	require.NoError(t, q.Close())
	require.Zero(t, client.calls.Load())

	// Restart with the data node reachable and no new writes.
	nodesUp.Store(true)
	q = open()
	defer func() { require.NoError(t, q.Close()) }()
	require.Eventually(t, func() bool { return client.calls.Load() > 0 }, 10*time.Second, 50*time.Millisecond,
		"the part queued before the restart was never synced; reopened shards: %d", len(q.SubQueues()))
}

// A damaged part panics while it is opened. It must not stop the other shards from reopening,
// nor fire the process-wide abort hook, which would shut the liaison down.
func TestWriteQueue_DamagedShardDoesNotBlockOthersOnReopen(t *testing.T) {
	require.NoError(t, logger.Init(logger.Logging{Env: "dev", Level: flags.LogLevel}))
	location := filepath.Join(t.TempDir(), "group")
	open := func() *wqueue.Queue[*tsTable, option] {
		opt := testSnapshotOption()
		opt.tire2Client = &fakeTier2Client{}
		opt.syncInterval = time.Hour
		opt.flushTimeout = 10 * time.Millisecond
		q, err := wqueue.Open(context.Background(), wqueue.Opts[*tsTable, option]{
			Group:           "group",
			ShardNum:        2,
			SegmentInterval: storage.IntervalRule{Unit: storage.DAY, Num: 1},
			Location:        location,
			Option:          opt,
			SubQueueCreator: newWriteQueue,
			GetNodes:        func(common.ShardID) []string { return nil },
		}, "group")
		require.NoError(t, err)
		return q
	}

	q := open()
	for _, shardID := range []common.ShardID{0, 1} {
		shard, err := q.GetOrCreateShard(shardID)
		require.NoError(t, err)
		tst := shard.SubQueue()
		tst.mustAddDataPoints(makeTestDataPoints(1_000_000_000))
		require.Eventually(t, func() bool {
			s := tst.currentSnapshot()
			if s == nil {
				return false
			}
			defer s.decRef()
			return len(s.parts) == 1 && s.parts[0].mp == nil
		}, 10*time.Second, 10*time.Millisecond, "part was not flushed to the queue")
	}
	require.NoError(t, q.Close())

	damaged, err := filepath.Glob(filepath.Join(location, "shard-0", "*", primaryFilename))
	require.NoError(t, err)
	require.Len(t, damaged, 1)
	require.NoError(t, os.Remove(damaged[0]))

	var aborts atomic.Int32
	panicdiag.SetDefaultAbortFunc(func(context.Context, panicdiag.RecoveryResult) { aborts.Add(1) })
	defer panicdiag.SetDefaultAbortFunc(nil)
	require.NotPanics(t, func() { q = open() })
	defer func() { require.NoError(t, q.Close()) }()
	require.Len(t, q.SubQueues(), 1, "the healthy shard must be reopened")
	require.Zero(t, aborts.Load(), "a damaged shard must not abort the process")
}
