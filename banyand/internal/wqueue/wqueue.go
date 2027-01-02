// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package wqueue

import (
	"context"
	"fmt"
	"io"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pkg/errors"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/observability"
	obsservice "github.com/apache/skywalking-banyandb/banyand/observability/services"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

const (
	shardPathPrefix = "shard"
	shardTemplate   = shardPathPrefix + "-%d"
	lockFilename    = "lock"
)

var (
	// ErrUnknownShard indicates that the shard is not found.
	ErrUnknownShard = errors.New("unknown shard")
	errQueueClosed  = errors.New("queue is closed")
)

// SubQueue represents a sub-queue interface that can be closed.
type SubQueue interface {
	io.Closer
}

// SubQueueCreator is a function type that creates a sub-queue with the given parameters.
type SubQueueCreator[S SubQueue, O any] func(fileSystem fs.FileSystem, root string, position common.Position,
	l *logger.Logger, option O, metrics any, group string, shardID common.ShardID, getNodes func() []string) (S, error)

// SubQueueCreatorWithLease is the ownership-aware sub-queue constructor.
type SubQueueCreatorWithLease[S SubQueue, O any] func(fileSystem fs.FileSystem, root string, position common.Position,
	l *logger.Logger, option O, metrics any, group string, shardID common.ShardID, getNodes func() []string,
	lease storage.RootLease) (S, error)

// Opts contains configuration options for creating a queue.
type Opts[S SubQueue, O any] struct {
	SubQueueCreator          SubQueueCreator[S, O]
	SubQueueCreatorWithLease SubQueueCreatorWithLease[S, O]
	RootLeaseFactory         storage.RootLeaseFactory
	GetNodes                 func(common.ShardID) []string
	Collect                  func(S)
	Metrics                  storage.Metrics
	MetricsFactory           observability.Factory
	ActiveSeriesFactory      observability.Factory
	Option                   O
	Group                    string
	Location                 string
	SegmentInterval          storage.IntervalRule
	ShardNum                 uint32
}

// Queue represents a write queue that manages multiple shards.
type Queue[S SubQueue, O any] struct {
	lfs          fs.FileSystem
	lock         fs.File
	rootLease    storage.RootLease
	logger       *logger.Logger
	activeSeries *storage.ActiveSeries
	p            common.Position
	location     string
	sLst         []*Shard[S]
	opts         Opts[S, O]
	sync.RWMutex
	closed atomic.Bool
}

// UpdateOptions updates the queue options with new resource options.
func (q *Queue[S, O]) UpdateOptions(resourceOpts *commonv1.ResourceOpts) {
	if q.closed.Load() {
		return
	}
	// The tracker records the new shard count before q.opts publishes it.
	q.activeSeries.UpdateShardNum(resourceOpts.ShardNum)
	q.Lock()
	defer q.Unlock()
	si := storage.MustToIntervalRule(resourceOpts.SegmentInterval)
	if q.opts.SegmentInterval.Unit != si.Unit {
		q.logger.Panic().Msg("segment interval unit cannot be changed")
		return
	}
	q.opts.SegmentInterval = si
	q.opts.ShardNum = resourceOpts.ShardNum
}

func (q *Queue[S, O]) getOpts() Opts[S, O] {
	q.RLock()
	defer q.RUnlock()
	return q.opts
}

// ActiveSeries returns the active series tracker, or nil when Opts.ActiveSeriesFactory is not set.
func (q *Queue[S, O]) ActiveSeries() *storage.ActiveSeries {
	return q.activeSeries
}

// Close closes the queue and all its shards.
func (q *Queue[S, O]) Close() error {
	if q.closed.Load() {
		return nil
	}
	q.closed.Store(true)
	// Unregister before closing shards so no collection runs against closed sub-queues.
	if q.opts.Collect != nil || q.activeSeries != nil {
		obsservice.MetricsCollector.Unregister(q.location)
	}
	q.activeSeries.Close()
	q.Lock()
	defer q.Unlock()
	for _, shard := range q.sLst {
		shard.Close()
	}
	if revoker, ok := q.rootLease.(storage.RootLeaseRevoker); ok {
		_ = revoker.Revoke()
	}
	q.lock.Close()
	if err := q.lfs.DeleteFile(q.lock.Path()); err != nil {
		logger.Panicf("cannot delete lock file %s: %s", q.lock.Path(), err)
	}
	if q.opts.Metrics != nil {
		q.opts.Metrics.DeleteAll()
	}
	if q.opts.MetricsFactory != nil {
		q.opts.MetricsFactory.Close()
	}
	if q.opts.ActiveSeriesFactory != nil {
		q.opts.ActiveSeriesFactory.Close()
	}
	return nil
}

// Drop closes the queue and removes all data files from disk.
func (q *Queue[S, O]) Drop() (err error) {
	if closeErr := q.Close(); closeErr != nil {
		return closeErr
	}
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("failed to remove queue data at %s: %v", q.location, r)
		}
	}()
	q.lfs.MustRMAll(q.location)
	return nil
}

// Open creates and initializes a new queue with the given options.
func Open[S SubQueue, O any](ctx context.Context, opts Opts[S, O], _ string) (*Queue[S, O], error) {
	p := common.GetPosition(ctx)
	location := filepath.Clean(opts.Location)
	lfs := fs.NewLocalFileSystemWithLogger(logger.GetLogger("wqueue"))
	lfs.MkdirIfNotExist(location, storage.DirPerm)
	l := logger.Fetch(ctx, p.Database)
	q := &Queue[S, O]{
		location: location,
		logger:   l,
		p:        p,
		lfs:      lfs,
		opts:     opts,
	}
	q.logger.Info().Str("path", opts.Location).Msg("initialized")
	lockPath := filepath.Join(opts.Location, lockFilename)
	lock, err := lfs.CreateLockFile(lockPath, storage.FilePerm)
	if err != nil {
		logger.Panicf("cannot create lock file %s: %s", lockPath, err)
	}
	q.lock = lock
	if opts.RootLeaseFactory != nil {
		rootLease, leaseErr := opts.RootLeaseFactory(lock, location)
		if leaseErr != nil {
			_ = lock.Close()
			_ = lfs.DeleteFile(lockPath)
			panic(fmt.Errorf("create root lease: %w", leaseErr))
		}
		q.rootLease = rootLease
	}
	clock, _ := timestamp.GetClock(ctx)
	q.activeSeries = storage.NewActiveSeries(opts.ActiveSeriesFactory, clock, opts.ShardNum)
	if opts.Collect != nil || q.activeSeries != nil {
		// A single getter serves both collectors: Register overwrites an existing key.
		obsservice.MetricsCollector.Register(location, func() {
			if q.opts.Collect != nil {
				for _, sq := range q.SubQueues() {
					q.opts.Collect(sq)
				}
			}
			q.activeSeries.Collect()
		})
	}
	q.openExistingShards()
	return q, nil
}

// openExistingShards reopens the shards left on disk, so the parts they queued before a restart
// are synced without waiting for a new write.
func (q *Queue[S, O]) openExistingShards() {
	for _, entry := range q.lfs.ReadDir(q.location) {
		suffix, found := strings.CutPrefix(entry.Name(), shardPathPrefix+"-")
		if !entry.IsDir() || !found {
			continue
		}
		shardID, err := strconv.ParseUint(suffix, 10, 32)
		if err != nil {
			continue
		}
		q.reopenShard(common.ShardID(shardID))
	}
}

// reopenShard opens a shard found on disk. A failure, including the panic raised by an unreadable part,
// is logged instead of blocking the other shards; the next write to the shard tries again.
// It recovers directly because panicdiag.WithRecovery runs the process-wide abort hook, which would stop the liaison.
func (q *Queue[S, O]) reopenShard(shardID common.ShardID) {
	defer func() {
		if panicVal := recover(); panicVal != nil {
			q.logger.Error().Uint32("shard_id", uint32(shardID)).Str("panic", fmt.Sprint(panicVal)).
				Str("stack", string(debug.Stack())).Msg("panicked while reopening shard")
		}
	}()
	if _, err := q.GetOrCreateShard(shardID); err != nil {
		q.logger.Error().Err(err).Uint32("shard_id", uint32(shardID)).Msg("failed to reopen shard")
	}
}

// GetOrCreateShard gets or creates a shard with the given ShardID.
// Existing shards are read under a shared lock; creation holds an exclusive lock.
func (q *Queue[S, O]) GetOrCreateShard(shardID common.ShardID) (*Shard[S], error) {
	if q.closed.Load() {
		return nil, errQueueClosed
	}
	q.RLock()
	cachedShard := q.getShard(shardID)
	q.RUnlock()
	if cachedShard != nil {
		return cachedShard, nil
	}

	// Shard doesn't exist, need to create it with locking
	q.Lock()
	defer q.Unlock()

	if q.closed.Load() {
		return nil, errQueueClosed
	}

	// Double-check after acquiring lock
	if shard := q.getShard(shardID); shard != nil {
		return shard, nil
	}

	// Create the shard directory path
	shardPath := filepath.Join(q.location, fmt.Sprintf(shardTemplate, int(shardID)))

	// Create the shard directory if it doesn't exist
	q.lfs.MkdirIfNotExist(shardPath, storage.DirPerm)

	// Create the sub-queue using the provided creator
	var subQueue S
	var err error
	getNodes := func() []string { return q.opts.GetNodes(shardID) }
	if q.opts.SubQueueCreatorWithLease != nil {
		subQueue, err = q.opts.SubQueueCreatorWithLease(q.lfs, shardPath, q.p, q.logger, q.opts.Option, q.opts.Metrics, q.opts.Group, shardID, getNodes, q.rootLease)
	} else {
		subQueue, err = q.opts.SubQueueCreator(q.lfs, shardPath, q.p, q.logger, q.opts.Option, q.opts.Metrics, q.opts.Group, shardID, getNodes)
	}
	if err != nil {
		return nil, errors.Wrapf(err, "failed to create sub-queue for shard %d", shardID)
	}

	// Create the shard
	shard := &Shard[S]{
		sq:       subQueue,
		l:        q.logger,
		location: shardPath,
		id:       shardID,
	}

	// Add the shard to the list
	q.sLst = append(q.sLst, shard)

	q.logger.Info().Uint32("shard_id", uint32(shardID)).Str("path", shardPath).Msg("created new shard")
	return shard, nil
}

// getShard returns the shard with the given ID if it exists, nil otherwise.
// This method is not thread-safe and should only be called when the caller holds the appropriate lock.
func (q *Queue[S, O]) getShard(shardID common.ShardID) *Shard[S] {
	for _, shard := range q.sLst {
		if shard.id == shardID {
			return shard
		}
	}
	return nil
}

// GetTimeRange returns a valid time range based on an input timestamp.
// It uses the Queue's SegmentInterval to generate the time range.
func (q *Queue[S, O]) GetTimeRange(ts time.Time) timestamp.TimeRange {
	opts := q.getOpts()
	start := opts.SegmentInterval.Standard(ts)
	end := opts.SegmentInterval.NextTime(start)
	return timestamp.NewSectionTimeRange(start, end)
}

// GetNodes returns the nodes for the given shard ID.
func (q *Queue[S, O]) GetNodes(shardID common.ShardID) []string {
	return q.opts.GetNodes(shardID)
}

// SubQueues returns sub-queues from all shards in the queue.
func (q *Queue[S, O]) SubQueues() []S {
	q.RLock()
	defer q.RUnlock()
	result := make([]S, 0, len(q.sLst))
	for _, shard := range q.sLst {
		result = append(result, shard.sq)
	}
	return result
}
