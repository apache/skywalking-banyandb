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
	"path"
	"path/filepath"
	"time"

	"github.com/dustin/go-humanize"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/liaison/grpc"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/observability"
	obsservice "github.com/apache/skywalking-banyandb/banyand/observability/services"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/node"
	banyandbpath "github.com/apache/skywalking-banyandb/pkg/path"
	"github.com/apache/skywalking-banyandb/pkg/run"
	resourceSchema "github.com/apache/skywalking-banyandb/pkg/schema"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

type liaison struct {
	metadata                  metadata.Repo
	pipeline                  queue.Server
	omr                       observability.MetricsRegistry
	lfs                       fs.FileSystem
	writeListener             bus.MessageListener
	dataNodeSelector          node.Selector
	pm                        protector.Memory
	handoffCtrl               *handoffController
	l                         *logger.Logger
	schemaRepo                schemaRepo
	dataPath                  string
	root                      string
	dataNodeList              []string
	option                    option
	maxDiskUsagePercent       int
	handoffMaxSizePercent     int
	failedPartsMaxSizePercent int
}

var _ Service = (*liaison)(nil)

// NewLiaison creates a new trace liaison service with the given dependencies.
func NewLiaison(metadata metadata.Repo, pipeline queue.Server, omr observability.MetricsRegistry, pm protector.Memory,
	dataNodeSelector node.Selector, tire2Client queue.Client,
) (Service, error) {
	return &liaison{
		metadata:         metadata,
		pipeline:         pipeline,
		omr:              omr,
		pm:               pm,
		dataNodeSelector: dataNodeSelector,
		option: option{
			tire2Client: tire2Client,
		},
	}, nil
}

type collectLiaisonInfoListener struct {
	*bus.UnImplementedHealthyListener
	l *liaison
}

func (cl *collectLiaisonInfoListener) Rev(ctx context.Context, message bus.Message) bus.Message {
	req, ok := message.Data().(*databasev1.GroupRegistryServiceInspectRequest)
	if !ok {
		return bus.NewMessage(message.ID(), common.NewError("invalid data type for collect liaison info request"))
	}
	liaisonInfo, collectErr := cl.l.CollectLiaisonInfo(ctx, req.Group)
	if collectErr != nil {
		return bus.NewMessage(message.ID(), common.NewError("failed to collect liaison info: %v", collectErr))
	}
	return bus.NewMessage(message.ID(), liaisonInfo)
}

type dropGroupLiaisonListener struct {
	*bus.UnImplementedHealthyListener
	l *liaison
}

func (dl *dropGroupLiaisonListener) Rev(ctx context.Context, message bus.Message) bus.Message {
	req, ok := message.Data().(*databasev1.GroupRegistryServiceDeleteRequest)
	if !ok {
		return bus.NewMessage(message.ID(), common.NewError("invalid data type for drop group liaison request"))
	}
	if dropErr := dl.l.DropGroup(ctx, req.Group); dropErr != nil {
		return bus.NewMessage(message.ID(), common.NewError("failed to drop group data on liaison: %v", dropErr))
	}
	return bus.NewMessage(message.ID(), req)
}

// LiaisonService returns a new liaison service (deprecated - use NewLiaison).
func LiaisonService(_ context.Context) (Service, error) {
	return &liaison{}, nil
}

func (l *liaison) FlagSet() *run.FlagSet {
	fs := run.NewFlagSet("trace")
	fs.StringVar(&l.root, "trace-root-path", "/tmp", "the root path for trace data")
	fs.StringVar(&l.dataPath, "trace-data-path", "", "the path for trace data (optional)")
	fs.DurationVar(&l.option.flushTimeout, "trace-flush-timeout", 3*time.Second, "the timeout for trace data flush")
	fs.IntVar(&l.maxDiskUsagePercent, "trace-max-disk-usage-percent", 95, "the maximum disk usage percentage")
	fs.DurationVar(&l.option.syncInterval, "trace-sync-interval", defaultSyncInterval, "the periodic sync interval for trace data")
	fs.StringSliceVar(&l.dataNodeList, "data-node-list", nil, "comma-separated list of data node names to monitor for handoff. "+
		"List every data node that trace data is written to: the nodes matching --data-node-selector if it is set")
	fs.IntVar(&l.handoffMaxSizePercent, "handoff-max-size-percent", 10,
		"percentage of BanyanDB's allowed disk usage allocated to handoff storage. "+
			"Calculated as: totalDisk * trace-max-disk-usage-percent * handoff-max-size-percent / 10000. "+
			"Example: 100GB disk with 95% max usage and 10% handoff = 9.5GB; 50% handoff = 47.5GB. "+
			"Valid range: 0-100")
	fs.IntVar(&l.failedPartsMaxSizePercent, "failed-parts-max-size-percent", 10,
		"percentage of BanyanDB's allowed disk usage allocated to failed parts storage. "+
			"Calculated as: totalDisk * trace-max-disk-usage-percent * failed-parts-max-size-percent / 10000. "+
			"Set to 0 to disable copying failed parts. Valid range: 0-100")
	bindVectorizedFlags(fs, &l.option.vectorized)
	return fs
}

func (l *liaison) Validate() error {
	if l.root == "" {
		return errEmptyRootPath
	}

	// Validate handoff-max-size-percent is within valid range
	// Since handoffMaxSizePercent represents the percentage of BanyanDB's allowed disk usage
	// that goes to handoff storage, it should be between 0-100%
	if l.handoffMaxSizePercent < 0 || l.handoffMaxSizePercent > 100 {
		return fmt.Errorf("invalid handoff-max-size-percent: %d%%. Must be between 0 and 100. "+
			"This represents what percentage of BanyanDB's allowed disk usage is allocated to handoff storage. "+
			"Example: 100GB disk with 95%% max usage and 50%% handoff = 100 * 95%% * 50%% = 47.5GB for handoff",
			l.handoffMaxSizePercent)
	}

	if l.failedPartsMaxSizePercent < 0 || l.failedPartsMaxSizePercent > 100 {
		return fmt.Errorf("invalid failed-parts-max-size-percent: %d%%. Must be between 0 and 100", l.failedPartsMaxSizePercent)
	}
	return l.option.vectorized.Validate()
}

func (l *liaison) Name() string {
	return "trace"
}

func (l *liaison) Role() databasev1.Role {
	return databasev1.Role_ROLE_LIAISON
}

func (l *liaison) PreRun(ctx context.Context) error {
	l.l = logger.GetLogger(l.Name())
	data.SetTraceWireModeRaw(true)
	l.l.Info().Msg("memory protector is initialized in PreRun")
	l.lfs = fs.NewLocalFileSystemWithLoggerAndLimit(l.l, l.pm.GetLimit())
	var err error
	if l.root, err = banyandbpath.Get(l.root); err != nil {
		return err
	}
	if l.dataPath != "" {
		if l.dataPath, err = banyandbpath.Get(l.dataPath); err != nil {
			return err
		}
	}
	path := path.Join(l.root, l.Name())
	obsservice.UpdatePath(path)
	val := ctx.Value(common.ContextNodeKey)
	if val == nil {
		return errors.New("node id is empty")
	}
	if l.dataPath == "" {
		l.dataPath = filepath.Join(path, storage.DataDir)
	}
	l.lfs.MkdirIfNotExist(l.dataPath, storage.DirPerm)

	traceDataNodeRegistry := grpc.NewClusterNodeRegistry(data.TopicTracePartSync, l.option.tire2Client, l.dataNodeSelector)
	l.option.failedPartsMaxTotalSizeBytes = 0
	if l.failedPartsMaxSizePercent > 0 {
		totalSpace := l.lfs.MustGetTotalSpace(l.dataPath)
		maxTotalSizeBytes := totalSpace * uint64(l.maxDiskUsagePercent) / 100
		maxTotalSizeBytes = maxTotalSizeBytes * uint64(l.failedPartsMaxSizePercent) / 100
		l.option.failedPartsMaxTotalSizeBytes = maxTotalSizeBytes
		l.l.Info().
			Uint64("maxFailedPartsBytes", maxTotalSizeBytes).
			Int("failedPartsMaxSizePercent", l.failedPartsMaxSizePercent).
			Int("maxDiskUsagePercent", l.maxDiskUsagePercent).
			Msg("configured failed parts storage limit")
	} else {
		l.l.Info().Msg("failed parts storage limit disabled (percent set to 0)")
	}
	// Initialize handoff controller if data nodes are configured
	l.l.Info().Strs("dataNodeList", l.dataNodeList).Int("maxSizePercent", l.handoffMaxSizePercent).
		Msg("handoff configuration")
	if len(l.dataNodeList) > 0 && l.option.tire2Client != nil && l.handoffMaxSizePercent > 0 {
		// Calculate max handoff size based on percentage of disk space
		// Formula: totalDisk * maxDiskUsagePercent * handoffMaxSizePercent / 10000
		// Example: 100GB disk, 95% max usage, 10% handoff = 100 * 95 * 10 / 10000 = 9.5GB
		var maxSizeBytes uint64
		if l.handoffMaxSizePercent > 0 {
			totalSpace := l.lfs.MustGetTotalSpace(l.dataPath)
			// Divide after each multiplication to avoid overflow with large disk capacities
			maxSizeBytes = totalSpace * uint64(l.maxDiskUsagePercent) / 100 * uint64(l.handoffMaxSizePercent) / 100
		}
		if maxSizeBytes == 0 {
			return fmt.Errorf("handoff max size is 0 because handoff-max-size-percent is 0 or not set. " +
				"Set BYDB_HANDOFF_MAX_SIZE_PERCENT environment variable or --handoff-max-size-percent flag to enable handoff storage limit")
		}
		l.l.Info().
			Str("maxSizeBytes", humanize.Bytes(maxSizeBytes)).
			Int("maxSizePercent", l.handoffMaxSizePercent).
			Int("diskUsagePercent", l.maxDiskUsagePercent).
			Msg("handoff max size")

		// nolint:contextcheck
		l.handoffCtrl, err = newHandoffController(l.lfs, l.dataPath, l.option.tire2Client, l.dataNodeList, maxSizeBytes, l.l, l.shardAssignments)
		if err != nil {
			return err
		}
		l.l.Info().
			Int("dataNodes", len(l.dataNodeList)).
			Uint64("maxSize", maxSizeBytes).
			Int("maxSizePercent", l.handoffMaxSizePercent).
			Int("diskUsagePercent", l.maxDiskUsagePercent).
			Msg("handoff controller initialized")
	}

	l.schemaRepo = newLiaisonSchemaRepo(l.dataPath, l, traceDataNodeRegistry, val.(common.Node).NodeID)
	l.writeListener = setUpWriteQueueCallback(l.l, &l.schemaRepo, l.maxDiskUsagePercent, l.option.tire2Client, l.pm, observability.NewWriteDropCounter(l.omr, "trace"))

	// Register chunked sync handler for trace and sidx data
	l.pipeline.RegisterChunkedSyncHandler(data.TopicTracePartSync, setUpChunkedSyncCallback(l.l, &l.schemaRepo))
	l.l.Info().
		Str("root", l.root).
		Str("dataPath", l.dataPath).
		Msg("trace liaison service initialized")

	if metaSvc, ok := l.metadata.(metadata.Service); ok {
		metaSvc.RegisterLiaisonCollector(commonv1.Catalog_CATALOG_TRACE, l)
		metaSvc.RegisterSchemaSnapshotCollector(commonv1.Catalog_CATALOG_TRACE, &l.schemaRepo)
		metaSvc.RegisterGroupDropHandler(commonv1.Catalog_CATALOG_TRACE, l)
	}

	collectLiaisonInfoListener := &collectLiaisonInfoListener{l: l}
	if subscribeErr := l.pipeline.Subscribe(data.TopicTraceCollectLiaisonInfo, collectLiaisonInfoListener); subscribeErr != nil {
		return fmt.Errorf("failed to subscribe to collect liaison info topic: %w", subscribeErr)
	}
	if subscribeErr := l.pipeline.Subscribe(data.TopicTraceDropGroup, &dropGroupLiaisonListener{l: l}); subscribeErr != nil {
		return fmt.Errorf("failed to subscribe to drop group topic: %w", subscribeErr)
	}

	return l.pipeline.Subscribe(data.TopicTraceWrite, l.writeListener)
}

// shardAssignments returns the nodes that own a shard and the number of copies its group asks for, which is higher
// than the number of owners if there are not enough nodes.
func (l *liaison) shardAssignments(group string, shardID uint32) ([]string, int, error) {
	if l.metadata == nil {
		return nil, 0, fmt.Errorf("metadata repo is not initialized")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	groupSchema, err := l.metadata.GroupRegistry().GetGroup(ctx, group)
	if err != nil {
		return nil, 0, err
	}
	if groupSchema == nil || groupSchema.ResourceOpts == nil {
		return nil, 0, fmt.Errorf("group %s missing resource options", group)
	}
	copies := int(groupSchema.ResourceOpts.Replicas) + 1
	// A node that goes down leaves the selector, so the owners come from the configured nodes as well.
	owners, err := l.dataNodeSelector.Owners(group, shardID, copies, l.dataNodeList)
	return owners, copies, err
}

func (l *liaison) Serve() run.StopNotify {
	return l.schemaRepo.StopCh()
}

func (l *liaison) GracefulStop() {
	if l.schemaRepo.Repository != nil {
		l.schemaRepo.Repository.Close()
	}
	// Close it after the write queues, which enqueue parts until they stop.
	if l.handoffCtrl != nil {
		if err := l.handoffCtrl.close(); err != nil {
			l.l.Warn().Err(err).Msg("failed to close handoff controller")
		}
	}
	l.l.Info().Msg("trace liaison service stopped")
}

func (l *liaison) LoadGroup(name string) (resourceSchema.Group, bool) {
	return l.schemaRepo.LoadGroup(name)
}

func (l *liaison) DropGroup(_ context.Context, groupName string) error {
	return l.schemaRepo.DropGroup(groupName)
}

func (l *liaison) Trace(metadata *commonv1.Metadata) (Trace, error) {
	sm, ok := l.schemaRepo.Trace(metadata)
	if !ok {
		return nil, ErrTraceNotFound
	}
	return sm, nil
}

func (l *liaison) GetRemovalSegmentsTimeRange(group string) *timestamp.TimeRange {
	return l.schemaRepo.GetRemovalSegmentsTimeRange(group)
}

func (l *liaison) CollectDataInfo(_ context.Context, _ string) (*databasev1.DataInfo, error) {
	return nil, errors.New("collect data info is not supported on liaison node")
}

// CollectLiaisonInfo collects liaison node info. When includeSchemaState is set it
// also attaches this node's schema consistency evidence.
func (l *liaison) CollectLiaisonInfo(_ context.Context, group string) (*databasev1.LiaisonInfo, error) {
	info := &databasev1.LiaisonInfo{
		PendingWriteDataCount:       0,
		PendingSyncPartCount:        0,
		PendingSyncDataSizeBytes:    0,
		PendingHandoffPartCount:     0,
		PendingHandoffDataSizeBytes: 0,
	}
	pendingWriteCount, writeErr := l.schemaRepo.collectPendingWriteInfo(group)
	if writeErr != nil {
		return nil, fmt.Errorf("failed to collect pending write info: %w", writeErr)
	}
	info.PendingWriteDataCount = pendingWriteCount
	pendingSyncPartCount, pendingSyncDataSizeBytes, syncErr := l.schemaRepo.collectPendingSyncInfo(group)
	if syncErr != nil {
		return nil, fmt.Errorf("failed to collect pending sync info: %w", syncErr)
	}
	info.PendingSyncPartCount = pendingSyncPartCount
	info.PendingSyncDataSizeBytes = pendingSyncDataSizeBytes
	if l.handoffCtrl != nil {
		partCount, totalSize := l.handoffCtrl.stats()
		info.PendingHandoffPartCount = partCount
		info.PendingHandoffDataSizeBytes = totalSize
	}
	return info, nil
}

// SetMetadata sets the metadata repository.
func (l *liaison) SetMetadata(metadata metadata.Repo) {
	l.metadata = metadata
}

// SetObservabilityRegistry sets the observability metrics registry.
func (l *liaison) SetObservabilityRegistry(omr observability.MetricsRegistry) {
	l.omr = omr
}

// SetProtector sets the memory protector.
func (l *liaison) SetProtector(pm protector.Memory) {
	l.pm = pm
}

// SetPipeline sets the pipeline server.
func (l *liaison) SetPipeline(pipeline queue.Server) {
	l.pipeline = pipeline
}

// SetFileSystem sets the file system.
func (l *liaison) SetFileSystem(lfs fs.FileSystem) {
	l.lfs = lfs
}

// SetDataNodeSelector sets the data node selector.
func (l *liaison) SetDataNodeSelector(selector node.Selector) {
	l.dataNodeSelector = selector
}
