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

package queue

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/apache/skywalking-banyandb/api/common"
	clusterv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/cluster/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/banyand/liaison/grpc/route"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/run"
)

// ErrNotImplemented is returned by Client implementations that have no peers
// to dial — notably the standalone local pipeline. Callers (e.g. the cluster
// barrier fan-out) treat this sentinel as "no peer to probe; skip" rather
// than as a hard failure, so the standalone path degrades to in-process
// self-probing without a special-cased branch in the caller.
var ErrNotImplemented = errors.New("not implemented")

// ErrServerBusy signals the receiver is under memory pressure and the sender
// should back off and retry the whole part.
var ErrServerBusy = errors.New("receiver under memory pressure")

// Queue builds a data transmission tunnel between subscribers and publishers.
//
//go:generate mockgen -destination=./queue_mock.go -package=queue github.com/apache/skywalking-banyandb/pkg/bus MessageListener
type Queue interface {
	Client
	Server
	run.Service
}

// Client is the interface for publishing data to the queue.
//
//go:generate mockgen -destination=./pipeline_mock.go -package=queue . Client
type Client interface {
	run.Unit
	bus.Publisher
	bus.Broadcaster
	route.TableProvider
	// Scatterer opens one Scan stream per node that matches the message's node
	// selectors, as Broadcast does, and returns the streams without reading them.
	bus.Scatterer
	// NewBatchPublisher creates a batch publisher whose timeout starts when Close seals the batch.
	NewBatchPublisher(timeout time.Duration) BatchPublisher
	NewChunkedSyncClient(node string, chunkSize uint32) (ChunkedSyncClient, error)
	// SetSelfNode stamps the publisher's own node identity onto the wire
	// (SenderNode / SenderRole / SenderTier on every SendRequest) and onto
	// the banyandb_lifecycle_migration_* metric labels. Pass "" for any
	// dimension the caller doesn't know (e.g. the lifecycle has no Role
	// enum entry; the tier is untracked when the co-located data node's
	// tier isn't known at boot time).
	SetSelfNode(name, role, tier string)
	// NewNodeSchemaStatusClient returns a client for the cluster.v1
	// NodeSchemaStatusService against the named node, sharing the underlying
	// *grpc.ClientConn from this queue client's existing connection pool.
	// The standalone local pipeline returns ErrNotImplemented so callers can
	// treat it as "no peer to probe" without a type-switch.
	NewNodeSchemaStatusClient(node string) (clusterv1.NodeSchemaStatusServiceClient, error)
	// NewExportClient borrows the pooled connection to node and wraps it as an
	// transferv1.ExportServiceClient so the liaison can fan Plan/Sessions out
	// without dialing. The standalone local pipeline answers with an in-process
	// client of the ExportService registered through SetExportServer.
	NewExportClient(node string) (transferv1.ExportServiceClient, error)
	// NewChunkedSyncRelayClient returns a raw cluster.v1 ChunkedSyncService client of the
	// named node, sharing the pooled connection, so a relay can forward chunk frames it did not
	// read from disk. The standalone local pipeline answers with an in-process client that
	// feeds the chunked sync handlers registered on it.
	NewChunkedSyncRelayClient(node string) (clusterv1.ChunkedSyncServiceClient, error)
	Register(bus.Topic, schema.EventHandler)
	OnAddOrUpdate(md schema.Metadata)
	GracefulStop()
	HealthyNodes() []string
}

// Server is the interface for receiving data from the queue.
type Server interface {
	run.Unit
	bus.Subscriber
	// SubscribeStream registers the listener that serves Scan calls for the topic.
	SubscribeStream(topic bus.Topic, listener bus.StreamListener) error
	RegisterChunkedSyncHandler(topic bus.Topic, handler ChunkedSyncHandler)
	GetPort() *uint32
	SetRouteProviders(providers map[string]route.TableProvider)
	// SetMetadataRepo enables fodc.v1.GroupLifecycleService — liaison-only
	// by design; data-node processes must not call it.
	SetMetadataRepo(repo metadata.Repo)
	// SetNodeSchemaStatusRepo enables cluster.v1.NodeSchemaStatusService —
	// per-node by design (reports the local schema cache); liaison and
	// data-node processes both call it.
	SetNodeSchemaStatusRepo(svc metadata.Service)
	// SetExportServer enables transfer.v1.ExportService on the data-node gRPC server.
	// The planner is served as-is; the liaison stamps node identity on its frames.
	// The standalone local pipeline keeps it for NewExportClient.
	SetExportServer(srv transferv1.ExportServiceServer)
}

// ScatterOptions tunes the node streams opened by Client.Scatter.
type ScatterOptions = bus.ScatterOptions

// NodeStream is one node's chunk sequence; see bus.NodeStream.
type NodeStream = bus.NodeStream

// DefaultScanPrefetch is the default depth of a node stream's chunk buffer.
const DefaultScanPrefetch = 2

// ErrStreamClosed is returned by NodeStream.Next after the stream was closed by its owner.
var ErrStreamClosed = errors.New("node stream closed")

// ErrScatterFailed is the cause of a streamed query whose node scans could not be opened.
var ErrScatterFailed = errors.New("cannot open the node scans")

// ErrScanIdleTimeout is the terminal error of a node stream that went silent.
var ErrScanIdleTimeout = errors.New("scan stream idle timeout")

// BatchPublisher is the interface for publishing data in batch.
//
//go:generate mockgen -destination=./batch_publisher_mock.go -package=queue . BatchPublisher
type BatchPublisher interface {
	bus.Publisher
	Close() (map[string]*common.Error, error)
}

// FileInfo represents information about an individual file within a part.
type FileInfo struct {
	Reader fs.SeqReader
	Name   string
}

// StreamingPartData represents streaming part data for syncing.
type StreamingPartData struct {
	Group                 string
	Topic                 string
	PartType              string
	Files                 []FileInfo
	ID                    uint64
	CompressedSizeBytes   uint64
	UncompressedSizeBytes uint64
	TotalCount            uint64
	BlocksCount           uint64
	MinTimestamp          int64
	MaxTimestamp          int64
	MinKey                int64
	MaxKey                int64
	ShardID               uint32
}

// ChunkedSyncClient provides methods for chunked data synchronization with streaming support.
type ChunkedSyncClient interface {
	// SyncStreamingParts sends streaming parts using chunked transfer.
	SyncStreamingParts(ctx context.Context, parts []StreamingPartData) (*SyncResult, error)
	// Close releases resources associated with the client.
	Close() error
}

// PartTypeCore is the PartInfo.part_type of a core part on the chunked sync wire.
const PartTypeCore = "core"

// DefaultReceiveMemWaitTimeout bounds how long a chunked sync receiver waits for memory
// to recover before it answers SERVER_BUSY.
const DefaultReceiveMemWaitTimeout = 5 * time.Minute

// ChunkedSyncPartContext represents the context for a chunked sync operation.
type ChunkedSyncPartContext struct {
	Handler PartHandler
	// Context carries the gRPC stream context for receive-side cancellation
	// (memory wait upper bound / disconnect).
	Context               context.Context
	Group                 string
	FileName              string
	PartType              string
	ID                    uint64
	CompressedSizeBytes   uint64
	UncompressedSizeBytes uint64
	TotalCount            uint64
	BlocksCount           uint64
	MinTimestamp          int64
	MaxTimestamp          int64
	MinKey                int64
	MaxKey                int64
	ShardID               uint32
}

// RetrieveContext returns the part's stream context, or context.Background()
// if none was set. Used by receive handlers to bound memory-pressure waits.
func (c *ChunkedSyncPartContext) RetrieveContext() context.Context {
	if c.Context == nil {
		return context.Background()
	}
	return c.Context
}

// Close releases resources associated with the context.
func (c *ChunkedSyncPartContext) Close() error {
	defer func() {
		c.Handler = nil
		c.FileName = ""
	}()
	if c.Handler != nil {
		return c.Handler.Close()
	}
	return nil
}

// PartHandler handles individual parts during sync operations.
type PartHandler interface {
	NewPartType(ctx *ChunkedSyncPartContext) error
	FinishSync() error
	Close() error
}

// ChunkedSyncHandler handles incoming chunked sync requests on the server side.
//
//go:generate mockgen -destination=./chunked_sync_handler_mock.go -package=queue . ChunkedSyncHandler
type ChunkedSyncHandler interface {
	// HandleFileChunk processes incoming file chunks as they arrive.
	// This method is called for each chunk of file data to enable streaming processing.
	HandleFileChunk(ctx *ChunkedSyncPartContext, chunk []byte) error

	// CreatePartHandler creates a new part handler for the given context.
	CreatePartHandler(ctx *ChunkedSyncPartContext) (PartHandler, error)
}

// FileData represents file data with name and content.
type FileData struct {
	FileName string
	Data     []byte
}

// SyncResult represents the result of a sync operation.
type SyncResult struct {
	SessionID   string
	FailedParts []FailedPart
	TotalBytes  uint64
	DurationMs  int64
	ChunksCount uint32
	PartsCount  uint32
	Success     bool
}

// FailedPart contains information about a part that failed to sync.
type FailedPart struct {
	PartID string
	Error  string
}

// SyncMetadata is an alias for clusterv1.SyncMetadata.
type SyncMetadata = clusterv1.SyncMetadata

// ChunkedSyncFailureInjector allows tests to deterministically inject failures into
// chunked sync operations. It is only intended for test code.
type ChunkedSyncFailureInjector interface {
	// BeforeSync returns whether the current SyncStreamingParts invocation should
	// short-circuit. The returned slice provides the failed parts that should be
	// reported back to the caller when a failure is injected.
	BeforeSync(parts []StreamingPartData) (bool, []FailedPart, error)
}

var (
	chunkedSyncFailureInjectorMu sync.RWMutex
	chunkedSyncFailureInjector   ChunkedSyncFailureInjector
)

// RegisterChunkedSyncFailureInjector registers a failure injector for testing.
func RegisterChunkedSyncFailureInjector(injector ChunkedSyncFailureInjector) {
	chunkedSyncFailureInjectorMu.Lock()
	chunkedSyncFailureInjector = injector
	chunkedSyncFailureInjectorMu.Unlock()
}

// ClearChunkedSyncFailureInjector removes the registered failure injector.
func ClearChunkedSyncFailureInjector() {
	RegisterChunkedSyncFailureInjector(nil)
}

// GetChunkedSyncFailureInjector returns the currently registered failure injector.
func GetChunkedSyncFailureInjector() ChunkedSyncFailureInjector {
	chunkedSyncFailureInjectorMu.RLock()
	defer chunkedSyncFailureInjectorMu.RUnlock()
	return chunkedSyncFailureInjector
}
