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

// Package grpc implements the gRPC services defined by APIs.
package grpc

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/recovery"
	grpc_validator "github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/validator"
	"github.com/pkg/errors"
	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/apache/skywalking-banyandb/api/common"
	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	clusterv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/cluster/v1"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	propertyv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/property/v1"
	schemav1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/schema/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/liaison/grpc/route"
	"github.com/apache/skywalking-banyandb/banyand/liaison/pkg/auth"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema/property"
	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/accesslog"
	"github.com/apache/skywalking-banyandb/pkg/bydbql"
	fslib "github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/node"
	"github.com/apache/skywalking-banyandb/pkg/panicdiag"
	"github.com/apache/skywalking-banyandb/pkg/partition"
	banyandbpath "github.com/apache/skywalking-banyandb/pkg/path"
	"github.com/apache/skywalking-banyandb/pkg/run"
	pkgtls "github.com/apache/skywalking-banyandb/pkg/tls"
)

const (
	defaultRecvSize         = 16 << 20
	defaultWriteTimeout     = 2 * time.Minute
	maxReasonableBufferSize = 1 << 30 // 1GB
)

var (
	errServerCert        = errors.New("invalid server cert file")
	errServerKey         = errors.New("invalid server key file")
	errNoAddr            = errors.New("no address")
	errQueryMsg          = errors.New("invalid query message")
	errAccessLogRootPath = errors.New("access log root path is required")

	liaisonGrpcScope = observability.RootScope.SubScope("liaison_grpc")
)

// Server defines the gRPC server.
type Server interface {
	run.Unit
	GetAuthReloader() *auth.Reloader
	GetPort() *uint32
}

// NodeRegistries contains the node registries.
type NodeRegistries struct {
	StreamLiaisonNodeRegistry  NodeRegistry
	MeasureLiaisonNodeRegistry NodeRegistry
	PropertyNodeRegistry       NodeRegistry
	TraceLiaisonNodeRegistry   NodeRegistry
	// The data node selectors place the shards the liaison's write queues sync to the data
	// nodes; a data import places its rows with them too. Nil on a standalone server.
	StreamDataNodeSelector  node.Selector
	MeasureDataNodeSelector node.Selector
	TraceDataNodeSelector   node.Selector
}

type server struct {
	databasev1.UnimplementedSnapshotServiceServer
	databasev1.UnimplementedClusterStateServiceServer
	databasev1.UnimplementedNodeQueryServiceServer
	omr        observability.MetricsRegistry
	schemaRepo metadata.Repo
	curNode    *databasev1.Node
	protector  protector.Memory
	traceSVC   *traceService
	stopCh     chan struct{}
	*indexRuleRegistryServer
	*measureRegistryServer
	streamSVC     *streamService
	barrierSVC    *barrierService
	nodeStatusSVC *property.NodeSchemaStatusServer
	exportSVC     *exportService
	importSVC     *importService
	*streamRegistryServer
	measureSVC *measureService
	bydbQLSVC  *bydbQLService
	log        *logger.Logger
	*propertyRegistryServer
	ser         *grpclib.Server
	tlsReloader *pkgtls.Reloader
	*propertyServer
	*topNAggregationRegistryServer
	*groupRegistryServer
	*traceRegistryServer
	authReloader *auth.Reloader
	groupRepo    *groupRepo
	*indexRuleBindingRegistryServer
	metrics                  *metrics
	routeTableProviders      map[string]route.TableProvider
	keyFile                  string
	authConfigFile           string
	addr                     string
	accessLogRootPath        string
	certFile                 string
	host                     string
	bydbqlTopKParamMode      string
	bydbqlParamMode          paramMode
	accessLogRecorders       []accessLogRecorder
	queryAccessLogRecorders  []queryAccessLogRecorder
	maxRecvMsgSize           run.Bytes
	grpcBufferMemoryRatio    float64
	bydbqlSlowThreshold      time.Duration
	bydbqlTopKLogInterval    time.Duration
	bydbqlTopKSlowTTL        time.Duration
	bydbqlTopKReparseTTL     time.Duration
	bydbqlCacheSize          int
	bydbqlCacheMaxBytes      int
	lifecycleMu              sync.Mutex
	port                     uint32
	stopping                 bool
	tls                      bool
	enableIngestionAccessLog bool
	enableQueryAccessLog     bool
	accessLogSampled         bool
	healthAuthEnabled        bool
}

// NewServer returns a new gRPC server.
func NewServer(_ context.Context, tir1Client, tir2Client, broadcaster queue.Client,
	schemaRegistry metadata.Repo, nr NodeRegistries, omr observability.MetricsRegistry,
	protectorService protector.Memory, routeProviders map[string]route.TableProvider,
) Server {
	gr := &groupRepo{
		resourceOpts: make(map[string]*commonv1.ResourceOpts),
		inflight:     make(map[string]*groupInflight),
	}
	// The trace write path and the import share one write session config, so the import retries
	// a busy data node with the same bounds as a trace write.
	writeConfig := &writeSessionConfig{}
	er := &entityRepo{entitiesMap: make(map[identity]partition.Locator), measureMap: make(map[identity]*databasev1.Measure)}
	streamSVC := &streamService{
		discoveryService: newDiscoveryService(schema.KindStream, schemaRegistry, nr.StreamLiaisonNodeRegistry, gr),
		pipeline:         tir1Client,
		broadcaster:      broadcaster,
		queryBudget:      protector.QueryBudgetFor(protectorService),
		protector:        protectorService,
	}
	measureSVC := &measureService{
		discoveryService: newDiscoveryServiceWithEntityRepo(schema.KindMeasure, schemaRegistry, nr.MeasureLiaisonNodeRegistry, gr, er),
		pipeline:         tir1Client,
		broadcaster:      broadcaster,
		queryBudget:      protector.QueryBudgetFor(protectorService),
		protector:        protectorService,
	}
	traceSVC := &traceService{
		discoveryService: newDiscoveryService(schema.KindTrace, schemaRegistry, nr.TraceLiaisonNodeRegistry, gr),
		pipeline:         tir1Client,
		broadcaster:      broadcaster,
		queryBudget:      protector.QueryBudgetFor(protectorService),
		protector:        protectorService,
		writeConfig:      writeConfig,
	}
	propertyService := &propertyServer{
		schemaRegistry:   schemaRegistry,
		pipeline:         tir2Client,
		nodeRegistry:     nr.PropertyNodeRegistry,
		discoveryService: newDiscoveryService(schema.KindProperty, schemaRegistry, nr.PropertyNodeRegistry, gr),
		queryBudget:      protector.QueryBudgetFor(protectorService),
	}
	bydbQLSchemaSource := &entityRepoSchemaSource{
		revisions: schemaRevisionRegistry(schemaRegistry),
		measures:  measureSVC.entityRepo,
		streams:   streamSVC.entityRepo,
		traces:    traceSVC.entityRepo,
	}
	bydbQLSVC := &bydbQLService{
		planSource:     bydbQLSchemaSource,
		repo:           schemaRegistry,
		transformer:    bydbql.NewTransformerWithSource(schemaRegistry, bydbQLSchemaSource),
		streamSvc:      streamSVC,
		measureSvc:     measureSVC,
		traceSvc:       traceSVC,
		propertyServer: propertyService,
	}

	var nodeStatusSVC *property.NodeSchemaStatusServer
	var cacheProvider func() barrierCacheReader
	if svc, svcOk := schemaRegistry.(metadata.Service); svcOk {
		cacheProvider = func() barrierCacheReader {
			inner := svc.SchemaRegistry()
			if inner == nil {
				return nil
			}
			bc, bcOk := inner.(barrierCacheReader)
			if !bcOk {
				return nil
			}
			return bc
		}
		// Phase 2 Step 2.1: every cluster member with a schema cache exposes
		// NodeSchemaStatusService so peer liaisons (Step 2.2 fan-out) can
		// probe this liaison's cache identically to a data node. The receiving
		// liaison probes itself in-process via the barrier above; remote peers
		// reach this same cache through the gRPC service. Resolution is
		// deferred to request time (closure) because the metadata service
		// populates SchemaRegistry in PreRun, after NewServer has already
		// run — capturing a snapshot here would skip registration permanently.
		nodeStatusSVC = property.NewNodeSchemaStatusServerForRegistryWithNodeRepo(
			func() *property.SchemaRegistry {
				reg, regOk := svc.SchemaRegistry().(*property.SchemaRegistry)
				if !regOk {
					return nil
				}
				return reg
			},
			svc.NodeRepoRegistry,
		)
	}
	s := &server{
		omr:           omr,
		streamSVC:     streamSVC,
		measureSVC:    measureSVC,
		traceSVC:      traceSVC,
		bydbQLSVC:     bydbQLSVC,
		groupRepo:     gr,
		nodeStatusSVC: nodeStatusSVC,
		streamRegistryServer: &streamRegistryServer{
			schemaRegistry: schemaRegistry,
		},
		indexRuleBindingRegistryServer: &indexRuleBindingRegistryServer{
			schemaRegistry: schemaRegistry,
		},
		indexRuleRegistryServer: &indexRuleRegistryServer{
			schemaRegistry: schemaRegistry,
		},
		measureRegistryServer: &measureRegistryServer{
			schemaRegistry: schemaRegistry,
		},
		groupRegistryServer: &groupRegistryServer{
			schemaRegistry: schemaRegistry,
			dataClient:     tir2Client,
			standalone:     routeProviders["tire2"] == nil,
		},
		topNAggregationRegistryServer: &topNAggregationRegistryServer{
			schemaRegistry: schemaRegistry,
		},
		propertyServer: propertyService,
		propertyRegistryServer: &propertyRegistryServer{
			schemaRegistry: schemaRegistry,
		},
		traceRegistryServer: &traceRegistryServer{
			schemaRegistry: schemaRegistry,
		},
		schemaRepo:          schemaRegistry,
		authReloader:        auth.InitAuthReloader(),
		protector:           protectorService,
		routeTableProviders: routeProviders,
	}
	// Phase 2 Step 2.2: wire the cluster-wide AwaitRevisionApplied fan-out.
	// Tier1 (peer liaisons) and tier2 (data nodes) connection pools are
	// borrowed via the queue.Client interface added in #1109; the receiving
	// liaison's name is read from s.curNode, which initCurrentNode populates
	// during PreRun — hence the closure indirection. The explicit nil check
	// covers the test-context case where ContextNodeKey is unset and
	// initCurrentNode leaves curNode nil; an empty selfName makes the
	// barrier exclude self from the watched set, which is the correct
	// behavior for headless test fixtures.
	selfName := func() string {
		if s.curNode == nil {
			return ""
		}
		return s.curNode.GetMetadata().GetName()
	}
	if cacheProvider != nil {
		s.barrierSVC = newBarrierServiceCluster(
			cacheProvider,
			func() queue.Client { return tir1Client },
			func() queue.Client { return tir2Client },
			selfName,
		)
	}
	s.exportSVC = newExportService(tir2Client, routeProviders["tire2"], selfName, logger.GetLogger("liaison-export"))
	s.importSVC = newImportService(importDeps{
		groups: func(ctx context.Context, name string) (*commonv1.Group, error) {
			return schemaRegistry.GroupRegistry().GetGroup(ctx, name)
		},
		listGroups: func(ctx context.Context) ([]*commonv1.Group, error) {
			return schemaRegistry.GroupRegistry().ListGroup(ctx)
		},
		dataNodes: map[commonv1.Catalog]NodeRegistry{
			commonv1.Catalog_CATALOG_STREAM:   selectorRegistry(nr.StreamDataNodeSelector),
			commonv1.Catalog_CATALOG_MEASURE:  selectorRegistry(nr.MeasureDataNodeSelector),
			commonv1.Catalog_CATALOG_TRACE:    selectorRegistry(nr.TraceDataNodeSelector),
			commonv1.Catalog_CATALOG_PROPERTY: nr.PropertyNodeRegistry,
		},
		properties: func(ctx context.Context, md *commonv1.Metadata) (*databasev1.Property, error) {
			return schemaRegistry.PropertyRegistry().GetProperty(ctx, md)
		},
		selfNode:    selfName,
		tire2:       tir2Client,
		routeTable:  routeProviders["tire2"],
		groupRepo:   gr,
		streams:     streamSVC.discoveryService,
		measures:    measureSVC.discoveryService,
		traces:      traceSVC.discoveryService,
		writeConfig: writeConfig,
	}, logger.GetLogger("liaison-import"))
	s.accessLogRecorders = []accessLogRecorder{streamSVC, measureSVC, traceSVC, s.propertyServer}
	s.queryAccessLogRecorders = []queryAccessLogRecorder{streamSVC, measureSVC, traceSVC, s.propertyServer, bydbQLSVC}

	return s
}

func (s *server) PreRun(ctx context.Context) error {
	s.log = logger.GetLogger("liaison-grpc")
	s.initCurrentNode(ctx)

	var err error
	if s.accessLogRootPath != "" {
		if s.accessLogRootPath, err = banyandbpath.Get(s.accessLogRootPath); err != nil {
			return err
		}
		s.accessLogRootPath = filepath.Join(s.accessLogRootPath, "accesslog")
		lfs := fslib.NewLocalFileSystemWithLogger(s.log.Named("accesslog"))
		lfs.MkdirIfNotExist(s.accessLogRootPath, fslib.Mode(storage.DirPerm))
	}
	if s.certFile != "" {
		if s.certFile, err = banyandbpath.Get(s.certFile); err != nil {
			return err
		}
	}
	if s.keyFile != "" {
		if s.keyFile, err = banyandbpath.Get(s.keyFile); err != nil {
			return err
		}
	}
	if s.authConfigFile != "" {
		if s.authConfigFile, err = banyandbpath.Get(s.authConfigFile); err != nil {
			return err
		}
	}

	s.streamSVC.setLogger(s.log.Named("stream-t1"))
	s.measureSVC.setLogger(s.log)
	s.traceSVC.setLogger(s.log.Named("trace"))
	s.propertyServer.SetLogger(s.log)
	s.bydbQLSVC.setLogger(s.log.Named("bydbql"))
	s.measureRegistryServer.log = s.log.Named("measure-registry")
	s.topNAggregationRegistryServer.log = s.log.Named("topn-registry")
	s.groupRegistryServer.deletionTaskManager = newGroupDeletionTaskManager(
		s.groupRegistryServer.schemaRegistry, s.propertyServer, s.groupRepo, s.log.Named("group-deletion"),
	)
	if initErr := s.groupRegistryServer.deletionTaskManager.initPropertyStorage(ctx); initErr != nil {
		return initErr
	}
	components := []*discoveryService{
		s.streamSVC.discoveryService,
		s.measureSVC.discoveryService,
		s.traceSVC.discoveryService,
		s.propertyServer.discoveryService,
	}
	s.schemaRepo.RegisterHandler("liaison", schema.KindGroup, s.groupRepo)
	for _, c := range components {
		c.SetLogger(s.log)
		if err := c.initialize(); err != nil {
			return err
		}
	}
	if s.authConfigFile != "" {
		if err := s.authReloader.ConfigAuthReloader(s.authConfigFile, s.healthAuthEnabled, s.log); err != nil {
			return err
		}
	}

	if s.enableIngestionAccessLog {
		for _, alr := range s.accessLogRecorders {
			if err := alr.activeIngestionAccessLog(s.accessLogRootPath, s.accessLogSampled); err != nil {
				return err
			}
		}
	}

	if s.enableQueryAccessLog {
		for _, qalr := range s.queryAccessLogRecorders {
			if err := qalr.activeQueryAccessLog(s.accessLogRootPath, s.accessLogSampled); err != nil {
				return err
			}
		}
	}
	metrics := newMetrics(s.omr.With(liaisonGrpcScope), s.omr.With(observability.RootScope))
	s.metrics = metrics
	if s.authConfigFile != "" {
		s.authReloader.SetPolicyObserver(metrics)
	}
	s.streamSVC.metrics = metrics
	s.measureSVC.metrics = metrics
	s.traceSVC.metrics = metrics
	s.bydbQLSVC.metrics = metrics
	s.bydbQLSVC.cache = newPreparedCache(s.bydbqlCacheSize, s.bydbqlCacheMaxBytes, metrics)
	s.bydbQLSVC.planCache = newCompiledPlanCache(defaultPlanCacheConfig(s.protector),
		s.bydbQLSVC.planSource, s.bydbQLSVC.transformer, metrics)
	s.bydbQLSVC.slowThreshold = s.bydbqlSlowThreshold
	s.bydbQLSVC.paramMode = s.bydbqlParamMode
	// The dump goroutine lives for the server's lifetime and is stopped by GracefulStop(),
	// so it is rooted at a background context rather than PreRun's setup context.
	s.bydbQLSVC.dumper = newTopKDumper(s.bydbqlTopKLogInterval, s.bydbqlTopKReparseTTL, s.bydbqlTopKSlowTTL, s.bydbQLSVC.l) //nolint:contextcheck
	s.propertyServer.metrics = metrics
	if s.barrierSVC != nil {
		s.barrierSVC.metrics = metrics
		s.barrierSVC.l = s.log.Named("barrier")
	}
	s.streamRegistryServer.metrics = metrics
	s.indexRuleBindingRegistryServer.metrics = metrics
	s.indexRuleRegistryServer.metrics = metrics
	s.measureRegistryServer.metrics = metrics
	s.groupRegistryServer.metrics = metrics
	s.topNAggregationRegistryServer.metrics = metrics
	s.propertyRegistryServer.metrics = metrics
	s.traceRegistryServer.metrics = metrics

	if s.tls {
		var err error
		s.tlsReloader, err = pkgtls.NewReloader(s.certFile, s.keyFile, s.log)
		if err != nil {
			s.log.Error().Err(err).Msg("Failed to initialize TLSReloader for gRPC")
			return err
		}
	}
	return nil
}

func (s *server) initCurrentNode(ctx context.Context) {
	nodeVal := ctx.Value(common.ContextNodeKey)
	roleVal := ctx.Value(common.ContextNodeRolesKey)
	if nodeVal == nil || roleVal == nil {
		return
	}
	node := nodeVal.(common.Node)
	nodeRoles := roleVal.([]databasev1.Role)
	s.curNode = node.ToProtoNode(nodeRoles)
}

// GetCurrentNode returns the current node information.
func (s *server) GetCurrentNode(context.Context, *databasev1.GetCurrentNodeRequest) (*databasev1.GetCurrentNodeResponse, error) {
	return &databasev1.GetCurrentNodeResponse{
		Node: s.curNode,
	}, nil
}

func (s *server) Name() string {
	return "grpc"
}

func (s *server) Role() databasev1.Role {
	return databasev1.Role_ROLE_LIAISON
}

func (s *server) GetPort() *uint32 {
	return &s.port
}

// GetAuthReloader returns auth reloader (for httpserver).
func (s *server) GetAuthReloader() *auth.Reloader {
	return s.authReloader
}

func (s *server) FlagSet() *run.FlagSet {
	fs := run.NewFlagSet("grpc")
	s.maxRecvMsgSize = defaultRecvSize
	fs.VarP(&s.maxRecvMsgSize, "max-recv-msg-size", "", "the size of max receiving message")
	fs.BoolVar(&s.tls, "tls", false, "connection uses TLS if true, else plain TCP")
	fs.StringVar(&s.certFile, "cert-file", "", "the TLS cert file")
	fs.StringVar(&s.keyFile, "key-file", "", "the TLS key file")
	fs.StringVar(&s.authConfigFile, "auth-config-file", "", "Path to the authentication config file (YAML format)")
	fs.BoolVar(&s.healthAuthEnabled, "enable-health-auth", false, "enable authentication for health check")
	fs.StringVar(&s.host, "grpc-host", "", "the host of banyand listens")
	fs.Uint32Var(&s.port, "grpc-port", 17912, "the port of banyand listens")
	fs.BoolVar(&s.enableIngestionAccessLog, "enable-ingestion-access-log", false, "enable ingestion access log")
	fs.BoolVar(&s.enableQueryAccessLog, "enable-query-access-log", false, "enable query access log")
	fs.StringVar(&s.accessLogRootPath, "access-log-root-path", "", "access log root path")
	fs.BoolVar(&s.accessLogSampled, "access-log-sampled", false, "if true, requests may be dropped when the channel is full; if false, requests are never dropped")
	fs.DurationVar(&s.streamSVC.writeTimeout, "stream-write-timeout", defaultWriteTimeout, "timeout for writing stream among liaison nodes")
	fs.DurationVar(&s.measureSVC.writeTimeout, "measure-write-timeout", defaultWriteTimeout, "timeout for writing measure among liaison nodes")
	fs.DurationVar(&s.traceSVC.writeTimeout, "trace-write-timeout", defaultWriteTimeout, "timeout for writing trace among liaison nodes")
	fs.DurationVar(&s.measureSVC.maxWaitDuration, "measure-metadata-cache-wait-duration", 0,
		"the maximum duration to wait for metadata cache to load (for testing purposes)")
	fs.DurationVar(&s.streamSVC.maxWaitDuration, "stream-metadata-cache-wait-duration", 0,
		"the maximum duration to wait for metadata cache to load (for testing purposes)")
	fs.DurationVar(&s.traceSVC.maxWaitDuration, "trace-metadata-cache-wait-duration", 0,
		"the maximum duration to wait for metadata cache to load (for testing purposes)")
	fs.IntVar(&s.propertyServer.repairQueueCount, "property-repair-queue-count", 128, "the number of queues for property repair")
	fs.IntVar(&s.bydbqlCacheSize, "bydbql-prepared-cache-size", 4000,
		"max number of prepared BydbQL statements cached on the query path; 0 disables the cache")
	fs.IntVar(&s.bydbqlCacheMaxBytes, "bydbql-prepared-cache-max-bytes", 10*1024*1024,
		"max total estimated size (bytes) of the cached BydbQL prepared statements; 0 removes the byte bound")
	fs.DurationVar(&s.bydbqlSlowThreshold, "bydbql-slow-query-threshold", time.Second,
		"end-to-end latency above which a BydbQL query is counted as slow; 0 disables slow-query tracking")
	fs.DurationVar(&s.bydbqlTopKLogInterval, "bydbql-topk-log-interval", 5*time.Minute,
		"how often to log the top BydbQL cache-miss and slow queries; 0 disables the top-K log")
	fs.DurationVar(&s.bydbqlTopKSlowTTL, "bydbql-topk-slow-ttl", 24*time.Hour,
		"drop a slow-query top-K entry whose query has not been slow again for this long; 0 keeps it for the process lifetime")
	fs.DurationVar(&s.bydbqlTopKReparseTTL, "bydbql-topk-reparse-ttl", 24*time.Hour,
		"drop a cache-miss top-K entry whose template has not been re-parsed again for this long; 0 keeps it for the process lifetime")
	fs.StringVar(&s.bydbqlTopKParamMode, "bydbql-topk-param-mode", string(paramModeFingerprint),
		"how much of a slow query's bound parameters to include in the top-K log: "+
			"none omits them; fingerprint reports each string's length plus an unsalted digest that "+
			"correlates repeats of the same value without revealing it; raw logs string values verbatim "+
			"and must only be used when the log destination is trusted, as parameters may contain user data")
	s.grpcBufferMemoryRatio = 0.1
	fs.Float64Var(&s.grpcBufferMemoryRatio, "grpc-buffer-memory-ratio", 0.1,
		"ratio of memory limit to use for gRPC buffer size calculation (0.0 < ratio <= 1.0)")
	return fs
}

// validateParamMode resolves the --bydbql-topk-param-mode flag once, at startup, so an
// invalid value fails the process instead of silently degrading the log. An empty value
// means the flag was never registered — a server constructed directly rather than from a
// parsed FlagSet — and resolves to the same default the flag declares, because "unset" is
// not the same thing as "invalid".
func (s *server) validateParamMode() error {
	if s.bydbqlTopKParamMode == "" {
		s.bydbqlParamMode = paramModeFingerprint
		return nil
	}
	mode, err := parseParamMode(s.bydbqlTopKParamMode)
	if err != nil {
		return err
	}
	s.bydbqlParamMode = mode
	return nil
}

func (s *server) Validate() error {
	activation := ServiceActivation{
		SchemaBarrier:    s.barrierSVC != nil,
		NodeSchemaStatus: s.nodeStatusSVC != nil,
	}
	registered := RegisteredMethods(activation)
	if s.canRegisterServices() {
		validationServer := grpclib.NewServer()
		s.registerServices(validationServer)
		registered = RegisteredServiceMethods(validationServer.GetServiceInfo())
	}
	activePolicies := ActiveMethodPolicies(activation)
	if policyErr := ValidateMethodPolicies(activePolicies, registered); policyErr != nil {
		return policyErr
	}
	s.addr = net.JoinHostPort(s.host, strconv.FormatUint(uint64(s.port), 10))
	if s.addr == ":" {
		return errNoAddr
	}
	if s.enableIngestionAccessLog && s.accessLogRootPath == "" {
		return errAccessLogRootPath
	}
	if s.grpcBufferMemoryRatio <= 0.0 || s.grpcBufferMemoryRatio > 1.0 {
		return errors.Errorf("grpc-buffer-memory-ratio must be in range (0.0, 1.0], got %f", s.grpcBufferMemoryRatio)
	}
	if err := s.validateParamMode(); err != nil {
		return err
	}
	if !s.tls {
		return nil
	}
	if s.certFile == "" {
		return errServerCert
	}
	if s.keyFile == "" {
		return errServerKey
	}
	return nil
}

func (s *server) canRegisterServices() bool {
	return s.streamSVC != nil && s.measureSVC != nil && s.traceSVC != nil && s.bydbQLSVC != nil &&
		s.groupRegistryServer != nil && s.indexRuleBindingRegistryServer != nil && s.indexRuleRegistryServer != nil &&
		s.streamRegistryServer != nil && s.measureRegistryServer != nil && s.propertyServer != nil &&
		s.topNAggregationRegistryServer != nil && s.propertyRegistryServer != nil && s.traceRegistryServer != nil
}

func (s *server) Serve() run.StopNotify {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.stopCh != nil {
		return s.stopCh
	}
	s.stopCh = make(chan struct{})
	if s.stopping {
		close(s.stopCh)
		return s.stopCh
	}
	opts, startErr := s.startReloaders()
	if startErr != nil {
		s.log.Error().Err(startErr).Msg("Failed to start reloaders for gRPC")
		close(s.stopCh)
		return s.stopCh
	}
	grpcPanicRecoveryHandler := func(ctx context.Context, p any) error {
		s.metrics.totalPanic.Inc(1)
		return panicdiag.GRPCRecoveryHandler(s.log, "grpc.liaison")(ctx, p)
	}

	streamChain := []grpclib.StreamServerInterceptor{
		panicdiag.BreadcrumbStreamInterceptor(),
		grpc_validator.StreamServerInterceptor(),
		recovery.StreamServerInterceptor(recovery.WithRecoveryHandlerContext(grpcPanicRecoveryHandler)),
	}
	unaryChain := []grpclib.UnaryServerInterceptor{
		panicdiag.BreadcrumbUnaryInterceptor(),
	}
	if s.authConfigFile != "" {
		streamChain = append(streamChain, NewAuthorizationStreamInterceptor(s.authReloader, GlobalMethodPolicies(), s.metrics))
		unaryChain = append(unaryChain, NewAuthorizationInterceptor(s.authReloader, GlobalMethodPolicies(), s.metrics))
	}
	unaryChain = append(unaryChain,
		grpc_validator.UnaryServerInterceptor(),
		newQueryLatencyInterceptor(s.metrics),
		recovery.UnaryServerInterceptor(recovery.WithRecoveryHandlerContext(grpcPanicRecoveryHandler)),
	)
	if s.protector != nil {
		streamChain = append(streamChain, s.protectorLoadSheddingInterceptor)
	}

	// Calculate dynamic buffer sizes based on available memory
	connWindowSize, streamWindowSize := s.calculateGrpcBufferSizes()
	if connWindowSize > 0 && streamWindowSize > 0 {
		opts = append(opts,
			grpclib.InitialConnWindowSize(connWindowSize),
			grpclib.InitialWindowSize(streamWindowSize),
		)
	} else if s.log != nil {
		s.log.Warn().Msg("using gRPC default buffer sizes")
	}

	opts = append(opts, grpclib.MaxRecvMsgSize(int(s.maxRecvMsgSize)),
		grpclib.StatsHandler(queryAdmissionStatsHandler{}),
		grpclib.ChainUnaryInterceptor(unaryChain...),
		grpclib.ChainStreamInterceptor(streamChain...),
	)
	s.ser = grpclib.NewServer(opts...)

	s.registerServices(s.ser)

	s.propertyServer.startRepairQueue(s.stopCh)
	s.log.Info().Str("addr", s.addr).Msg("Starting gRPC server")
	go func() {
		lis, err := net.Listen("tcp", s.addr)
		if err != nil {
			s.log.Error().Err(err).Msg("Failed to listen")
			close(s.stopCh)
			return
		}
		s.log.Info().Str("addr", s.addr).Msg("Listening to")
		err = s.ser.Serve(lis)
		if err != nil {
			s.log.Error().Err(err).Msg("server is interrupted")
		}
		close(s.stopCh)
	}()
	return s.stopCh
}

// startReloaders starts the TLS and auth file watchers and returns the gRPC options they contribute.
// A TLS watcher that was already started is stopped when the auth watcher fails to start.
func (s *server) startReloaders() ([]grpclib.ServerOption, error) {
	var opts []grpclib.ServerOption
	if s.tls {
		if err := s.tlsReloader.Start(context.Background()); err != nil {
			return nil, fmt.Errorf("failed to start TLSReloader: %w", err)
		}
		s.log.Info().Str("certFile", s.certFile).Str("keyFile", s.keyFile).Msg("Starting TLS file monitoring")
		opts = append(opts, grpclib.Creds(credentials.NewTLS(s.tlsReloader.GetTLSConfig())))
	}
	if s.authConfigFile != "" {
		if err := s.authReloader.Start(); err != nil {
			s.stopTLSReloader()
			return nil, fmt.Errorf("failed to start authReloader: %w", err)
		}
		s.log.Info().Str("authConfigFile", s.authConfigFile).Msg("Starting auth config file monitoring")
	}
	return opts, nil
}

// stopTLSReloader stops the TLS file watcher when TLS is enabled.
func (s *server) stopTLSReloader() {
	if s.tls && s.tlsReloader != nil {
		s.tlsReloader.Stop()
	}
}

// stopReloaders stops the TLS and auth file watchers.
func (s *server) stopReloaders() {
	s.stopTLSReloader()
	if s.authConfigFile != "" && s.authReloader != nil {
		s.authReloader.Stop()
	}
}

// closeBackgroundResources stops the top-K dumper and closes the enabled access logs.
func (s *server) closeBackgroundResources() {
	// The top-K dumper is independent of the access log, so stop its goroutine
	// unconditionally (nil-safe when the feature is disabled).
	if s.bydbQLSVC != nil {
		s.bydbQLSVC.dumper.close()
	}
	if s.enableIngestionAccessLog {
		for _, alr := range s.accessLogRecorders {
			alr.closeIngestionAccessLog()
		}
	}
	if s.enableQueryAccessLog {
		for _, qalr := range s.queryAccessLogRecorders {
			qalr.closeQueryAccessLog()
		}
	}
}

func (s *server) registerServices(grpcServer *grpclib.Server) {
	commonv1.RegisterServiceServer(grpcServer, &apiVersionService{})
	streamv1.RegisterStreamServiceServer(grpcServer, s.streamSVC)
	measurev1.RegisterMeasureServiceServer(grpcServer, s.measureSVC)
	tracev1.RegisterTraceServiceServer(grpcServer, s.traceSVC)
	bydbqlv1.RegisterBydbQLServiceServer(grpcServer, s.bydbQLSVC)
	databasev1.RegisterGroupRegistryServiceServer(grpcServer, s.groupRegistryServer)
	databasev1.RegisterIndexRuleBindingRegistryServiceServer(grpcServer, s.indexRuleBindingRegistryServer)
	databasev1.RegisterIndexRuleRegistryServiceServer(grpcServer, s.indexRuleRegistryServer)
	databasev1.RegisterStreamRegistryServiceServer(grpcServer, s.streamRegistryServer)
	databasev1.RegisterMeasureRegistryServiceServer(grpcServer, s.measureRegistryServer)
	propertyv1.RegisterPropertyServiceServer(grpcServer, s.propertyServer)
	databasev1.RegisterTopNAggregationRegistryServiceServer(grpcServer, s.topNAggregationRegistryServer)
	databasev1.RegisterSnapshotServiceServer(grpcServer, s)
	databasev1.RegisterPropertyRegistryServiceServer(grpcServer, s.propertyRegistryServer)
	databasev1.RegisterTraceRegistryServiceServer(grpcServer, s.traceRegistryServer)
	databasev1.RegisterClusterStateServiceServer(grpcServer, s)
	databasev1.RegisterNodeQueryServiceServer(grpcServer, s)
	transferv1.RegisterExportServiceServer(grpcServer, s.exportSVC)
	transferv1.RegisterImportServiceServer(grpcServer, s.importSVC)
	if s.barrierSVC != nil {
		schemav1.RegisterSchemaBarrierServiceServer(grpcServer, s.barrierSVC)
	}
	if s.nodeStatusSVC != nil {
		clusterv1.RegisterNodeSchemaStatusServiceServer(grpcServer, s.nodeStatusSVC)
	}
	grpc_health_v1.RegisterHealthServer(grpcServer, health.NewServer())
}

// protectorLoadSheddingInterceptor rejects streams when memory pressure is high.
func (s *server) protectorLoadSheddingInterceptor(srv interface{}, ss grpclib.ServerStream, info *grpclib.StreamServerInfo, handler grpclib.StreamHandler) error {
	// Fail open if protector is not available
	if s.protector == nil {
		return handler(srv, ss)
	}

	// Get current memory state and update metric
	state := s.protector.State()
	if s.metrics != nil {
		stateValue := 0 // StateLow
		if state == protector.StateHigh {
			stateValue = 1 // StateHigh
		}
		s.metrics.updateMemoryState(stateValue)
	}

	if state == protector.StateHigh {
		// Extract service name from FullMethod (e.g., "/banyandb.stream.v1.StreamService/Write")
		serviceName := "unknown"
		if info != nil && info.FullMethod != "" {
			// Extract service name from FullMethod
			parts := strings.Split(info.FullMethod, "/")
			if len(parts) >= 2 {
				serviceName = parts[1]
			}
		}

		// Log rejection with metrics
		if s.log != nil {
			s.log.Warn().
				Str("service", info.FullMethod).
				Msg("rejecting new stream due to high memory pressure")
		}
		if s.metrics != nil {
			s.metrics.memoryLoadSheddingRejections.Inc(1, serviceName)
		}

		return status.Errorf(codes.ResourceExhausted, "server is under memory pressure, please retry later")
	}

	return handler(srv, ss)
}

// calculateGrpcBufferSizes calculates the gRPC buffer sizes based on available system memory.
// Returns (connWindowSize, streamWindowSize) in bytes.
// Returns (0, 0) if protector is unavailable, which will cause gRPC to use defaults.
func (s *server) calculateGrpcBufferSizes() (int32, int32) {
	// Fail open if protector is not available
	if s.protector == nil {
		if s.log != nil {
			s.log.Warn().Msg("protector unavailable, using gRPC default buffer sizes")
		}
		return 0, 0
	}

	// Get memory limit from protector
	memoryLimit := s.protector.GetLimit()
	if memoryLimit == 0 {
		if s.log != nil {
			s.log.Warn().Msg("memory limit not set, using gRPC default buffer sizes")
		}
		return 0, 0
	}

	// Calculate total buffer size: min(availableMemory * ratio, maxReasonableBufferSize)
	// Note: We use the memory limit (not available bytes) as the basis for calculation
	// to ensure consistent buffer sizing regardless of current usage
	totalBufferSize := uint64(float64(memoryLimit) * s.grpcBufferMemoryRatio)
	if totalBufferSize > maxReasonableBufferSize {
		totalBufferSize = maxReasonableBufferSize
	}

	// Split buffer size: 2/3 for connection-level, 1/3 for stream-level
	connWindowSize := int32(totalBufferSize * 2 / 3)
	streamWindowSize := int32(totalBufferSize * 1 / 3)

	if s.log != nil {
		s.log.Info().
			Uint64("memory_limit", memoryLimit).
			Float64("ratio", s.grpcBufferMemoryRatio).
			Int32("conn_window_size", connWindowSize).
			Int32("stream_window_size", streamWindowSize).
			Msg("calculated gRPC buffer sizes")
	}

	// Update metrics
	if s.metrics != nil {
		s.metrics.updateBufferSizeMetrics(connWindowSize, streamWindowSize)
	}

	return connWindowSize, streamWindowSize
}

// GetClusterState returns the current state of all nodes in the cluster organized by route tables.
func (s *server) GetClusterState(_ context.Context, _ *databasev1.GetClusterStateRequest) (*databasev1.GetClusterStateResponse, error) {
	if s.routeTableProviders == nil {
		return &databasev1.GetClusterStateResponse{RouteTables: map[string]*databasev1.RouteTable{}}, nil
	}

	routeTables := make(map[string]*databasev1.RouteTable, len(s.routeTableProviders))
	for routeKey, provider := range s.routeTableProviders {
		if provider == nil {
			s.log.Warn().Str("routeKey", routeKey).Msg("route table provider is nil")
			continue
		}

		routeTable := provider.GetRouteTable()
		if routeTable != nil {
			routeTables[routeKey] = routeTable
		}
	}

	return &databasev1.GetClusterStateResponse{RouteTables: routeTables}, nil
}

func (s *server) GracefulStop() {
	s.lifecycleMu.Lock()
	if s.stopping {
		s.lifecycleMu.Unlock()
		return
	}
	s.stopping = true
	ser := s.ser
	s.lifecycleMu.Unlock()

	if s.log != nil {
		s.log.Info().Msg("stopping")
	}
	if s.bydbQLSVC != nil {
		s.bydbQLSVC.planCache.Close()
	}
	s.stopReloaders()
	if ser == nil {
		s.closeBackgroundResources()
		return
	}

	stopped := make(chan struct{})
	go func() {
		ser.GracefulStop()
		s.closeBackgroundResources()
		close(stopped)
	}()

	t := time.NewTimer(10 * time.Second)
	select {
	case <-t.C:
		ser.Stop()
		// Stop cancels active RPCs but does not wait for their handlers.
		// GracefulStop does, including their in-flight write batches.
		<-stopped
		s.log.Info().Msg("force stopped")
	case <-stopped:
		t.Stop()
		s.log.Info().Msg("stopped gracefully")
	}
}

type accessLogRecorder interface {
	activeIngestionAccessLog(root string, sampled bool) error
	closeIngestionAccessLog()
}

type queryAccessLogRecorder interface {
	activeQueryAccessLog(root string, sampled bool) error
	closeQueryAccessLog()
}

func closeAccessLog(log accesslog.Log) {
	if log != nil {
		_ = log.Close()
	}
}
