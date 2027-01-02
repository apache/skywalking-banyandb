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

// Package pub implements the queue client.
package pub

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	pkgerrors "github.com/pkg/errors"
	"go.uber.org/multierr"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/common"
	apidata "github.com/apache/skywalking-banyandb/api/data"
	apiversion "github.com/apache/skywalking-banyandb/api/proto/banyandb"
	clusterv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/cluster/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	transferv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/transfer/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/meter"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	"github.com/apache/skywalking-banyandb/pkg/run"
	pkgtls "github.com/apache/skywalking-banyandb/pkg/tls"
)

var queuePubScope = observability.RootScope.SubScope("queue_pub")

var batchOpenDurationBuckets = meter.Buckets{1, 5, 10, 30, 60, 120, 300, 600, 1800, 3600, 21600, 86400}

// defaultHealthCheckInterval is how often the queue client re-checks the nodes it considers
// active, matching the property schema client's default. Without it the active set is only
// validated on admission and then by a request failing on it, so a dead node keeps absorbing
// queries — each paying the full broadcast timeout — until one of them evicts it.
const defaultHealthCheckInterval = 10 * time.Second

// defaultScanIdleTimeout is how long a Scan stream may stay silent, neither a chunk nor a
// heartbeat, before the publisher fails it. The publisher sends it to the data node, which heartbeats well within it.
const defaultScanIdleTimeout = 15 * time.Second

// ChunkedSyncClientConfig configures chunked sync client behavior.
type ChunkedSyncClientConfig struct {
	ChunkSize        uint32        // Size of each chunk in bytes
	EnableRetryOnOOO bool          // Enable retry on out-of-order errors
	MaxOOORetries    int           // Maximum retries for out-of-order chunks
	OOORetryDelay    time.Duration // Delay between retries
}

var (
	_ run.PreRunner = (*pub)(nil)
	_ run.Service   = (*pub)(nil)
	_ run.Config    = (*pub)(nil)

	_ grpchelper.ConnectionHandler[*client] = (*pub)(nil)
)

type pub struct {
	schema.UnimplementedOnInitHandler
	metadata            metadata.Repo
	handlers            map[bus.Topic]schema.EventHandler
	log                 *logger.Logger
	metrics             *pubMetrics
	migrationMetrics    *pubMigrationMetrics
	connMgr             *grpchelper.ConnManager[*client]
	closer              *run.Closer
	writableProbe       map[string]map[string]struct{}
	nodeCache           map[string]nodeInfo
	nativeQueries       map[*client]*nativeQueryConnection
	caCertPath          string
	caCertReloader      *pkgtls.Reloader
	prefix              string
	retryPolicy         string
	selfNode            string
	selfRole            string
	selfTier            string
	allowedRoles        []databasev1.Role
	healthCheckInterval time.Duration
	writableProbeMu     sync.Mutex
	nodeCacheMu         sync.RWMutex
	nativeQueryMu       sync.Mutex
	tlsEnabled          bool
	tlsInsecure         bool
	nativeQueriesClosed bool
}

// Option configures a client made by NewWithoutMetadata, which registers no
// flag set to configure it through.
type Option func(*pub)

// WithClientTLS makes the client dial with TLS. caCertPath verifies the
// server; empty, the system roots do. insecureSkipVerify skips verifying the
// server's certificate.
func WithClientTLS(caCertPath string, insecureSkipVerify bool) Option {
	return func(p *pub) {
		p.tlsEnabled = true
		p.caCertPath = caCertPath
		p.tlsInsecure = insecureSkipVerify
	}
}

// WithLogger names the logger the client and its connections log under.
func WithLogger(l *logger.Logger) Option {
	return func(p *pub) { p.log = l }
}

// nodeInfo caches the resolved role and tier for a remote node.
type nodeInfo struct {
	role string
	tier string
}

type pubMetrics struct {
	totalStarted               meter.Counter
	totalFinished              meter.Counter
	totalLatency               meter.Histogram
	totalErr                   meter.Counter
	sentBytes                  meter.Counter
	totalBatchStarted          meter.Counter
	totalBatchFinished         meter.Counter
	totalBatchLatency          meter.Histogram
	batchOpenDuration          meter.Histogram
	batchAdmissionDuration     meter.Histogram
	batchAdmissionTimeoutTotal meter.Counter
}

func newPubMetrics(factory observability.Factory) *pubMetrics {
	labels := []string{"operation", "group", "remote_node", "remote_role", "remote_tier"}
	return &pubMetrics{
		totalStarted:               factory.NewCounter("total_started", labels...),
		totalFinished:              factory.NewCounter("total_finished", labels...),
		totalLatency:               factory.NewHistogram("total_latency", meter.DefBuckets, labels...),
		totalErr:                   factory.NewCounter("total_err", append(labels, "error_type")...),
		sentBytes:                  factory.NewCounter("sent_bytes", labels...),
		totalBatchStarted:          factory.NewCounter("total_batch_started", labels...),
		totalBatchFinished:         factory.NewCounter("total_batch_finished", labels...),
		totalBatchLatency:          factory.NewHistogram("total_batch_latency", meter.BatchBuckets, labels...),
		batchOpenDuration:          factory.NewHistogram("batch_open_duration_seconds", batchOpenDurationBuckets, labels...),
		batchAdmissionDuration:     factory.NewHistogram("batch_admission_duration_seconds", meter.BatchBuckets, labels...),
		batchAdmissionTimeoutTotal: factory.NewCounter("batch_admission_timeout_total", labels...),
	}
}

// AddressOf implements grpchelper.ConnectionHandler.
func (p *pub) AddressOf(node *databasev1.Node) string {
	return node.GrpcAddress
}

// GetDialOptions implements grpchelper.ConnectionHandler.
func (p *pub) GetDialOptions() ([]grpc.DialOption, error) {
	return p.getClientTransportCredentials()
}

// NewClient implements grpchelper.ConnectionHandler.
func (p *pub) NewClient(conn *grpc.ClientConn, node *databasev1.Node) (*client, error) {
	md := schema.Metadata{
		TypeMeta: schema.TypeMeta{
			Name: node.Metadata.GetName(),
			Kind: schema.KindNode,
		},
		Spec: node,
	}
	return &client{
		client: clusterv1.NewServiceClient(conn),
		conn:   conn,
		md:     md,
	}, nil
}

// OnActive implements grpchelper.ConnectionHandler.
func (p *pub) OnActive(name string, c *client) {
	for _, h := range p.handlers {
		h.OnAddOrUpdate(c.md)
	}
	if node, ok := c.md.Spec.(*databasev1.Node); ok {
		info := resolveNodeInfo(node)
		p.nodeCacheMu.Lock()
		p.nodeCache[name] = info
		p.nodeCacheMu.Unlock()
	}
}

// OnInactive implements grpchelper.ConnectionHandler.
func (p *pub) OnInactive(name string, c *client) {
	if err := p.closeNativeQueryClient(c); err != nil {
		p.log.Warn().Err(err).Msg("failed to close native measure connection")
	}
	for _, h := range p.handlers {
		h.OnDelete(c.md)
	}
	p.writableProbeMu.Lock()
	delete(p.writableProbe, name)
	p.writableProbeMu.Unlock()
	p.nodeCacheMu.Lock()
	delete(p.nodeCache, name)
	p.nodeCacheMu.Unlock()
}

// resolveNodeInfo extracts role and tier from a Node spec.
func resolveNodeInfo(node *databasev1.Node) nodeInfo {
	info := nodeInfo{}
	for _, r := range node.GetRoles() {
		switch r {
		case databasev1.Role_ROLE_DATA:
			info.role = "data"
		case databasev1.Role_ROLE_LIAISON:
			info.role = "liaison"
		default:
			// ROLE_UNSPECIFIED, ROLE_META and any future roles are not queue peers.
		}
		if info.role != "" {
			break
		}
	}
	if node.GetLabels() != nil {
		info.tier = node.GetLabels()["type"]
	}
	return info
}

// getNodeInfo returns the cached nodeInfo for the named node.
func (p *pub) getNodeInfo(name string) nodeInfo {
	if p == nil {
		return nodeInfo{}
	}
	p.nodeCacheMu.RLock()
	info := p.nodeCache[name]
	p.nodeCacheMu.RUnlock()
	return info
}

// SetSelfNode sets the publisher's own node identity for sender stamping.
func (p *pub) SetSelfNode(name, role, tier string) {
	p.selfNode = name
	p.selfRole = role
	p.selfTier = tier
}

func (p *pub) FlagSet() *run.FlagSet {
	prefixFlag := func(name string) string {
		if p.prefix == "" {
			return name
		}
		return p.prefix + "-" + name
	}
	fs := run.NewFlagSet("queue-client")
	fs.BoolVar(&p.tlsEnabled, prefixFlag("client-tls"), false, fmt.Sprintf("enable client TLS for %s", p.prefix))
	fs.StringVar(&p.caCertPath, prefixFlag("client-ca-cert"), "", fmt.Sprintf("CA certificate file to verify the %s server", p.prefix))
	fs.DurationVar(&p.healthCheckInterval, prefixFlag("client-health-check-interval"), defaultHealthCheckInterval,
		fmt.Sprintf("how often to re-check active %s nodes and evict the unreachable ones; 0 disables the periodic check", p.prefix))
	return fs
}

func (p *pub) Validate() error {
	// simple sanity‑check: if TLS is on, a CA bundle must be provided
	if p.tlsEnabled && p.caCertPath == "" {
		return fmt.Errorf("TLS is enabled (--data-client-tls), but no CA certificate file was provided (--data-client-ca-cert is required)")
	}
	return nil
}

func (p *pub) Register(topic bus.Topic, handler schema.EventHandler) {
	p.handlers[topic] = handler
}

func (p *pub) GracefulStop() {
	if p.caCertReloader != nil {
		p.caCertReloader.Stop()
	}
	p.closer.Done()
	p.closer.CloseThenWait()
	if err := p.closeNativeQueryClients(); err != nil {
		p.log.Warn().Err(err).Msg("failed to close native measure connections")
	}
	p.connMgr.GracefulStop()
}

// Serve implements run.Service.
func (p *pub) Serve() run.StopNotify {
	// Start CA certificate reloader if enabled
	if p.caCertReloader != nil {
		if err := p.caCertReloader.Start(context.Background()); err != nil {
			p.log.Error().Err(err).Msg("Failed to start CA certificate reloader")
			stopCh := p.closer.CloseNotify()
			return stopCh
		}
		p.log.Info().Str("caCertPath", p.caCertPath).Msg("Started CA certificate file monitoring")

		// Listen for certificate update events
		certUpdateCh := p.caCertReloader.GetUpdateChannel()
		stopCh := p.closer.CloseNotify()
		if p.closer.AddRunning() {
			run.GoOrDie(context.Background(), "pub-cert-watcher", p.log, func(_ context.Context) {
				defer p.closer.Done()
				for {
					select {
					case <-certUpdateCh:
						p.log.Info().Msg("CA certificate updated, reconnecting clients")
						p.connMgr.ReconnectAll()
					case <-stopCh:
						return
					}
				}
			})
		}
		return stopCh
	}

	return p.closer.CloseNotify()
}

var bypassMatches = []MatchFunc{bypassMatch}

func bypassMatch(_ map[string]string) bool { return true }

func (p *pub) Broadcast(timeout time.Duration, topic bus.Topic, messages bus.Message) ([]bus.Future, error) {
	return p.broadcast(context.Background(), timeout, topic, messages)
}

// BroadcastContext applies the Go-only native measure receive guard when installed.
func (p *pub) BroadcastContext(ctx context.Context, timeout time.Duration, topic bus.Topic, messages bus.Message) ([]bus.Future, error) {
	return p.broadcast(ctx, timeout, topic, messages)
}

type nativeReceiveLimitKey struct{}

// selectNodes resolves the active nodes a message targets: every active node when
// the message carries no node selectors for its group, otherwise the nodes matching any
// of them. A message that names no group uses the selectors of every group. The value is the node's stage, see bus.NodeStream.
func (p *pub) selectNodes(messages bus.Message) (map[string]int, error) {
	nodes := p.connMgr.ActiveRegisteredNodes()
	if len(nodes) == 0 {
		return nil, errors.New("no active nodes")
	}
	names := make(map[string]int)
	selectors := messages.NodeSelectors()
	if group := messages.Group(); group != "" {
		own, ok := selectors[group]
		selectors = nil
		if ok {
			selectors = map[string][]string{group: own}
		}
	}
	if len(selectors) == 0 {
		for _, n := range nodes {
			names[n.Metadata.GetName()] = 0
		}
	} else {
		for _, sel := range selectors {
			var matches []MatchFunc
			if sel == nil {
				matches = bypassMatches
			} else {
				for _, s := range sel {
					var alternatives []MatchFunc
					for _, alternative := range strings.Split(s, bus.NodeSelectorOr) {
						selector, err := ParseLabelSelector(alternative)
						if err != nil {
							return nil, fmt.Errorf("failed to parse node selector: %w", err)
						}
						alternatives = append(alternatives, selector.Matches)
					}
					matches = append(matches, func(labels map[string]string) bool {
						return slices.ContainsFunc(alternatives, func(m MatchFunc) bool { return m(labels) })
					})
				}
			}
			for _, n := range nodes {
				for stage, m := range matches {
					if m(n.Labels) {
						names[n.Metadata.Name] = stage
						break
					}
				}
			}
		}
	}

	if l := p.log.Debug(); l.Enabled() {
		l.Msgf("selected nodes %v", names)
	}

	if len(names) == 0 {
		return nil, fmt.Errorf("no nodes match the selector %v", selectors)
	}
	return names, nil
}

func (p *pub) broadcast(ctx context.Context, timeout time.Duration, topic bus.Topic, messages bus.Message) ([]bus.Future, error) {
	names, err := p.selectNodes(messages)
	if err != nil {
		return nil, err
	}
	if scope, guarded := vectorized.NativeReceiveScopeFromContext(ctx); guarded && apidata.IsInternalMeasureQueryTopic(topic) {
		// Native measure streams use a dedicated64KiB static window. Reserve
		// every pending stream before opening any of them.
		capBytes, reserveErr := scope.ReserveFanout(len(names), nativeQueryReceiveWindow, maxReceiveMessageSize)
		if reserveErr != nil {
			return nil, reserveErr
		}
		ctx = context.WithValue(ctx, nativeReceiveLimitKey{}, capBytes)
	}
	futureCh := make(chan publishResult, len(names))
	var wg sync.WaitGroup
	for n := range names {
		wg.Add(1)
		go func(n string) {
			defer wg.Done()
			f, err, failoverEligible := p.publishContextOutcome(ctx, timeout, topic, bus.NewMessageWithNodeAndGroup(messages.ID(), n, messages.Group(), messages.Data()))
			futureCh <- publishResult{n: n, f: f, e: err, failoverEligible: failoverEligible}
		}(n)
	}
	go func() {
		wg.Wait()
		close(futureCh)
	}()
	var futures []bus.Future
	var errs error
	for f := range futureCh {
		if f.e != nil {
			errs = multierr.Append(errs, pkgerrors.Wrapf(f.e, "failed to publish message to %s", f.n))
			if f.failoverEligible {
				if p.closer.AddRunning() {
					//nolint:contextcheck // Failover outlives the query and must not inherit query admission or authentication state.
					run.Go(context.Background(), "pub-failover", p.log, func(ctx context.Context) {
						defer p.closer.Done()
						p.failover(ctx, f.n, common.NewErrorWithStatus(modelv1.Status_STATUS_INTERNAL_ERROR, f.e.Error()), topic)
					})
				}
			}
			continue
		}
		futures = append(futures, f.f)
	}

	if errs != nil {
		if _, guarded := vectorized.NativeReceiveScopeFromContext(ctx); guarded {
			for _, pending := range futures {
				if closer, ok := pending.(interface{ Close() error }); ok {
					errs = multierr.Append(errs, closer.Close())
				}
			}
		}
		return futures, fmt.Errorf("broadcast errors: %w", errs)
	}
	return futures, nil
}

type publishResult struct {
	f                bus.Future
	e                error
	n                string
	failoverEligible bool
}

func (p *pub) publish(timeout time.Duration, topic bus.Topic, messages ...bus.Message) (bus.Future, error) {
	return p.publishContext(context.Background(), timeout, topic, messages...)
}

func nativeReceiveCallOptions(ctx context.Context) []grpc.CallOption {
	if capBytes, guarded := ctx.Value(nativeReceiveLimitKey{}).(int); guarded {
		return []grpc.CallOption{grpc.MaxCallRecvMsgSize(capBytes), grpc.ForceCodecV2(nativeReceiveCodec{CodecV2: encoding.GetCodecV2("proto"), limit: capBytes})}
	}
	return nil
}

func (p *pub) publishContext(parent context.Context, timeout time.Duration, topic bus.Topic, messages ...bus.Message) (bus.Future, error) {
	f, err, _ := p.publishContextOutcome(parent, timeout, topic, messages...)
	return f, err
}

func (p *pub) publishContextOutcome(parent context.Context, timeout time.Duration, topic bus.Topic, messages ...bus.Message) (bus.Future, error, bool) {
	var err error
	failoverEligible := false
	_, receiveGuarded := parent.Value(nativeReceiveLimitKey{}).(int)
	f := &future{
		receiveGuarded: receiveGuarded,
		log:            p.log,
		metrics:        p.metrics,
	}
	for _, m := range messages {
		r, errSend := messageToRequest(topic, m)
		if errSend != nil {
			err = multierr.Append(err, fmt.Errorf("failed to marshal message[%d]: %w", m.ID(), errSend))
			continue
		}
		// Stamp sender identity so the receiver can label query/control queue
		// metrics by sender (topology). publish opens one stream per message, so
		// every request is the first frame of its stream — the sub captures it there.
		r.SenderNode = p.selfNode
		r.SenderRole = p.selfRole
		r.SenderTier = p.selfTier
		node := m.Node()
		group := m.Group()
		info := p.getNodeInfo(node)
		attempt, admitErr := p.connMgr.BeginAttempt(node)
		if admitErr != nil {
			err = multierr.Append(err, admitErr)
			continue
		}
		transferred := false
		func() {
			defer func() {
				if !transferred {
					attempt.Release()
				}
			}()
			ctx, cancel := context.WithTimeoutCause(parent, timeout, errFutureTimeout)
			streamClient := attempt.Client().client
			if receiveGuarded {
				queryStream, queryErr := p.nativeQueryClient(attempt.Client())
				if queryErr != nil {
					cancel()
					attempt.Finish(parent.Err(), queryErr)
					err = multierr.Append(err, queryErr)
					return
				}
				streamClient = queryStream
			}
			stream, errCreateStream := streamClient.Send(ctx, nativeReceiveCallOptions(parent)...)
			if errCreateStream != nil {
				cancel()
				if p.metrics != nil {
					p.metrics.totalErr.Inc(1, apidata.OperationOf(topic), group, node, info.role, info.tier, sendErrReasonSendError)
				}
				wrapped := fmt.Errorf("failed to get stream for node %s: %w", node, errCreateStream)
				outcome := attempt.Finish(parent.Err(), errCreateStream)
				if outcome == grpchelper.AttemptOutcomeFailure && grpchelper.IsFailoverError(errCreateStream) {
					failoverEligible = true
				}
				err = multierr.Append(err, wrapped)
				return
			}
			if sendErr := stream.Send(r); sendErr != nil {
				cancel()
				if p.metrics != nil {
					p.metrics.totalErr.Inc(1, apidata.OperationOf(topic), group, node, info.role, info.tier, sendErrReasonSendError)
				}
				wrapped := fmt.Errorf("failed to send message to node %s: %w", node, sendErr)
				outcome := attempt.Finish(parent.Err(), sendErr)
				if outcome == grpchelper.AttemptOutcomeFailure && grpchelper.IsFailoverError(sendErr) {
					failoverEligible = true
				}
				err = multierr.Append(err, wrapped)
				return
			}
			slot := &futureSlot{
				attempt:   attempt,
				callerCtx: parent,
				childCtx:  ctx,
				cancel:    cancel,
				state:     slotUnread,
			}
			f.mu.Lock()
			f.clients = append(f.clients, stream)
			f.cancelFn = append(f.cancelFn, cancel)
			f.slots = append(f.slots, slot)
			f.topics = append(f.topics, topic)
			f.nodes = append(f.nodes, node)
			f.groups = append(f.groups, group)
			f.roles = append(f.roles, info.role)
			f.tiers = append(f.tiers, info.tier)
			f.starts = append(f.starts, time.Now())
			f.mu.Unlock()
			// Started is recorded here (one stream per message); the matching
			// finished/latency is observed when the response is read in Get.
			if p.metrics != nil {
				p.metrics.totalStarted.Inc(1, apidata.OperationOf(topic), group, node, info.role, info.tier)
			}
			transferred = true
			slot.expiryStop = context.AfterFunc(ctx, func() { f.expireSlot(slot) })
		}()
	}
	if err != nil {
		if _, guarded := parent.Value(nativeReceiveLimitKey{}).(int); guarded {
			err = multierr.Append(err, f.Close())
		}
	}
	return f, err, failoverEligible
}

func (p *pub) Publish(_ context.Context, topic bus.Topic, messages ...bus.Message) (bus.Future, error) {
	// nolint: contextcheck
	return p.publish(15*time.Second, topic, messages...)
}

// GetRouteTable implements RouteTableProvider interface.
// Returns a RouteTable with all registered nodes and their health states.
func (p *pub) GetRouteTable() *databasev1.RouteTable {
	return p.connMgr.GetRouteTable()
}

// New returns a new queue client targeting the given node roles.
// If no roles are passed, it defaults to databasev1.Role_ROLE_DATA.
func New(metadata metadata.Repo, roles ...databasev1.Role) queue.Client {
	if len(roles) == 0 {
		roles = []databasev1.Role{databasev1.Role_ROLE_DATA}
	}
	var strBuilder strings.Builder
	for _, role := range roles {
		switch role {
		case databasev1.Role_ROLE_DATA:
			strBuilder.WriteString("data")
		case databasev1.Role_ROLE_LIAISON:
			strBuilder.WriteString("liaison")
		default:
			logger.Panicf("unknown role %s", role)
		}
	}
	p := &pub{
		metadata:      metadata,
		handlers:      make(map[bus.Topic]schema.EventHandler),
		closer:        run.NewCloser(1),
		allowedRoles:  roles,
		prefix:        strBuilder.String(),
		writableProbe: make(map[string]map[string]struct{}),
		nodeCache:     make(map[string]nodeInfo),
		retryPolicy:   retryPolicy,
	}
	return p
}

// NewWithoutMetadata returns a new queue client without metadata, defaulting to data nodes.
// sender_* fields are left empty for this lifecycle-tool publisher.
//
// If omr is non-nil, a parallel banyandb_lifecycle_migration_* metric family is
// registered on it. The regular banyandb_queue_pub_* family stays disabled because
// metadata is nil (PreRun gates it on metadata != nil). Pass nil to leave the
// migration metrics disabled (e.g. tests, or non-migration clients).
func NewWithoutMetadata(omr observability.MetricsRegistry, opts ...Option) queue.Client {
	p := New(nil, databasev1.Role_ROLE_DATA)
	pp := p.(*pub)
	pp.log = logger.GetLogger("queue-client")
	for _, opt := range opts {
		opt(pp)
	}
	// No HealthCheckInterval here, unlike PreRun: this constructor skips FlagSet, and its
	// callers (lifecycle migration, tests) are short-lived and do not all reach GracefulStop.
	// Starting a background prober they never stop would leak a goroutine, and the reactive
	// failover path already covers a batch job's much narrower exposure.
	pp.connMgr = grpchelper.NewConnManager(grpchelper.ConnManagerConfig[*client]{
		Handler:        pp,
		Logger:         pp.log,
		RetryPolicy:    pp.retryPolicy,
		MaxRecvMsgSize: maxReceiveMessageSize,
	})
	if omr != nil {
		pp.migrationMetrics = newPubMigrationMetrics(omr.With(lifecycleMigrationScope))
	}
	return p
}

func (p *pub) Name() string {
	return "queue-client-" + p.prefix
}

func (p *pub) PreRun(context.Context) error {
	if p.metadata != nil {
		p.metadata.RegisterHandler("queue-client", schema.KindNode, p)
	}

	p.log = logger.GetLogger("server-queue-pub-" + p.prefix)

	if p.metrics == nil && p.metadata != nil {
		if svc, ok := p.metadata.(metadata.Service); ok {
			if omr := svc.MetricsRegistry(); omr != nil {
				p.metrics = newPubMetrics(omr.With(queuePubScope))
			} else {
				p.log.Warn().Msg("queue_pub metrics disabled: MetricsRegistry returned nil")
			}
		} else {
			p.log.Warn().Msg("queue_pub metrics disabled: metadata does not implement metadata.Service")
		}
	}

	// Initialize connection manager with the pub as the handler
	p.connMgr = grpchelper.NewConnManager(grpchelper.ConnManagerConfig[*client]{ //nolint:contextcheck // health check runs in background goroutine
		Handler:             p,
		Logger:              p.log,
		RetryPolicy:         p.retryPolicy,
		MaxRecvMsgSize:      maxReceiveMessageSize,
		HealthCheckInterval: p.healthCheckInterval,
	})

	// Initialize CA certificate reloader if TLS is enabled and CA cert path is provided
	if p.tlsEnabled && p.caCertPath != "" {
		var err error
		p.caCertReloader, err = pkgtls.NewClientCertReloader(p.caCertPath, p.log)
		if err != nil {
			return pkgerrors.Wrapf(err, "failed to initialize CA certificate reloader for %s", p.prefix)
		}
		p.log.Info().Str("caCertPath", p.caCertPath).Msg("Initialized CA certificate reloader")
	}

	return nil
}

func messageToRequest(topic bus.Topic, m bus.Message) (*clusterv1.SendRequest, error) {
	r := &clusterv1.SendRequest{
		Topic:     topic.String(),
		MessageId: uint64(m.ID()),
		BatchMod:  m.BatchModeEnabled(),
		VersionInfo: &clusterv1.VersionInfo{
			ApiVersion:                  apiversion.Version,
			FileFormatVersion:           storage.GetCurrentVersion(),
			CompatibleFileFormatVersion: storage.GetCompatibleVersions(),
		},
	}

	switch msgData := m.Data().(type) {
	case proto.Message:
		messageData, err := proto.Marshal(msgData)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal message %T: %w", m, err)
		}
		r.Body = messageData
		r.Group = apidata.GroupFromMessageData(topic, msgData)
	case []byte:
		r.Body = msgData
		r.Group = m.Group()
	default:
		return nil, fmt.Errorf("invalid message type %T", m.Data())
	}

	return r, nil
}

var errFutureTimeout = errors.New("publish response deadline exceeded")

type futureSlotState int

const (
	slotUnread futureSlotState = iota
	slotReading
	slotSettled
)

type futureSlot struct {
	attempt       *grpchelper.Attempt[*client]
	callerCtx     context.Context
	childCtx      context.Context
	cancel        context.CancelFunc
	expiryStop    func() bool
	terminalErr   error
	state         futureSlotState
	expired       bool
	settled       bool
	closeSendOnce sync.Once
	closeSendErr  error
}

func (s *futureSlot) closeSend(c clusterv1.Service_SendClient) error {
	s.closeSendOnce.Do(func() {
		s.closeSendErr = c.CloseSend()
	})
	return s.closeSendErr
}

type future struct {
	log            *logger.Logger
	metrics        *pubMetrics
	clients        []clusterv1.Service_SendClient
	cancelFn       []func()
	topics         []bus.Topic
	nodes          []string
	groups         []string
	roles          []string
	tiers          []string
	starts         []time.Time
	slots          []*futureSlot
	receiveGuarded bool
	mu             sync.Mutex
	readMu         sync.Mutex
	closed         bool
	readers        sync.WaitGroup
}

func (l *future) slotAtLocked(i int) *futureSlot {
	if i >= 0 && i < len(l.slots) {
		return l.slots[i]
	}
	return nil
}

func (l *future) pendingLen() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.clients)
}

func (l *future) settleSlot(slot *futureSlot, neutral bool, callerErr, healthErr error) {
	if slot == nil {
		return
	}
	l.mu.Lock()
	if slot.settled {
		l.mu.Unlock()
		return
	}
	slot.settled = true
	l.mu.Unlock()
	if neutral {
		slot.attempt.Release()
	} else {
		slot.attempt.Finish(callerErr, healthErr)
	}
}

func (l *future) expireSlot(slot *futureSlot) {
	l.mu.Lock()
	if l.closed || slot == nil || slot.state != slotUnread {
		l.mu.Unlock()
		return
	}
	slot.state = slotSettled
	slot.expired = true
	slot.terminalErr = status.Error(codes.DeadlineExceeded, errFutureTimeout.Error())
	release := false
	if !slot.settled {
		slot.settled = true
		release = true
	}
	l.mu.Unlock()
	if release {
		slot.attempt.Release()
	}
	slot.cancel()
}

func (l *future) popFrontLocked(slot *futureSlot) {
	if len(l.clients) > 0 {
		l.clients = l.clients[1:]
	}
	if len(l.topics) > 0 {
		l.topics = l.topics[1:]
	}
	if len(l.nodes) > 0 {
		l.nodes = l.nodes[1:]
	}
	if len(l.groups) > 0 {
		l.groups = l.groups[1:]
	}
	if len(l.roles) > 0 {
		l.roles = l.roles[1:]
	}
	if len(l.tiers) > 0 {
		l.tiers = l.tiers[1:]
	}
	if len(l.starts) > 0 {
		l.starts = l.starts[1:]
	}
	if len(l.cancelFn) > 0 {
		l.cancelFn = l.cancelFn[1:]
	}
	if len(l.slots) > 0 && slot != nil && l.slots[0] == slot {
		l.slots = l.slots[1:]
	}
}

func (l *future) Get() (msg bus.Message, err error) {
	l.readMu.Lock()
	defer l.readMu.Unlock()

	l.mu.Lock()
	if l.closed || len(l.clients) < 1 {
		l.mu.Unlock()
		return bus.Message{}, io.EOF
	}

	c := l.clients[0]
	t := l.topics[0]
	n := l.nodes[0]
	group := l.groups[0]
	role := l.roles[0]
	tier := l.tiers[0]
	start := l.starts[0]
	slot := l.slotAtLocked(0)
	var cancel func()
	if len(l.cancelFn) > 0 {
		cancel = l.cancelFn[0]
	}
	expired := false
	var storedErr error
	activeReader := false
	if slot != nil {
		if slot.state == slotSettled && slot.expired {
			expired = true
			storedErr = slot.terminalErr
		} else {
			if slot.state == slotUnread {
				slot.state = slotReading
			}
			activeReader = true
			l.readers.Add(1)
		}
	}
	l.mu.Unlock()
	if activeReader {
		defer l.readers.Done()
	}

	errReason := sendErrReasonRecvError
	defer func() {
		if slot != nil {
			if closeErr := slot.closeSend(c); closeErr != nil {
				l.log.Error().Err(closeErr).Msg("failed to close send stream")
			}
			slot.cancel()
			if slot.expiryStop != nil {
				slot.expiryStop()
			}
		} else {
			if closeErr := c.CloseSend(); closeErr != nil {
				l.log.Error().Err(closeErr).Msg("failed to close send stream")
			}
			if cancel != nil {
				cancel()
			}
		}

		l.mu.Lock()
		l.popFrontLocked(slot)
		l.mu.Unlock()

		// The non-batched publish path (query/control) records its finished and
		// latency here, when the response is read; errors are split by reason.
		if l.metrics != nil {
			operation := apidata.OperationOf(t)
			if err != nil {
				l.metrics.totalErr.Inc(1, operation, group, n, role, tier, errReason)
			} else {
				l.metrics.totalFinished.Inc(1, operation, group, n, role, tier)
			}
			l.metrics.totalLatency.Observe(time.Since(start).Seconds(), operation, group, n, role, tier)
		}
	}()
	if expired {
		return bus.Message{}, storedErr
	}
	resp, recvErr := c.Recv()
	if recvErr != nil {
		if slot != nil {
			callerErr := slot.callerCtx.Err()
			switch {
			case l.receiveGuarded && status.Code(recvErr) == codes.ResourceExhausted:
				l.settleSlot(slot, true, nil, nil)
			case callerErr == nil && (errors.Is(recvErr, context.DeadlineExceeded) || status.Code(recvErr) == codes.DeadlineExceeded):
				healthErr := status.Error(codes.DeadlineExceeded, recvErr.Error())
				l.settleSlot(slot, false, nil, healthErr)
			default:
				l.settleSlot(slot, false, callerErr, recvErr)
			}
		}
		return bus.Message{}, recvErr
	}
	if resp.Error != "" {
		errReason = sendErrReasonServerRejected
		if slot != nil {
			if resp.Status == modelv1.Status_STATUS_DISK_FULL {
				healthErr := common.NewErrorWithStatus(modelv1.Status_STATUS_INTERNAL_ERROR, resp.Error)
				l.settleSlot(slot, false, nil, healthErr)
			} else {
				l.settleSlot(slot, true, nil, nil)
			}
		}
		remoteErr := remoteError(resp.Status, resp.Error)
		if l.receiveGuarded {
			remoteErr = guardedNativeReceiveError(remoteErr)
		}
		return bus.Message{}, &RemoteResponseError{Err: remoteErr}
	}
	if resp.Body == nil {
		l.settleSlot(slot, false, nil, nil)
		return bus.NewMessageWithNode(bus.MessageID(resp.MessageId), n, nil), nil
	}
	if codec, ok := apidata.TopicResponseMap[t]; ok {
		m, decodeErr := codec.Unmarshal(resp.Body)
		if decodeErr != nil {
			errReason = sendErrReasonDecodeError
			l.settleSlot(slot, true, nil, nil)
			return bus.Message{}, decodeErr
		}
		l.settleSlot(slot, false, nil, nil)
		return bus.NewMessageWithNode(
			bus.MessageID(resp.MessageId),
			n,
			m,
		), nil
	}
	errReason = sendErrReasonInvalidTopic
	l.settleSlot(slot, true, nil, nil)
	return bus.Message{}, fmt.Errorf("invalid topic %s", t)
}

// remoteResourceExhaustedError is a data node's report that a query exhausted its
// memory allowance. It matches protector.ErrQueryResourceExhausted so callers can
// map it to RESOURCE_EXHAUSTED even though only a string crossed the wire.
type remoteResourceExhaustedError struct{ msg string }

func (e *remoteResourceExhaustedError) Error() string { return e.msg }

func (*remoteResourceExhaustedError) Is(target error) bool {
	return target == protector.ErrQueryResourceExhausted
}

// RemoteResponseError identifies an error reported by a remote node, as opposed
// to a transport failure while receiving its response.
type RemoteResponseError struct {
	Err error
}

// Error returns the remote node's error message.
func (e *RemoteResponseError) Error() string { return e.Err.Error() }

// Unwrap preserves the remote error's identity.
func (e *RemoteResponseError) Unwrap() error { return e.Err }

// remoteError rebuilds the error a data node reported, keeping the identity its
// status carries.
func remoteError(st modelv1.Status, msg string) error {
	if st == modelv1.Status_STATUS_RESOURCE_EXHAUSTED {
		return &remoteResourceExhaustedError{msg: msg}
	}
	return errors.New(msg)
}

// guardedNativeReceiveError recovers the canonical memory sentinel across the
// legacy SendResponse.Error string envelope without changing the wire contract.
func guardedNativeReceiveError(err error) error {
	if err == nil || status.Code(err) != codes.Unknown {
		return err
	}
	message := err.Error()
	for _, limitErr := range []error{vectorized.ErrMemoryBudgetExceeded, native.ErrQueryLimit} {
		sentinel := limitErr.Error()
		canonical := message == sentinel || strings.HasPrefix(message, sentinel+":") ||
			strings.Contains(message, ": "+sentinel+":") || strings.HasSuffix(message, ": "+sentinel)
		if errors.Is(err, limitErr) || canonical {
			return status.Error(codes.ResourceExhausted, message)
		}
	}
	return err
}

// Close cancels every remaining stream, including unpublished and unread responses.
func (l *future) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	cancels := append([]func(){}, l.cancelFn...)
	clientsCopy := append([]clusterv1.Service_SendClient{}, l.clients...)
	slotsCopy := append([]*futureSlot{}, l.slots...)
	type closeSendEntry struct {
		client clusterv1.Service_SendClient
		slot   *futureSlot
	}
	var (
		toRelease   []*futureSlot
		toCloseSend []closeSendEntry
		stopHooks   []func() bool
	)
	for _, slot := range slotsCopy {
		if slot != nil && slot.expiryStop != nil {
			stopHooks = append(stopHooks, slot.expiryStop)
		}
	}
	for i, client := range clientsCopy {
		var slot *futureSlot
		if i < len(slotsCopy) {
			slot = slotsCopy[i]
		}
		if slot == nil {
			toCloseSend = append(toCloseSend, closeSendEntry{client: client})
			continue
		}
		if slot.state == slotReading {
			// The active reader owns settlement and CloseSend; Close only cancels it and waits.
			continue
		}
		if !slot.settled {
			slot.settled = true
			toRelease = append(toRelease, slot)
		}
		toCloseSend = append(toCloseSend, closeSendEntry{client: client, slot: slot})
	}
	l.clients = nil
	l.cancelFn = nil
	l.slots = nil
	l.topics = nil
	l.nodes = nil
	l.groups = nil
	l.roles = nil
	l.tiers = nil
	l.starts = nil
	l.mu.Unlock()

	var err error
	for _, cancel := range cancels {
		cancel()
	}
	for _, stop := range stopHooks {
		stop()
	}
	for _, slot := range toRelease {
		slot.attempt.Release()
	}
	for _, entry := range toCloseSend {
		if entry.slot != nil {
			err = multierr.Append(err, entry.slot.closeSend(entry.client))
		} else {
			err = multierr.Append(err, entry.client.CloseSend())
		}
	}
	l.readers.Wait()
	return err
}

func (l *future) GetAll() ([]bus.Message, error) {
	if l.receiveGuarded {
		// Retry attempts can leave canceled-stream contexts without a response slot.
		defer func() { _ = l.Close() }()
	}
	var globalErr error
	ret := make([]bus.Message, 0, l.pendingLen())
	for {
		m, err := l.Get()
		if errors.Is(err, io.EOF) {
			return ret, globalErr
		}
		if err != nil {
			globalErr = multierr.Append(globalErr, err)
			continue
		}
		ret = append(ret, m)
	}
}

func (p *pub) getClientTransportCredentials() ([]grpc.DialOption, error) {
	if !p.tlsEnabled {
		return grpchelper.SecureOptions(nil, false, false, "")
	}

	// Use reloader if available (for dynamic reloading)
	if p.caCertReloader != nil {
		// Extract server name from the connection (we'll use a default for now)
		// The actual server name will be validated by the TLS handshake
		tlsConfig, err := p.caCertReloader.GetClientTLSConfig("")
		if err != nil {
			return nil, fmt.Errorf("failed to get TLS config from reloader: %w", err)
		}
		creds := credentials.NewTLS(tlsConfig)
		return []grpc.DialOption{grpc.WithTransportCredentials(creds)}, nil
	}

	// Fallback to static file reading if reloader is not available
	opts, err := grpchelper.SecureOptions(nil, p.tlsEnabled, p.tlsInsecure, p.caCertPath)
	if err != nil {
		return nil, fmt.Errorf("failed to load TLS config: %w", err)
	}
	return opts, nil
}

// NewChunkedSyncClient implements queue.Client.
func (p *pub) NewChunkedSyncClient(node string, chunkSize uint32) (queue.ChunkedSyncClient, error) {
	return p.NewChunkedSyncClientWithConfig(node, &ChunkedSyncClientConfig{
		ChunkSize:        chunkSize,
		EnableRetryOnOOO: true,
		MaxOOORetries:    3,
		OOORetryDelay:    100 * time.Millisecond,
	})
}

// NewChunkedSyncClientWithConfig creates a chunked sync client with advanced configuration.
func (p *pub) NewChunkedSyncClientWithConfig(node string, config *ChunkedSyncClientConfig) (queue.ChunkedSyncClient, error) {
	c, ok := p.connMgr.GetClient(node)
	if !ok {
		return nil, fmt.Errorf("no active client for node %s", node)
	}

	if config.ChunkSize == 0 {
		config.ChunkSize = defaultChunkSize
	}
	// Resolve the target node's role/tier so file-sync metrics carry the remote
	// service-level topology labels (the connMgr client already holds the Node).
	var info nodeInfo
	if n, ok := c.md.Spec.(*databasev1.Node); ok {
		info = resolveNodeInfo(n)
	}
	return &chunkedSyncClient{
		client:           c.client,
		conn:             c.conn,
		node:             node,
		log:              p.log,
		metrics:          p.metrics,
		migrationMetrics: p.migrationMetrics,
		selfNode:         p.selfNode,
		selfRole:         p.selfRole,
		selfTier:         p.selfTier,
		remoteRole:       info.role,
		remoteTier:       info.tier,
		chunkSize:        config.ChunkSize,
		config:           config,
	}, nil
}

// HealthyNodes returns a list of node names that are currently healthy and connected.
func (p *pub) HealthyNodes() []string {
	return p.connMgr.ActiveNames()
}

// NewNodeSchemaStatusClient borrows the underlying *grpc.ClientConn from the
// connection pool and wraps it as a clusterv1.NodeSchemaStatusServiceClient
// so the cluster-barrier fan-out (Step 2.2) can probe peer caches without
// opening parallel connections. The returned client shares the conn's HTTP/2
// streams with normal queue traffic; per-RPC contexts carry their own
// deadlines.
func (p *pub) NewNodeSchemaStatusClient(node string) (clusterv1.NodeSchemaStatusServiceClient, error) {
	c, ok := p.connMgr.GetClient(node)
	if !ok {
		return nil, fmt.Errorf("no active client for node %s", node)
	}
	return clusterv1.NewNodeSchemaStatusServiceClient(c.conn), nil
}

// NewExportClient implements queue.Client on top of the shared connection pool.
func (p *pub) NewExportClient(node string) (transferv1.ExportServiceClient, error) {
	c, ok := p.connMgr.GetClient(node)
	if !ok {
		return nil, fmt.Errorf("no active client for node %s", node)
	}
	return transferv1.NewExportServiceClient(c.conn), nil
}

// NewChunkedSyncRelayClient implements queue.Client on top of the shared connection pool.
func (p *pub) NewChunkedSyncRelayClient(node string) (clusterv1.ChunkedSyncServiceClient, error) {
	c, ok := p.connMgr.GetClient(node)
	if !ok {
		return nil, fmt.Errorf("no active client for node %s", node)
	}
	return clusterv1.NewChunkedSyncServiceClient(c.conn), nil
}
