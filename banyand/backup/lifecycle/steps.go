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

package lifecycle

import (
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/pkg/errors"
	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/backup/snapshot"
	"github.com/apache/skywalking-banyandb/banyand/cloud"
	"github.com/apache/skywalking-banyandb/banyand/liaison/grpc"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/banyand/queue/pub"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/host"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/node"
)

func (l *lifecycleService) getSnapshots(ctx context.Context, groups []*commonv1.Group, p *Progress) (streamDir string, measureDir string, traceDir string, err error) {
	// If we already have snapshot dirs in Progress, reuse them
	if p.SnapshotStreamDir != "" || p.SnapshotMeasureDir != "" || p.SnapshotTraceDir != "" {
		return p.SnapshotStreamDir, p.SnapshotMeasureDir, p.SnapshotTraceDir, nil
	}

	snapshotGroups := make([]*databasev1.SnapshotRequest_Group, 0, len(groups))
	for _, group := range groups {
		snapshotGroups = append(snapshotGroups, &databasev1.SnapshotRequest_Group{
			Group:   group.Metadata.Name,
			Catalog: group.Catalog,
		})
	}
	snn, err := snapshot.Get(ctx, l.gRPCAddr, l.enableTLS, l.insecure, l.cert, snapshotGroups...)
	if err != nil {
		return "", "", "", err
	}
	for _, snp := range snn {
		// A data node broadcasts the snapshot request to every catalog listener it runs, so the
		// response also carries property and schema-property snapshots. The lifecycle only migrates
		// stream/measure/trace and has no property/schema root configured, so skip the rest to avoid
		// resolving them against an empty root (which fails os.Stat and logs a spurious error).
		switch snp.Catalog {
		case commonv1.Catalog_CATALOG_STREAM, commonv1.Catalog_CATALOG_MEASURE, commonv1.Catalog_CATALOG_TRACE:
		default:
			continue
		}
		snapshotDir, errDir := snapshot.Dir(snp, l.streamRoot, l.measureRoot, "", l.traceRoot, "")
		if errDir != nil {
			l.l.Error().Err(errDir).Msgf("Failed to get snapshot directory for %s", snp.Name)
			continue
		}
		if _, err := os.Stat(snapshotDir); os.IsNotExist(err) {
			l.l.Error().Err(err).Msgf("Snapshot directory %s does not exist", snapshotDir)
			continue
		}
		if snp.Catalog == commonv1.Catalog_CATALOG_STREAM {
			streamDir = snapshotDir
		}
		if snp.Catalog == commonv1.Catalog_CATALOG_MEASURE {
			measureDir = snapshotDir
		}
		if snp.Catalog == commonv1.Catalog_CATALOG_TRACE {
			traceDir = snapshotDir
		}
	}
	// Save the new snapshot paths into Progress
	p.SnapshotStreamDir = streamDir
	p.SnapshotMeasureDir = measureDir
	p.SnapshotTraceDir = traceDir
	return streamDir, measureDir, traceDir, nil
}

// resolveSelfIdentity returns the BanyanDB NodeID (Metadata.Name) and
// tier label (Labels["type"]) the lifecycle publisher should stamp on
// its wire SendRequest / SyncMetadata, so the data-node receiver labels
// its banyandb_queue_sub_total_* family with non-empty remote_node and
// remote_tier.
//
// Resolution runs in two passes and re-runs on every parseGroup call (no
// caching), so a data-pod restart, re-registration, or new host is
// picked up by the next cycle:
//
//   - Pass 1 (--grpc-addr): the lifecycle already knows the exact
//     co-located data node it snapshots from — its --grpc-addr. Matching
//     that against the registry's GrpcAddress via grpcAddrEqual compares
//     the full host:port, so when several data nodes share a host (e.g.
//     127.0.0.1 in the integration harness, or a shared node IP) the
//     co-located node is still resolved unambiguously. Hostname matching
//     alone strips the port and would pick whichever same-host node the
//     registry listing happens to return first.
//   - Pass 2 (pod hostname): falls back to the sidecar's own pod
//     hostname (host.PodName: POD_NAME, else os.Hostname()) matched against the host
//     portion of GrpcAddress via hostMatches. This covers the K8s case
//     where --grpc-addr is a loopback or service alias that does not
//     string-match the pod's registered GrpcAddress.
//
// The first matching registry entry is the co-located data pod; its
// Metadata.Name is the SenderNode and its Labels["type"] is the
// SenderTier. Returns ok=false when no registry entry matches.
func resolveSelfIdentity(selfGRPCAddr, selfPodHost string, nodes []*databasev1.Node) (senderNode, senderTier string, ok bool) {
	if selfGRPCAddr != "" {
		for _, n := range nodes {
			if n == nil || n.Metadata == nil {
				continue
			}
			if grpcAddrEqual(n.GrpcAddress, selfGRPCAddr) {
				return n.Metadata.Name, n.Labels["type"], true
			}
		}
	}
	if selfPodHost == "" {
		return "", "", false
	}
	for _, n := range nodes {
		if n == nil || n.Metadata == nil {
			continue
		}
		if hostMatches(n.GrpcAddress, selfPodHost) {
			return n.Metadata.Name, n.Labels["type"], true
		}
	}
	return "", "", false
}

// hostMatches reports whether aRegistryHost (which may carry a :port
// and may be a loopback alias, an IP, or a headless-service FQDN)
// identifies the same pod as selfPodHost. The host portion is
// extracted via net.SplitHostPort, then reduced to its leftmost
// label -- but only for FQDNs (multi-label hostnames); IP literals
// are kept as-is so a 127.0.0.1 form is not truncated to "127".
// (a FQDN like "data-x.data-x-headless.ns" maps to the pod name
// "data-x".) Loopback aliases (localhost, 127.0.0.1, ::1) are
// treated as equivalent so a registry entry advertised as
// 127.0.0.1:17912 still matches a selfPodHost of "localhost" or
// vice versa.
func hostMatches(aRegistryHost, selfPodHost string) bool {
	if aRegistryHost == "" {
		return false
	}
	if h, _, err := net.SplitHostPort(aRegistryHost); err == nil {
		aRegistryHost = h
	}
	if net.ParseIP(aRegistryHost) == nil {
		if i := strings.Index(aRegistryHost, "."); i >= 0 {
			aRegistryHost = aRegistryHost[:i]
		}
	}
	if aRegistryHost == selfPodHost {
		return true
	}
	if isLoopbackHost(selfPodHost) && isLoopbackHost(aRegistryHost) {
		return true
	}
	return false
}

// grpcAddrEqual reports whether two advertised gRPC addresses identify the
// same endpoint. Three equivalences are honored:
//   - exact string match,
//   - host-portion match after reducing each to its leftmost label
//     (FQDN-only; IP literals are kept as-is) with the same port,
//   - both hosts are loopback aliases (localhost / 127.0.0.1 / ::1)
//     with the same port.
//
// The middle case is what was missing pre-fix: a --grpc-addr of
// 127.0.0.1:17912 and a registry GrpcAddress of
// "<headless-svc>.<ns>:17912" used to be rejected because the
// headless-svc host is not loopback and not a literal string match.
// The new behavior is "same port and same leftmost label" wins
// regardless of the FQDN or loopback status.
func grpcAddrEqual(a, b string) bool {
	if a == b {
		return true
	}
	hostA, portA, errA := net.SplitHostPort(a)
	hostB, portB, errB := net.SplitHostPort(b)
	if errA != nil || errB != nil || portA != portB {
		return false
	}
	if net.ParseIP(hostA) == nil {
		if i := strings.Index(hostA, "."); i >= 0 {
			hostA = hostA[:i]
		}
	}
	if net.ParseIP(hostB) == nil {
		if i := strings.Index(hostB, "."); i >= 0 {
			hostB = hostB[:i]
		}
	}
	if hostA == hostB {
		return true
	}
	return isLoopbackHost(hostA) && isLoopbackHost(hostB)
}

// isLoopbackHost reports whether the host is a loopback alias.
func isLoopbackHost(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// GroupConfig encapsulates the parsed lifecycle configuration for a Group.
// It contains all necessary information for migration and deletion operations.
type GroupConfig struct {
	NodeSelector node.Selector
	QueueClient  queue.Client
	*commonv1.Group
	AccumulatedTTL *commonv1.IntervalRule
	// SegmentInterval is the current stage's segment interval, used to read
	// source segments on this node.
	SegmentInterval *commonv1.IntervalRule
	// TargetSegmentInterval is the next stage's segment interval. It differs
	// from SegmentInterval on 3-stage deployments (e.g. warm->cold), so any
	// computation against the target tier's segment grid must use this field.
	TargetSegmentInterval *commonv1.IntervalRule
	// SourceStage and TargetStage are the migration's source and target stage
	// names (e.g. "hot" -> "warm"), surfaced in the migration report's errors.
	SourceStage       string
	TargetStage       string
	CloudStorage      *commonv1.CloudStorage
	SelfNodeID        string
	SamplingHost      samplingHostConfig
	TargetShardNum    uint32
	TargetReplicas    uint32
	LegacyTraceReplay bool
}

// Close releases resources held by the GroupConfig.
func (gc *GroupConfig) Close() {
	if gc.QueueClient != nil {
		gc.QueueClient.GracefulStop()
	}
}

// cloneIntervalRule returns a deep copy of ir, or nil if ir is nil. proto.Clone
// applied to a typed-nil *commonv1.IntervalRule yields a non-nil zero value
// (Num=0, Unit=UNIT_UNSPECIFIED) that downstream MustToIntervalRule rejects;
// short-circuiting on nil keeps the GroupConfig fallback chain intact.
func cloneIntervalRule(ir *commonv1.IntervalRule) *commonv1.IntervalRule {
	if ir == nil {
		return nil
	}
	return proto.Clone(ir).(*commonv1.IntervalRule)
}

func cloneCloudStorage(cs *commonv1.CloudStorage) *commonv1.CloudStorage {
	if cs == nil {
		return nil
	}
	return proto.Clone(cs).(*commonv1.CloudStorage)
}

func isCloudStage(groupName string, st *commonv1.LifecycleStage, cloudIdx *cloud.GroupsIndex) bool {
	if _, ok := cloudIdx.LookupStage(groupName, st.Name); ok {
		return true
	}
	return st.CloudStorage != nil
}

func resolveCloudTarget(groupName string, nst *commonv1.LifecycleStage, cloudIdx *cloud.GroupsIndex) *commonv1.CloudStorage {
	if entry, ok := cloudIdx.LookupStage(groupName, nst.Name); ok {
		cs := cloneCloudStorage(nst.CloudStorage)
		if cs == nil {
			cs = &commonv1.CloudStorage{}
		}
		cs.Provider = entry.Provider
		cs.Target = entry.Target
		cs.Prefix = entry.Prefix
		return cs
	}
	return cloneCloudStorage(nst.CloudStorage)
}

type resolvedGroupStage struct {
	nextStage             *commonv1.LifecycleStage
	segmentInterval       *commonv1.IntervalRule
	targetSegmentInterval *commonv1.IntervalRule
	accumulatedTTL        *commonv1.IntervalRule
	sourceStage           string
}

type senderIdentity struct {
	host     string
	node     string
	role     string
	tier     string
	resolved bool
}

func validateGroupIntervals(g *commonv1.Group) (*commonv1.ResourceOpts, error) {
	ro := g.ResourceOpts
	if ro == nil {
		return nil, fmt.Errorf("no resource opts in group %s", g.Metadata.Name)
	}
	if len(ro.Stages) == 0 {
		return nil, fmt.Errorf("no stages in group %s", g.Metadata.Name)
	}
	// Validate IntervalRules up-front so later derefs (incl. Stages[i+1]) are safe.
	if ro.Ttl == nil {
		return nil, fmt.Errorf("group %s: missing ttl", g.Metadata.Name)
	}
	if ro.SegmentInterval == nil {
		return nil, fmt.Errorf("group %s: missing segment_interval", g.Metadata.Name)
	}
	for _, st := range ro.Stages {
		if st.SegmentInterval == nil {
			return nil, fmt.Errorf("group %s stage %s: missing segment_interval", g.Metadata.Name, st.Name)
		}
		if st.Ttl == nil {
			return nil, fmt.Errorf("group %s stage %s: missing ttl", g.Metadata.Name, st.Name)
		}
	}
	return ro, nil
}

func stageMatchesNode(st *commonv1.LifecycleStage, cloudStage bool, nodeLabels map[string]string) (bool, error) {
	if cloudStage && st.NodeSelector == "" {
		return false, nil
	}
	selector, parseErr := pub.ParseLabelSelector(st.NodeSelector)
	if parseErr != nil {
		return false, errors.WithMessagef(parseErr, "failed to parse node selector %s", st.NodeSelector)
	}
	return selector.Matches(nodeLabels), nil
}

func logNoNextStage(l *logger.Logger, groupName, stageName string, cloudStage bool) {
	if l == nil {
		return
	}
	if cloudStage {
		l.Info().Msgf("no next stage for group %s at cloud stage %s", groupName, stageName)
		return
	}
	l.Info().Msgf("no next stage for group %s at stage %s", groupName, stageName)
}

func buildMatchedGroupStage(
	groupName string, st, nst *commonv1.LifecycleStage, ttlTime *commonv1.IntervalRule, l *logger.Logger,
) *resolvedGroupStage {
	// Clone before exposing through GroupConfig so callers cannot mutate
	// the shared proto Stages[*] sub-objects.
	segmentInterval := cloneIntervalRule(st.SegmentInterval)
	targetSegmentInterval := cloneIntervalRule(nst.SegmentInterval)
	if l != nil {
		l.Info().Msgf("migrating group %s at stage %s to stage %s, source segment interval: %d(%s), target segment interval: %d(%s), total ttl needs: %d(%s)",
			groupName, st.Name, nst.Name,
			segmentInterval.Num, segmentInterval.Unit.String(),
			targetSegmentInterval.Num, targetSegmentInterval.Unit.String(),
			ttlTime.Num, ttlTime.Unit.String())
	}
	return &resolvedGroupStage{
		nextStage:             nst,
		segmentInterval:       segmentInterval,
		targetSegmentInterval: targetSegmentInterval,
		accumulatedTTL:        ttlTime,
		sourceStage:           st.Name,
	}
}

func buildDefaultGroupStage(
	groupName string, ro *commonv1.ResourceOpts, nodeLabels map[string]string, l *logger.Logger,
) *resolvedGroupStage {
	nst := ro.Stages[0]
	// No stage matched this node (e.g. the initial hot tier is not listed in
	// Stages): the source stage is the running node's own tier label.
	segmentInterval := cloneIntervalRule(ro.SegmentInterval)
	ttlTime := proto.Clone(ro.Ttl).(*commonv1.IntervalRule)
	targetSegmentInterval := cloneIntervalRule(nst.SegmentInterval)
	if l != nil {
		l.Info().Msgf("no matching stage for group %s, defaulting to first stage %s segment interval: %d(%s), total ttl needs: %d(%s)",
			groupName, nst.Name, segmentInterval.Num, segmentInterval.Unit.String(), ttlTime.Num, ttlTime.Unit.String())
	}
	return &resolvedGroupStage{
		nextStage:             nst,
		segmentInterval:       segmentInterval,
		targetSegmentInterval: targetSegmentInterval,
		accumulatedTTL:        ttlTime,
		sourceStage:           nodeLabels["type"],
	}
}

func resolveGroupStage(
	g *commonv1.Group, nodeLabels map[string]string, l *logger.Logger, cloudIdx *cloud.GroupsIndex,
) (*resolvedGroupStage, error) {
	ro, err := validateGroupIntervals(g)
	if err != nil {
		return nil, err
	}
	ttlTime := proto.Clone(ro.Ttl).(*commonv1.IntervalRule)
	for i, st := range ro.Stages {
		ttlTime.Num += st.Ttl.Num
		cloudStage := isCloudStage(g.Metadata.Name, st, cloudIdx)
		matched, matchErr := stageMatchesNode(st, cloudStage, nodeLabels)
		if matchErr != nil {
			return nil, matchErr
		}
		if !matched {
			continue
		}
		if cloudStage || i+1 >= len(ro.Stages) {
			logNoNextStage(l, g.Metadata.Name, st.Name, cloudStage)
			return nil, nil
		}
		return buildMatchedGroupStage(g.Metadata.Name, st, ro.Stages[i+1], ttlTime, l), nil
	}
	return buildDefaultGroupStage(g.Metadata.Name, ro, nodeLabels, l), nil
}

func resolveSenderIdentity(selfGRPCAddr string, nodes []*databasev1.Node) senderIdentity {
	selfHost := host.PodName()
	senderNode, senderTier, ok := resolveSelfIdentity(selfGRPCAddr, selfHost, nodes)
	var senderRole string
	if ok {
		senderRole = lifecycleRoleName
	}
	return senderIdentity{
		host:     selfHost,
		node:     senderNode,
		role:     senderRole,
		tier:     senderTier,
		resolved: ok,
	}
}

// stampSenderIdentity populates the wire SenderNode / SenderRole / SenderTier
// fields and the parallel banyandb_lifecycle_migration_* labels on client.
// See resolveSelfIdentity for the two-pass (--grpc-addr, pod hostname) matching
// rules and service.go / CHANGES.md for the sender-vs-destination label layout.
func stampSenderIdentity(client queue.Client, id senderIdentity, l *logger.Logger) {
	if id.resolved {
		client.SetSelfNode(id.node, id.role, id.tier)
		if l != nil {
			l.Info().
				Str("data_pod", id.host).
				Str("sender_node", id.node).
				Str("sender_tier", id.tier).
				Msg("lifecycle: stamped sender identity on wire (SenderNode, SenderTier)")
		}
		return
	}
	if l != nil {
		l.Warn().
			Str("data_pod", id.host).
			Msg("lifecycle: sender identity resolution returned empty; SenderNode on wire will be empty (pre-fix regression)")
	}
}

func registerCatalogTopic(g *commonv1.Group, client queue.Client, nodeSel node.Selector) error {
	switch g.Catalog {
	case commonv1.Catalog_CATALOG_STREAM:
		_ = grpc.NewClusterNodeRegistry(data.TopicStreamWrite, client, nodeSel)
	case commonv1.Catalog_CATALOG_TRACE:
		_ = grpc.NewClusterNodeRegistry(data.TopicTraceWrite, client, nodeSel)
	case commonv1.Catalog_CATALOG_MEASURE:
		_ = grpc.NewClusterNodeRegistry(data.TopicMeasureWrite, client, nodeSel)
	default:
		return fmt.Errorf("unsupported catalog %s for lifecycle migration of group %s", g.Catalog, g.Metadata.Name)
	}
	return nil
}

func registerTargetNodes(client queue.Client, nsl *pub.LabelSelector, nodes []*databasev1.Node) bool {
	var existed bool
	for _, n := range nodes {
		if n.Labels == nil || !nsl.Matches(n.Labels) {
			continue
		}
		existed = true
		client.OnAddOrUpdate(schema.Metadata{
			TypeMeta: schema.TypeMeta{
				Kind: schema.KindNode,
			},
			Spec: n,
		})
	}
	return existed
}

//nolint:contextcheck // health check goroutine uses context.Background()
func attachPhysicalTarget(
	gc *GroupConfig, targetSelector string, id senderIdentity, nodes []*databasev1.Node,
	l *logger.Logger, metadata metadata.Repo, clusterStateMgr *clusterStateManager,
	omr observability.MetricsRegistry,
) error {
	listCtx, cancelList := context.WithTimeout(context.Background(), 10*time.Second)
	nodeSel, nsl, err := node.NewStageSelector(listCtx, targetSelector, metadata.GroupRegistry().ListGroup)
	cancelList()
	if err != nil {
		return errors.WithMessagef(err, "failed to initialize node selector %s for group %s", targetSelector, gc.Metadata.Name)
	}
	client := pub.NewWithoutMetadata(omr) //nolint:contextcheck // health check goroutine uses context.Background()
	stampSenderIdentity(client, id, l)
	if err := registerCatalogTopic(gc.Group, client, nodeSel); err != nil {
		return err
	}
	if !registerTargetNodes(client, nsl, nodes) {
		return errors.New("no nodes matched")
	}
	if t := client.GetRouteTable(); t != nil {
		clusterStateMgr.addRouteTable(t)
	}
	gc.NodeSelector = nodeSel
	gc.QueueClient = client
	return nil
}

//nolint:contextcheck // health check goroutine uses context.Background()
func parseGroup(
	g *commonv1.Group, selfGRPCAddr string, nodeLabels map[string]string, nodes []*databasev1.Node,
	l *logger.Logger, metadata metadata.Repo, clusterStateMgr *clusterStateManager,
	omr observability.MetricsRegistry, cloudIdx *cloud.GroupsIndex,
) (group *GroupConfig, senderNode, senderRole, senderTier string, err error) {
	stageRes, err := resolveGroupStage(g, nodeLabels, l, cloudIdx)
	if err != nil || stageRes == nil {
		return nil, "", "", "", err
	}
	id := resolveSenderIdentity(selfGRPCAddr, nodes)
	nst := stageRes.nextStage
	gc := &GroupConfig{
		Group:                 g,
		TargetShardNum:        nst.ShardNum,
		TargetReplicas:        nst.Replicas,
		AccumulatedTTL:        stageRes.accumulatedTTL,
		SegmentInterval:       stageRes.segmentInterval,
		TargetSegmentInterval: stageRes.targetSegmentInterval,
		SourceStage:           stageRes.sourceStage,
		TargetStage:           nst.Name,
		CloudStorage:          resolveCloudTarget(g.Metadata.Name, nst, cloudIdx),
		SelfNodeID:            id.node,
	}
	if gc.CloudStorage != nil {
		return gc, id.node, id.role, id.tier, nil
	}
	if err := attachPhysicalTarget(gc, nst.NodeSelector, id, nodes, l, metadata, clusterStateMgr, omr); err != nil {
		return nil, "", "", "", err
	}
	return gc, id.node, id.role, id.tier, nil
}

type fileInfo struct {
	file fs.File
	name string
}
