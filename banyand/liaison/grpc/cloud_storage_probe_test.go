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

package grpc

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/liaison/pkg/auth"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
)

const mockPolicyYaml = `
users:
  - username: ops-admin
    password: secret
  - username: team-writer
    password: secret
  - username: global-schema-writer
    password: secret
rbac:
  enabled: true
  roles:
    schema_writer:
      permissions: ["schema:write"]
  bindings:
    - principal: ops-admin
      role: admin
      groups: ["*"]
    - principal: team-writer
      role: schema_writer
      groups: ["team_a"]
    - principal: global-schema-writer
      role: schema_writer
      groups: ["*"]
`

type stubBusFuture struct {
	err error
	msg bus.Message
}

func (f stubBusFuture) Get() (bus.Message, error) {
	return f.msg, f.err
}

func (f stubBusFuture) GetAll() ([]bus.Message, error) {
	if f.err != nil {
		return nil, f.err
	}
	return []bus.Message{f.msg}, nil
}

type recordedProbe struct {
	payload *commonv1.CloudStorage
	node    string
	topic   bus.Topic
}

type stubProbeDataClient struct {
	queue.Client
	replyErr   *common.Error
	publishErr error
	routeTable *databasev1.RouteTable
	healthy    []string
	published  []recordedProbe
}

func (c *stubProbeDataClient) HealthyNodes() []string {
	return c.healthy
}

func (c *stubProbeDataClient) GetRouteTable() *databasev1.RouteTable {
	if c.routeTable == nil {
		return &databasev1.RouteTable{}
	}
	return c.routeTable
}

func (c *stubProbeDataClient) Publish(_ context.Context, topic bus.Topic, messages ...bus.Message) (bus.Future, error) {
	if c.publishErr != nil {
		return nil, c.publishErr
	}
	for _, m := range messages {
		cs, _ := m.Data().(*commonv1.CloudStorage)
		c.published = append(c.published, recordedProbe{
			topic:   topic,
			node:    m.Node(),
			payload: cs,
		})
	}
	if c.replyErr != nil {
		return stubBusFuture{msg: bus.NewMessage(bus.MessageID(1), c.replyErr)}, nil
	}
	return stubBusFuture{msg: bus.NewMessage(bus.MessageID(1), messages[0].Data())}, nil
}

type stubGroupRegistry struct {
	schema.Group
	stored      map[string]*commonv1.Group
	createCalls int
	updateCalls int
}

func (g *stubGroupRegistry) GetGroup(_ context.Context, name string) (*commonv1.Group, error) {
	if existing, ok := g.stored[name]; ok {
		return proto.Clone(existing).(*commonv1.Group), nil
	}
	return nil, schema.ErrGRPCResourceNotFound
}

func (g *stubGroupRegistry) CreateGroup(_ context.Context, group *commonv1.Group) (int64, error) {
	g.createCalls++
	g.stored[group.GetMetadata().GetName()] = proto.Clone(group).(*commonv1.Group)
	return int64(g.createCalls), nil
}

func (g *stubGroupRegistry) UpdateGroup(_ context.Context, group *commonv1.Group) (int64, error) {
	g.updateCalls++
	g.stored[group.GetMetadata().GetName()] = proto.Clone(group).(*commonv1.Group)
	return int64(g.updateCalls), nil
}

type stubMetadataRepo struct {
	metadata.Repo
	groups *stubGroupRegistry
}

func (r *stubMetadataRepo) GroupRegistry() schema.Group {
	return r.groups
}

func buildTestRBACContext(t *testing.T, user string) context.Context {
	t.Helper()
	snap, err := auth.CompileSnapshot(1, []byte(mockPolicyYaml))
	require.NoError(t, err)
	ctx := ContextWithSnapshot(context.Background(), snap)
	if user == "" {
		return ctx
	}
	p, ok := snap.Authenticate(user, "secret")
	require.True(t, ok)
	return context.WithValue(ctx, principalContextKey{}, p)
}

func sampleCloudGroup(name string, stages ...*commonv1.LifecycleStage) *commonv1.Group {
	return &commonv1.Group{
		Metadata: &commonv1.Metadata{Name: name},
		Catalog:  commonv1.Catalog_CATALOG_MEASURE,
		ResourceOpts: &commonv1.ResourceOpts{
			ShardNum:        1,
			SegmentInterval: &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 1},
			Ttl:             &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 7},
			Stages:          stages,
		},
	}
}

func sampleStage(name, selector string, cs *commonv1.CloudStorage) *commonv1.LifecycleStage {
	return &commonv1.LifecycleStage{
		Name:            name,
		ShardNum:        1,
		SegmentInterval: &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 1},
		Ttl:             &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 30},
		NodeSelector:    selector,
		Close:           true,
		CloudStorage:    cs,
	}
}

func sampleNode(name string, labels map[string]string) *databasev1.Node {
	return &databasev1.Node{
		Metadata: &commonv1.Metadata{Name: name},
		Labels:   labels,
	}
}

func TestRequireCloudStorageAdmin(t *testing.T) {
	t.Run("admin_allowed", func(t *testing.T) {
		require.NoError(t, requireCloudStorageAdmin(buildTestRBACContext(t, "ops-admin")))
	})

	for _, user := range []string{"team-writer", "global-schema-writer", ""} {
		label := user
		if label == "" {
			label = "missing_principal"
		}
		t.Run("non_admin_denied_"+label, func(t *testing.T) {
			err := requireCloudStorageAdmin(buildTestRBACContext(t, user))
			require.Equal(t, codes.PermissionDenied, status.Code(err))
			require.ErrorContains(t, err, "requires cluster:admin permission")
		})
	}

	t.Run("rbac_disabled_allowed", func(t *testing.T) {
		require.NoError(t, requireCloudStorageAdmin(context.Background()))
	})
}

func TestPickProbeTargetNode(t *testing.T) {
	route := &databasev1.RouteTable{
		Registered: []*databasev1.Node{
			sampleNode("data-cold-down", map[string]string{"type": "cold"}),
			sampleNode("data-cold-2", map[string]string{"type": "cold"}),
			sampleNode("data-warm-1", map[string]string{"type": "warm"}),
			sampleNode("data-hot-1", map[string]string{"type": "hot"}),
		},
	}
	client := &stubProbeDataClient{
		healthy:    []string{"data-warm-1", "data-hot-1", "data-cold-2"},
		routeTable: route,
	}
	cs := &commonv1.CloudStorage{Provider: "s3", Target: "banyandb-cold", VerifyOnSave: true}

	t.Run("matches_stage_node_selector", func(t *testing.T) {
		stages := []*commonv1.LifecycleStage{sampleStage("cold", "type=cold", cs)}
		got, err := pickProbeTargetNode(client, stages, 0)
		require.NoError(t, err)
		require.Equal(t, "data-cold-2", got)
	})

	t.Run("falls_back_to_preceding_stage_selector", func(t *testing.T) {
		stages := []*commonv1.LifecycleStage{
			sampleStage("warm", "type=warm", nil),
			sampleStage("cold", "", cs),
		}
		got, err := pickProbeTargetNode(client, stages, 1)
		require.NoError(t, err)
		require.Equal(t, "data-warm-1", got)
	})

	t.Run("falls_back_to_any_healthy_node", func(t *testing.T) {
		stages := []*commonv1.LifecycleStage{sampleStage("cold", "", cs)}
		got, err := pickProbeTargetNode(client, stages, 0)
		require.NoError(t, err)
		require.Equal(t, "data-cold-2", got)
	})

	t.Run("fails_when_no_healthy_nodes", func(t *testing.T) {
		emptyClient := &stubProbeDataClient{routeTable: route}
		stages := []*commonv1.LifecycleStage{sampleStage("cold", "", cs)}
		_, err := pickProbeTargetNode(emptyClient, stages, 0)
		require.Equal(t, codes.Unavailable, status.Code(err))
		require.ErrorContains(t, err, "no healthy data node available")
	})

	t.Run("fails_when_stage_selector_matches_none", func(t *testing.T) {
		stages := []*commonv1.LifecycleStage{sampleStage("cold", "type=archive", cs)}
		_, err := pickProbeTargetNode(client, stages, 0)
		require.Equal(t, codes.Unavailable, status.Code(err))
		require.ErrorContains(t, err, "matches node_selector")
	})

	t.Run("fails_on_invalid_selector", func(t *testing.T) {
		stages := []*commonv1.LifecycleStage{sampleStage("cold", "key~value", cs)}
		_, err := pickProbeTargetNode(client, stages, 0)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	})
}

func TestCloudStorageProbeCreateGate(t *testing.T) {
	cs := &commonv1.CloudStorage{Provider: "s3", Target: "banyandb-cold", Identity: "role-a", VerifyOnSave: true}
	group := sampleCloudGroup("team_a", sampleStage("cold", "type=cold", cs))
	route := &databasev1.RouteTable{
		Registered: []*databasev1.Node{sampleNode("data-cold-1", map[string]string{"type": "cold"})},
	}

	t.Run("non_admin_rejected_before_probe_and_save", func(t *testing.T) {
		groups := &stubGroupRegistry{stored: map[string]*commonv1.Group{}}
		dc := &stubProbeDataClient{healthy: []string{"data-cold-1"}, routeTable: route}
		srv := &groupRegistryServer{schemaRegistry: &stubMetadataRepo{groups: groups}, dataClient: dc, metrics: newBypassMetrics()}

		_, err := srv.Create(buildTestRBACContext(t, "team-writer"), &databasev1.GroupRegistryServiceCreateRequest{Group: group})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
		require.Empty(t, dc.published)
		require.Zero(t, groups.createCalls)
	})

	t.Run("probe_failure_blocks_create", func(t *testing.T) {
		groups := &stubGroupRegistry{stored: map[string]*commonv1.Group{}}
		dc := &stubProbeDataClient{
			healthy:    []string{"data-cold-1"},
			routeTable: route,
			replyErr:   common.NewError("cloud storage probe failed at s3:PutObject (AccessDenied)"),
		}
		srv := &groupRegistryServer{schemaRegistry: &stubMetadataRepo{groups: groups}, dataClient: dc, metrics: newBypassMetrics()}

		_, err := srv.Create(buildTestRBACContext(t, "ops-admin"), &databasev1.GroupRegistryServiceCreateRequest{Group: group})
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		require.ErrorContains(t, err, "s3:PutObject (AccessDenied)")
		require.Len(t, dc.published, 1)
		require.Equal(t, "data-cold-1", dc.published[0].node)
		require.Zero(t, groups.createCalls)
	})

	t.Run("admin_probe_success_allocates_to_data_node_and_saves", func(t *testing.T) {
		groups := &stubGroupRegistry{stored: map[string]*commonv1.Group{}}
		dc := &stubProbeDataClient{healthy: []string{"data-cold-1"}, routeTable: route}
		srv := &groupRegistryServer{schemaRegistry: &stubMetadataRepo{groups: groups}, dataClient: dc, metrics: newBypassMetrics()}

		_, err := srv.Create(buildTestRBACContext(t, "ops-admin"), &databasev1.GroupRegistryServiceCreateRequest{Group: group})
		require.NoError(t, err)
		require.Len(t, dc.published, 1)
		require.Equal(t, data.TopicCloudStorageProbe, dc.published[0].topic)
		require.Equal(t, "data-cold-1", dc.published[0].node)
		require.True(t, proto.Equal(cs, dc.published[0].payload))
		require.Equal(t, 1, groups.createCalls)
	})

	t.Run("standalone_local_pipeline_dispatches_in_process", func(t *testing.T) {
		localPipe := queue.Local()
		var gotPayload *commonv1.CloudStorage
		require.NoError(t, localPipe.Subscribe(data.TopicCloudStorageProbe, &localProbeStubListener{
			onProbe: func(p *commonv1.CloudStorage) bus.Message {
				gotPayload = p
				return bus.NewMessage(bus.MessageID(1), p)
			},
		}))
		groups := &stubGroupRegistry{stored: map[string]*commonv1.Group{}}
		srv := &groupRegistryServer{schemaRegistry: &stubMetadataRepo{groups: groups}, dataClient: localPipe, standalone: true, metrics: newBypassMetrics()}

		_, err := srv.Create(buildTestRBACContext(t, "ops-admin"), &databasev1.GroupRegistryServiceCreateRequest{Group: group})
		require.NoError(t, err)
		require.True(t, proto.Equal(cs, gotPayload))
		require.Equal(t, 1, groups.createCalls)
	})
}

func TestCloudStorageProbeUpdateDiffGate(t *testing.T) {
	initialCS := &commonv1.CloudStorage{Provider: "s3", Target: "banyandb-cold", Identity: "role-a", VerifyOnSave: true}
	existing := sampleCloudGroup("team_a", sampleStage("cold", "type=cold", initialCS))
	route := &databasev1.RouteTable{
		Registered: []*databasev1.Node{sampleNode("data-cold-1", map[string]string{"type": "cold"})},
	}

	t.Run("non_admin_unrelated_ttl_update_skips_probe_and_succeeds", func(t *testing.T) {
		groups := &stubGroupRegistry{stored: map[string]*commonv1.Group{"team_a": proto.Clone(existing).(*commonv1.Group)}}
		dc := &stubProbeDataClient{healthy: []string{"data-cold-1"}, routeTable: route}
		srv := &groupRegistryServer{schemaRegistry: &stubMetadataRepo{groups: groups}, dataClient: dc, metrics: newBypassMetrics()}

		next := proto.Clone(existing).(*commonv1.Group)
		next.ResourceOpts.Ttl.Num = 14
		_, err := srv.Update(buildTestRBACContext(t, "team-writer"), &databasev1.GroupRegistryServiceUpdateRequest{Group: next})
		require.NoError(t, err)
		require.Empty(t, dc.published)
		require.Equal(t, 1, groups.updateCalls)
	})

	t.Run("non_admin_identity_change_denied_before_probe", func(t *testing.T) {
		groups := &stubGroupRegistry{stored: map[string]*commonv1.Group{"team_a": proto.Clone(existing).(*commonv1.Group)}}
		dc := &stubProbeDataClient{healthy: []string{"data-cold-1"}, routeTable: route}
		srv := &groupRegistryServer{schemaRegistry: &stubMetadataRepo{groups: groups}, dataClient: dc, metrics: newBypassMetrics()}

		next := proto.Clone(existing).(*commonv1.Group)
		next.ResourceOpts.Stages[0].CloudStorage.Identity = "role-b"
		_, err := srv.Update(buildTestRBACContext(t, "team-writer"), &databasev1.GroupRegistryServiceUpdateRequest{Group: next})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
		require.Empty(t, dc.published)
		require.Zero(t, groups.updateCalls)
	})

	t.Run("admin_identity_rotation_probes_data_node_and_updates", func(t *testing.T) {
		groups := &stubGroupRegistry{stored: map[string]*commonv1.Group{"team_a": proto.Clone(existing).(*commonv1.Group)}}
		dc := &stubProbeDataClient{healthy: []string{"data-cold-1"}, routeTable: route}
		srv := &groupRegistryServer{schemaRegistry: &stubMetadataRepo{groups: groups}, dataClient: dc, metrics: newBypassMetrics()}

		next := proto.Clone(existing).(*commonv1.Group)
		next.ResourceOpts.Stages[0].CloudStorage.Identity = "role-b"
		_, err := srv.Update(buildTestRBACContext(t, "ops-admin"), &databasev1.GroupRegistryServiceUpdateRequest{Group: next})
		require.NoError(t, err)
		require.Len(t, dc.published, 1)
		require.Equal(t, "data-cold-1", dc.published[0].node)
		require.Equal(t, "role-b", dc.published[0].payload.GetIdentity())
		require.Equal(t, 1, groups.updateCalls)
	})
}

func TestCloudStorageProbeAdditionalGates(t *testing.T) {
	cs := &commonv1.CloudStorage{Provider: "s3", Target: "bucket", Identity: "role", VerifyOnSave: true}
	existing := sampleCloudGroup("team_a", sampleStage("cold", "", cs))
	t.Run("update triggers", func(t *testing.T) {
		previous := proto.Clone(existing).(*commonv1.Group)
		previous.ResourceOpts.Stages[0].CloudStorage.VerifyOnSave = false
		require.Equal(t, []int{0}, stagesToProbeOnUpdate(previous, existing))
		withoutStage := sampleCloudGroup("team_a")
		require.Equal(t, []int{0}, stagesToProbeOnUpdate(withoutStage, existing))
		require.Empty(t, stagesToProbeOnUpdate(existing, previous))
	})
	t.Run("non-admin toggle denied", func(t *testing.T) {
		previous := proto.Clone(existing).(*commonv1.Group)
		previous.ResourceOpts.Stages[0].CloudStorage.VerifyOnSave = false
		groups := &stubGroupRegistry{stored: map[string]*commonv1.Group{"team_a": previous}}
		dc := &stubProbeDataClient{healthy: []string{"node"}}
		srv := &groupRegistryServer{schemaRegistry: &stubMetadataRepo{groups: groups}, dataClient: dc, metrics: newBypassMetrics()}
		_, err := srv.Update(buildTestRBACContext(t, "team-writer"), &databasev1.GroupRegistryServiceUpdateRequest{Group: existing})
		require.Equal(t, codes.PermissionDenied, status.Code(err))
		require.Empty(t, dc.published)
	})
	t.Run("disabled create skips dispatch", func(t *testing.T) {
		group := proto.Clone(existing).(*commonv1.Group)
		group.ResourceOpts.Stages[0].CloudStorage.VerifyOnSave = false
		groups := &stubGroupRegistry{stored: map[string]*commonv1.Group{}}
		dc := &stubProbeDataClient{}
		srv := &groupRegistryServer{schemaRegistry: &stubMetadataRepo{groups: groups}, dataClient: dc, metrics: newBypassMetrics()}
		_, err := srv.Create(buildTestRBACContext(t, "ops-admin"), &databasev1.GroupRegistryServiceCreateRequest{Group: group})
		require.NoError(t, err)
		require.Empty(t, dc.published)
	})
	for _, tc := range []struct {
		name   string
		client queue.Client
	}{
		{name: "missing client"},
		{name: "publish error", client: &stubProbeDataClient{healthy: []string{"node"}, publishErr: errors.New("dispatch failed")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := &groupRegistryServer{dataClient: tc.client}
			require.Equal(t, codes.Unavailable, status.Code(srv.probeCloudStage(context.Background(), existing, 0)))
		})
	}
}

type localProbeStubListener struct {
	*bus.UnImplementedHealthyListener
	onProbe func(*commonv1.CloudStorage) bus.Message
}

func (l *localProbeStubListener) Rev(_ context.Context, message bus.Message) bus.Message {
	cs, _ := message.Data().(*commonv1.CloudStorage)
	return l.onProbe(cs)
}
