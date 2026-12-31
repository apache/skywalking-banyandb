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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/cloud"
	"github.com/apache/skywalking-banyandb/banyand/queue/pub"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

// TestParseGroup_RejectsMissingIntervals verifies that parseGroup fails fast
// with a descriptive error when required IntervalRule fields are nil, rather
// than panicking later inside the migration log. parseGroup validates these
// fields before touching metadata.Repo or the cluster state manager, so
// passing nil for those parameters is safe in this test - if a future change
// reorders parseGroup so the deps run first, the tests will panic clearly
// and that contract should be revisited.
func TestParseGroup_RejectsMissingIntervals(t *testing.T) {
	makeGroup := func(mutate func(ro *commonv1.ResourceOpts)) *commonv1.Group {
		ro := &commonv1.ResourceOpts{
			ShardNum:        1,
			SegmentInterval: dayInterval(1),
			Ttl:             dayInterval(7),
			Stages: []*commonv1.LifecycleStage{
				stage(stageWarm, selectorWarm, 7, 7),
				stage(stageCold, selectorCold, 15, 30),
			},
		}
		mutate(ro)
		return &commonv1.Group{
			Metadata:     &commonv1.Metadata{Name: "test-group"},
			ResourceOpts: ro,
		}
	}

	cases := []struct {
		name    string
		mutate  func(*commonv1.ResourceOpts)
		errFrag string
	}{
		{
			name:    "top-level ttl missing",
			mutate:  func(ro *commonv1.ResourceOpts) { ro.Ttl = nil },
			errFrag: "group test-group: missing ttl",
		},
		{
			name:    "top-level segment_interval missing",
			mutate:  func(ro *commonv1.ResourceOpts) { ro.SegmentInterval = nil },
			errFrag: "group test-group: missing segment_interval",
		},
		{
			name:    "stage segment_interval missing",
			mutate:  func(ro *commonv1.ResourceOpts) { ro.Stages[0].SegmentInterval = nil },
			errFrag: "group test-group stage warm: missing segment_interval",
		},
		{
			name:    "stage ttl missing",
			mutate:  func(ro *commonv1.ResourceOpts) { ro.Stages[0].Ttl = nil },
			errFrag: "group test-group stage warm: missing ttl",
		},
		{
			name:    "next stage segment_interval missing",
			mutate:  func(ro *commonv1.ResourceOpts) { ro.Stages[1].SegmentInterval = nil },
			errFrag: "group test-group stage cold: missing segment_interval",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			g := makeGroup(c.mutate)
			_, _, _, _, err := parseGroup(g, "", map[string]string{"type": "warm"}, nil, nil, nil, nil, nil, nil)
			require.Error(t, err)
			assert.Contains(t, err.Error(), c.errFrag)
		})
	}
}

// Note: parseGroup's (senderNode, senderRole, senderTier) return is
// driven by resolveSelfIdentity, which is exhaustively covered by
// TestResolveSelfIdentity below. The full parseGroup body requires a
// real metadata.Repo for node.NewStageSelector (steps.go) and a real
// clusterStateMgr for the route table, so calling parseGroup from a
// unit test requires an integration harness — that coverage lives in
// test/cases/lifecycle/lifecycle.go.

// TestResolveSelfIdentity exercises both resolution passes against
// representative registry shapes. The pod-hostname pass (pass 2, empty
// selfGRPCAddr) is covered by the first block: a host-portion match on
// the registry's GrpcAddress (whether loopback, IP, or FQDN) resolves to
// the co-located data node's Metadata.Name, plus the no-match and
// empty-input guards. The --grpc-addr pass (pass 1) is covered by the
// TestResolveSelfIdentity_GRPCAddrDisambiguates regression below.
func TestResolveSelfIdentity(t *testing.T) {
	nodes := []*databasev1.Node{
		// Production-bug repro: lifecycle's --grpc-addr is
		// 127.0.0.1:17912, but the data pod registered its
		// GrpcAddress as the headless-service DNS form. The new
		// algorithm must match on the host portion (data-hot-0).
		{Metadata: &commonv1.Metadata{Name: "data-hot-0:17912"}, GrpcAddress: "data-hot-0.data-hot-headless.ns:17912", Labels: map[string]string{"type": "hot"}},

		// Loopback-registered case: --grpc-addr "127.0.0.1:17912"
		// matches the loopback form via isLoopbackHost equivalence.
		{Metadata: &commonv1.Metadata{Name: "data-warm-0:17912"}, GrpcAddress: "127.0.0.1:17912", Labels: map[string]string{"type": "warm"}},

		// IP-only registered case (NodeHostProvider=ip): must NOT
		// match unless the selfPodHost is itself an IP, so we
		// expect an empty result here. The first case in this
		// table covers the production path; this one documents
		// the known limitation of the post-fix algorithm.
		{Metadata: &commonv1.Metadata{Name: "data-cold-0:17912"}, GrpcAddress: "10.116.3.84:17912", Labels: map[string]string{"type": "cold"}},
	}

	node, tier, ok := resolveSelfIdentity("", "data-hot-0", nodes)
	assert.True(t, ok, "DNS-form GrpcAddress must match by host portion (the production-bug case)")
	assert.Equal(t, "data-hot-0:17912", node)
	assert.Equal(t, "hot", tier)

	node, tier, ok = resolveSelfIdentity("", "127.0.0.1", nodes)
	assert.True(t, ok, "loopback GrpcAddress matches a loopback selfPodHost")
	assert.Equal(t, "data-warm-0:17912", node)
	assert.Equal(t, "warm", tier)

	// selfPodHost="10.116.3.84" matches the IP-form entry.
	node, tier, ok = resolveSelfIdentity("", "10.116.3.84", nodes)
	assert.True(t, ok, "IP-form GrpcAddress matches an IP selfPodHost")
	assert.Equal(t, "data-cold-0:17912", node)
	assert.Equal(t, "cold", tier)

	// selfPodHost="data-warm-1" is not in the registry: no match.
	_, _, ok = resolveSelfIdentity("", "data-warm-1", nodes)
	assert.False(t, ok, "selfPodHost not in registry must return ok=false (no wildcard)")

	// Empty selfGRPCAddr and selfPodHost: no match.
	_, _, ok = resolveSelfIdentity("", "", nodes)
	assert.False(t, ok, "empty inputs must return ok=false (no panic)")

	// grpcAddrEqual: post-fix also accepts host-portion exact match.
	assert.True(t, grpcAddrEqual("data-x.headless:17912", "data-x:17912"),
		"same port and same host (after SplitHostPort) must match")
	assert.True(t, grpcAddrEqual("127.0.0.1:17912", "127.0.0.1:17912"),
		"exact match still works")
	assert.True(t, grpcAddrEqual("localhost:17912", "127.0.0.1:17912"),
		"loopback-vs-loopback still works")
	assert.False(t, grpcAddrEqual("data-x:17912", "data-y:17912"),
		"different hosts with same port must not match")
}

// TestResolveSelfIdentity_GRPCAddrDisambiguates is the regression for the
// distributed-lifecycle CI flake: a hot and a warm data node both register
// on 127.0.0.1, differing only by port. Hostname matching (pass 2) strips
// the port, so both nodes match a loopback selfPodHost and the resolver
// returns whichever the registry listing happens to order first — here the
// warm node is listed first, which produced remote_tier="warm" instead of
// "hot". The --grpc-addr pass (pass 1) compares the full host:port and must
// pin the co-located hot node regardless of registry order.
func TestResolveSelfIdentity_GRPCAddrDisambiguates(t *testing.T) {
	// Warm node deliberately listed first to defeat any first-match bias.
	nodes := []*databasev1.Node{
		{Metadata: &commonv1.Metadata{Name: "127.0.0.1:41777"}, GrpcAddress: "127.0.0.1:41777", Labels: map[string]string{"type": "warm"}},
		{Metadata: &commonv1.Metadata{Name: "127.0.0.1:17912"}, GrpcAddress: "127.0.0.1:17912", Labels: map[string]string{"type": "hot"}},
	}

	// Pass 1 (--grpc-addr set): resolves the exact co-located hot node.
	node, tier, ok := resolveSelfIdentity("127.0.0.1:17912", "127.0.0.1", nodes)
	assert.True(t, ok)
	assert.Equal(t, "127.0.0.1:17912", node, "--grpc-addr pass must pin the co-located node by full host:port")
	assert.Equal(t, "hot", tier, "must resolve the hot tier even though the warm node shares the host and is listed first")

	// Pass 2 (--grpc-addr empty): hostname matching alone cannot tell the
	// two loopback nodes apart and returns the first-listed warm node.
	// This documents exactly why pass 1 is required.
	_, tier, ok = resolveSelfIdentity("", "127.0.0.1", nodes)
	assert.True(t, ok)
	assert.Equal(t, "warm", tier, "hostname-only matching is order-dependent — the flake this fix eliminates")
}

func TestParseGroup_CloudStageBypass(t *testing.T) {
	l := logger.GetLogger("test")
	nodes := []*databasev1.Node{
		{Metadata: &commonv1.Metadata{Name: "data-hot-1"}, GrpcAddress: "127.0.0.1:17912", Labels: map[string]string{"type": "hot"}},
		{Metadata: &commonv1.Metadata{Name: "data-warm-1"}, GrpcAddress: "127.0.0.1:27912", Labels: map[string]string{"type": "warm"}},
	}

	t.Run("hot_to_cloud_cold_bypasses_physical_routing", func(t *testing.T) {
		coldStage := stage(stageCold, "", 1, 30)
		coldStage.Close = true
		coldStage.CloudStorage = &commonv1.CloudStorage{
			Provider: "s3",
			Target:   "archive-bucket",
			Prefix:   "prod",
		}
		g := &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: "sw_metric"},
			Catalog:  commonv1.Catalog_CATALOG_MEASURE,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        2,
				SegmentInterval: dayInterval(1),
				Ttl:             dayInterval(7),
				Stages:          []*commonv1.LifecycleStage{coldStage},
			},
		}

		gc, senderNode, senderRole, senderTier, err := parseGroup(g, "127.0.0.1:17912", map[string]string{"type": "hot"}, nodes, l, nil, nil, nil, nil)
		require.NoError(t, err)
		require.NotNil(t, gc)
		assert.Nil(t, gc.NodeSelector)
		assert.Nil(t, gc.QueueClient)
		assert.Equal(t, "hot", gc.SourceStage)
		assert.Equal(t, stageCold, gc.TargetStage)
		assert.Equal(t, "data-hot-1", gc.SelfNodeID)
		assert.Equal(t, "data-hot-1", senderNode)
		assert.Equal(t, lifecycleRoleName, senderRole)
		assert.Equal(t, "hot", senderTier)
		require.NotNil(t, gc.CloudStorage)
		assert.Equal(t, "archive-bucket", gc.CloudStorage.Target)
		assert.Equal(t, uint32(7), gc.AccumulatedTTL.Num)
		gc.CloudStorage.Target = "mutated"
		assert.Equal(t, "archive-bucket", coldStage.CloudStorage.Target, "CloudStorage must be cloned")
		gc.Close()
	})

	t.Run("warm_to_cloud_cold_accumulates_ttl", func(t *testing.T) {
		warmStage := stage(stageWarm, selectorWarm, 1, 14)
		coldStage := stage(stageCold, "", 1, 30)
		coldStage.Close = true
		coldStage.CloudStorage = &commonv1.CloudStorage{Provider: "s3", Target: "archive-bucket"}
		g := &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: "sw_stream"},
			Catalog:  commonv1.Catalog_CATALOG_STREAM,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: dayInterval(1),
				Ttl:             dayInterval(7),
				Stages:          []*commonv1.LifecycleStage{warmStage, coldStage},
			},
		}

		gc, senderNode, _, senderTier, err := parseGroup(g, "127.0.0.1:27912", map[string]string{"type": "warm"}, nodes, l, nil, nil, nil, nil)
		require.NoError(t, err)
		require.NotNil(t, gc)
		assert.Equal(t, stageWarm, gc.SourceStage)
		assert.Equal(t, stageCold, gc.TargetStage)
		assert.Equal(t, "data-warm-1", gc.SelfNodeID)
		assert.Equal(t, "data-warm-1", senderNode)
		assert.Equal(t, "warm", senderTier)
		assert.Equal(t, uint32(21), gc.AccumulatedTTL.Num)
		require.NotNil(t, gc.CloudStorage)
	})

	t.Run("cloud_stage_with_empty_selector_never_matches_as_source", func(t *testing.T) {
		cloudFirst := stage("cloud-a", "", 1, 10)
		cloudFirst.Close = true
		cloudFirst.CloudStorage = &commonv1.CloudStorage{Provider: "s3", Target: "b-a"}
		warmStage := stage(stageWarm, selectorWarm, 1, 14)
		cloudSecond := stage(stageCold, "", 1, 30)
		cloudSecond.Close = true
		cloudSecond.CloudStorage = &commonv1.CloudStorage{Provider: "s3", Target: "b-cold"}
		g := &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: "sw_trace"},
			Catalog:  commonv1.Catalog_CATALOG_TRACE,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: dayInterval(1),
				Ttl:             dayInterval(7),
				Stages:          []*commonv1.LifecycleStage{cloudFirst, warmStage, cloudSecond},
			},
		}

		gc, _, _, _, err := parseGroup(g, "127.0.0.1:27912", map[string]string{"type": "warm"}, nodes, l, nil, nil, nil, nil)
		require.NoError(t, err)
		require.NotNil(t, gc)
		assert.Equal(t, stageWarm, gc.SourceStage)
		assert.Equal(t, stageCold, gc.TargetStage)
		assert.Equal(t, uint32(31), gc.AccumulatedTTL.Num, "earlier cloud stage TTL must be included in accumulated TTL")
		assert.Equal(t, "b-cold", gc.CloudStorage.Target)
	})

	t.Run("earlier_cloud_stage_with_selector_counts_toward_accumulated_ttl", func(t *testing.T) {
		archiveStage := stage("archive", "type=archive", 1, 10)
		archiveStage.Close = true
		archiveStage.CloudStorage = &commonv1.CloudStorage{Provider: "s3", Target: "b-archive"}
		warmStage := stage(stageWarm, selectorWarm, 1, 14)
		coldStage := stage(stageCold, "", 1, 30)
		coldStage.Close = true
		coldStage.CloudStorage = &commonv1.CloudStorage{Provider: "s3", Target: "b-cold"}
		g := &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: "sw_stream"},
			Catalog:  commonv1.Catalog_CATALOG_STREAM,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: dayInterval(1),
				Ttl:             dayInterval(7),
				Stages:          []*commonv1.LifecycleStage{archiveStage, warmStage, coldStage},
			},
		}

		gc, _, _, _, err := parseGroup(g, "127.0.0.1:27912", map[string]string{"type": "warm"}, nodes, l, nil, nil, nil, nil)
		require.NoError(t, err)
		require.NotNil(t, gc)
		assert.Equal(t, stageWarm, gc.SourceStage)
		assert.Equal(t, stageCold, gc.TargetStage)
		assert.Equal(t, uint32(31), gc.AccumulatedTTL.Num, "expected 7d + 10d (archive) + 14d (warm) = 31d")
	})

	t.Run("node_matching_explicit_cloud_stage_selector_has_no_next_stage", func(t *testing.T) {
		warmStage := stage(stageWarm, selectorWarm, 1, 14)
		coldStage := stage(stageCold, selectorCold, 1, 30)
		coldStage.Close = true
		coldStage.CloudStorage = &commonv1.CloudStorage{Provider: "s3", Target: "b-cold"}
		g := &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: "sw_stream"},
			Catalog:  commonv1.Catalog_CATALOG_STREAM,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: dayInterval(1),
				Ttl:             dayInterval(7),
				Stages:          []*commonv1.LifecycleStage{warmStage, coldStage},
			},
		}

		coldNodes := []*databasev1.Node{
			nodes[0],
			nodes[1],
			{
				Metadata:    &commonv1.Metadata{Name: "data-cold-1"},
				GrpcAddress: "127.0.0.1:37912",
				Labels:      map[string]string{"type": "cold"},
			},
		}
		gc, _, _, _, err := parseGroup(g, "127.0.0.1:37912", map[string]string{"type": "cold"}, coldNodes, l, nil, nil, nil, nil)
		require.NoError(t, err)
		assert.Nil(t, gc, "node matching explicit cloud stage selector must not fall back to Stages[0]")
	})

	t.Run("routes_via_cloud_groups_index_lookup", func(t *testing.T) {
		coldStage := stage(stageCold, "", 1, 30)
		coldStage.Close = true
		g := &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: "sw_indexed"},
			Catalog:  commonv1.Catalog_CATALOG_MEASURE,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: dayInterval(1),
				Ttl:             dayInterval(7),
				Stages:          []*commonv1.LifecycleStage{coldStage},
			},
		}
		cloudIdx := &cloud.GroupsIndex{
			Groups: []cloud.GroupEntry{{
				Name:       "sw_indexed",
				Catalog:    commonv1.Catalog_CATALOG_MEASURE.String(),
				CloudStage: stageCold,
				Provider:   "s3",
				Target:     "indexed-bucket",
				Prefix:     "prod-cluster",
			}},
		}

		gc, _, _, _, err := parseGroup(g, "127.0.0.1:17912", map[string]string{"type": "hot"}, nodes, l, nil, nil, nil, cloudIdx)
		require.NoError(t, err)
		require.NotNil(t, gc)
		assert.Nil(t, gc.NodeSelector)
		assert.Nil(t, gc.QueueClient)
		require.NotNil(t, gc.CloudStorage)
		assert.Equal(t, "s3", gc.CloudStorage.Provider)
		assert.Equal(t, "indexed-bucket", gc.CloudStorage.Target)
		assert.Equal(t, "prod-cluster", gc.CloudStorage.Prefix)
	})
}

func TestResolveGroupStage_PureStageSelectionAndDataNodeAgreement(t *testing.T) {
	l := logger.GetLogger("test")

	t.Run("missing_resource_opts_or_stages_errors", func(t *testing.T) {
		_, err := resolveGroupStage(&commonv1.Group{Metadata: &commonv1.Metadata{Name: "g"}}, nil, l, nil)
		require.ErrorContains(t, err, "no resource opts")

		_, err = resolveGroupStage(&commonv1.Group{
			Metadata:     &commonv1.Metadata{Name: "g"},
			ResourceOpts: &commonv1.ResourceOpts{},
		}, nil, l, nil)
		require.ErrorContains(t, err, "no stages")
	})

	t.Run("invalid_node_selector_errors", func(t *testing.T) {
		g := &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: "g"},
			ResourceOpts: &commonv1.ResourceOpts{
				SegmentInterval: dayInterval(1),
				Ttl:             dayInterval(7),
				Stages:          []*commonv1.LifecycleStage{stage(stageWarm, "=warm", 1, 7)},
			},
		}
		_, err := resolveGroupStage(g, map[string]string{"type": "warm"}, l, nil)
		require.ErrorContains(t, err, "failed to parse node selector")
	})

	t.Run("physical_stages_hot_warm_cold", func(t *testing.T) {
		g := &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: "sw_metric"},
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: dayInterval(1),
				Ttl:             dayInterval(7),
				Stages: []*commonv1.LifecycleStage{
					stage(stageWarm, selectorWarm, 5, 14),
					stage(stageCold, selectorCold, 15, 30),
				},
			},
		}

		hotRes, err := resolveGroupStage(g, map[string]string{"type": "hot"}, l, nil)
		require.NoError(t, err)
		require.NotNil(t, hotRes)
		assert.Equal(t, "hot", hotRes.sourceStage)
		assert.Equal(t, stageWarm, hotRes.nextStage.Name)
		assert.Equal(t, uint32(1), hotRes.segmentInterval.Num)
		assert.Equal(t, uint32(5), hotRes.targetSegmentInterval.Num)
		assert.Equal(t, uint32(7), hotRes.accumulatedTTL.Num)

		warmRes, err := resolveGroupStage(g, map[string]string{"type": "warm"}, l, nil)
		require.NoError(t, err)
		require.NotNil(t, warmRes)
		assert.Equal(t, stageWarm, warmRes.sourceStage)
		assert.Equal(t, stageCold, warmRes.nextStage.Name)
		assert.Equal(t, uint32(5), warmRes.segmentInterval.Num)
		assert.Equal(t, uint32(15), warmRes.targetSegmentInterval.Num)
		assert.Equal(t, uint32(21), warmRes.accumulatedTTL.Num)

		coldRes, err := resolveGroupStage(g, map[string]string{"type": "cold"}, l, nil)
		require.NoError(t, err)
		assert.Nil(t, coldRes, "terminal physical stage has no next stage")
	})

	t.Run("agrees_with_data_node_ResolveStageResourceOpts_when_cloud_cold_has_empty_selector", func(t *testing.T) {
		coldStage := stage(stageCold, "", 30, 90)
		coldStage.Close = true
		coldStage.CloudStorage = &commonv1.CloudStorage{Provider: "s3", Target: "banyandb-cold"}
		g := &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: "sw_metric"},
			Catalog:  commonv1.Catalog_CATALOG_MEASURE,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: dayInterval(1),
				Ttl:             dayInterval(7),
				Stages: []*commonv1.LifecycleStage{
					stage(stageWarm, selectorWarm, 10, 14),
					coldStage,
				},
			},
		}

		for _, raw := range []string{"", "  ", ",", " , , "} {
			coldStage.NodeSelector = raw
			for _, labels := range []map[string]string{{"type": "hot"}, {"type": "warm"}} {
				dataNodeOpts, _, _, err := pub.ResolveStageResourceOpts(g.ResourceOpts, labels)
				require.NoError(t, err)
				lifecycleRes, err := resolveGroupStage(g, labels, l, nil)
				require.NoError(t, err)
				require.NotNil(t, lifecycleRes, "labels %v selector %q", labels, raw)
				assert.Equal(t, labels["type"], lifecycleRes.sourceStage)
				assert.Equal(t, dataNodeOpts.SegmentInterval.Num, lifecycleRes.segmentInterval.Num,
					"source segment interval must match data node for %v", labels)
				assert.Equal(t, dataNodeOpts.Ttl.Num, lifecycleRes.accumulatedTTL.Num,
					"accumulated TTL must match data node for %v", labels)
			}
		}
	})
}
