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

package cloud

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/metadata/service"
	"github.com/apache/skywalking-banyandb/pkg/test"
)

type stubIndexGroupRegistry struct {
	schema.Group
	groups []*commonv1.Group
}

func (g *stubIndexGroupRegistry) ListGroup(_ context.Context) ([]*commonv1.Group, error) {
	return g.groups, nil
}

type stubIndexRepo struct {
	metadata.Repo
	groups         *stubIndexGroupRegistry
	registeredKind schema.Kind
}

func (r *stubIndexRepo) GroupRegistry() schema.Group {
	return r.groups
}

func (r *stubIndexRepo) RegisterHandler(_ string, kind schema.Kind, _ schema.EventHandler) {
	r.registeredKind = kind
}

func TestIndexServiceLifecycleAndEvents(t *testing.T) {
	t.Run("guard_clauses", func(t *testing.T) {
		svc := NewIndexService(nil)
		require.ErrorContains(t, svc.PreRun(context.Background()), "metadata repo is nil")
		svc.indexPath = ""
		require.ErrorContains(t, svc.Validate(), "cannot be empty")
	})

	t.Run("sync_events_and_skip_non_cloud_writes", func(t *testing.T) {
		indexPath := filepath.Join(t.TempDir(), DefaultCloudGroupsIndexFile)
		initial := makeTestGroup("sw_metric", commonv1.Catalog_CATALOG_MEASURE,
			&commonv1.LifecycleStage{Name: "cold", Close: true, CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "b-cold", Prefix: "prod"}},
		)
		repo := &stubIndexRepo{groups: &stubIndexGroupRegistry{groups: []*commonv1.Group{initial}}}

		svc := NewIndexService(repo)
		require.NoError(t, svc.FlagSet().Parse([]string{"--cloud-groups-index-path=" + indexPath}))
		require.NoError(t, svc.Validate())
		require.NoError(t, svc.PreRun(context.Background()))
		require.Equal(t, schema.KindGroup, repo.registeredKind)

		idx, err := ReadIndex(indexPath)
		require.NoError(t, err)
		require.Len(t, idx.Groups, 1)
		initialTS := idx.UpdatedAtNanos

		localGroup := makeTestGroup("local_only", commonv1.Catalog_CATALOG_STREAM, &commonv1.LifecycleStage{Name: "warm"})
		svc.OnAddOrUpdate(schema.Metadata{TypeMeta: schema.TypeMeta{Kind: schema.KindStream, Name: "ignored"}, Spec: localGroup})
		svc.OnAddOrUpdate(schema.Metadata{TypeMeta: schema.TypeMeta{Kind: schema.KindGroup, Name: "local_only"}, Spec: localGroup})
		svc.OnDelete(schema.Metadata{TypeMeta: schema.TypeMeta{Kind: schema.KindGroup, Name: "local_only"}, Spec: localGroup})
		afterLocal, err := ReadIndex(indexPath)
		require.NoError(t, err)
		require.Equal(t, initialTS, afterLocal.UpdatedAtNanos)

		updated := makeTestGroup("sw_metric", commonv1.Catalog_CATALOG_MEASURE,
			&commonv1.LifecycleStage{Name: "cold", Close: true, CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "b-cold", Prefix: "prod"}},
			&commonv1.LifecycleStage{Name: "archive", Close: true, CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "b-arch"}},
		)
		svc.OnAddOrUpdate(schema.Metadata{TypeMeta: schema.TypeMeta{Kind: schema.KindGroup, Name: "sw_metric"}, Spec: updated})
		afterUpdate, err := ReadIndex(indexPath)
		require.NoError(t, err)
		require.Len(t, afterUpdate.Groups, 2)
		require.Equal(t, "archive", afterUpdate.Groups[0].CloudStage)
		require.Equal(t, "cold", afterUpdate.Groups[1].CloudStage)

		svc.OnDelete(schema.Metadata{TypeMeta: schema.TypeMeta{Kind: schema.KindGroup, Name: "sw_metric"}, Spec: updated})
		afterDelete, err := ReadIndex(indexPath)
		require.NoError(t, err)
		require.Empty(t, afterDelete.Groups)
	})
}

func TestIndexServiceLiveMetadataSyncAndRecovery(t *testing.T) {
	gomega.RegisterTestingT(t)
	metaSvc, err := service.NewService()
	require.NoError(t, err)
	indexSvc := NewIndexService(metaSvc)

	metaPath, metaCleanup, err := test.NewSpace()
	require.NoError(t, err)
	defer metaCleanup()
	ports, err := test.AllocateFreePorts(1)
	require.NoError(t, err)
	indexPath := filepath.Join(t.TempDir(), DefaultCloudGroupsIndexFile)

	stopModules := test.SetupModules(
		[]string{
			"--schema-server-root-path=" + metaPath,
			fmt.Sprintf("--schema-server-grpc-port=%d", ports[0]),
			"--schema-server-grpc-host=127.0.0.1",
			"--cloud-groups-index-path=" + indexPath,
		},
		metaSvc,
		indexSvc,
	)
	defer stopModules()

	ctx := context.Background()
	interval := &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 1}
	ttl := &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 7}

	localGroup := &commonv1.Group{
		Metadata: &commonv1.Metadata{Name: "local-group"},
		Catalog:  commonv1.Catalog_CATALOG_STREAM,
		ResourceOpts: &commonv1.ResourceOpts{
			ShardNum:        1,
			SegmentInterval: interval,
			Ttl:             ttl,
		},
	}
	_, err = metaSvc.GroupRegistry().CreateGroup(ctx, localGroup)
	require.NoError(t, err)

	cloudGroup := &commonv1.Group{
		Metadata: &commonv1.Metadata{Name: "cloud-group"},
		Catalog:  commonv1.Catalog_CATALOG_MEASURE,
		ResourceOpts: &commonv1.ResourceOpts{
			ShardNum:        1,
			SegmentInterval: interval,
			Ttl:             ttl,
			Stages: []*commonv1.LifecycleStage{{
				Name:            "cold",
				ShardNum:        1,
				SegmentInterval: interval,
				Ttl:             ttl,
				Close:           true,
				CloudStorage:    &commonv1.CloudStorage{Provider: "s3", Target: "banyandb-cold", Prefix: "prod"},
			}},
		},
	}
	_, err = metaSvc.GroupRegistry().CreateGroup(ctx, cloudGroup)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		idx, readErr := ReadIndex(indexPath)
		return readErr == nil && len(idx.Groups) == 1 && idx.Groups[0].Name == "cloud-group" && idx.Groups[0].CloudStage == "cold"
	}, 5*time.Second, 20*time.Millisecond)

	cloudGroup.ResourceOpts.Stages = append(cloudGroup.ResourceOpts.Stages, &commonv1.LifecycleStage{
		Name:            "archive",
		ShardNum:        1,
		SegmentInterval: interval,
		Ttl:             ttl,
		Close:           true,
		CloudStorage:    &commonv1.CloudStorage{Provider: "s3", Target: "banyandb-archive"},
	})
	_, err = metaSvc.GroupRegistry().UpdateGroup(ctx, cloudGroup)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		idx, readErr := ReadIndex(indexPath)
		return readErr == nil && len(idx.Groups) == 2 && idx.Groups[0].CloudStage == "archive" && idx.Groups[1].CloudStage == "cold"
	}, 5*time.Second, 20*time.Millisecond)

	require.NoError(t, os.Remove(indexPath))
	rebuilt, err := LoadOrRebuildIndex(ctx, indexPath, metaSvc.GroupRegistry())
	require.NoError(t, err)
	require.Len(t, rebuilt.Groups, 2)

	deleted, _, err := metaSvc.GroupRegistry().DeleteGroup(ctx, "cloud-group")
	require.NoError(t, err)
	require.True(t, deleted)

	require.Eventually(t, func() bool {
		idx, readErr := ReadIndex(indexPath)
		return readErr == nil && len(idx.Groups) == 0
	}, 5*time.Second, 20*time.Millisecond)
}
