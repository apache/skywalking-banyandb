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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/metadata/service"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/test"
)

type cloudLogRecord struct {
	fields map[string]any
	module string
	level  zerolog.Level
}

type cloudLogSink struct {
	records []cloudLogRecord
	mu      sync.Mutex
}

func (s *cloudLogSink) Admit(level zerolog.Level, module string, line []byte) {
	var fields map[string]any
	_ = json.Unmarshal(line, &fields)
	s.mu.Lock()
	s.records = append(s.records, cloudLogRecord{module: module, level: level, fields: fields})
	s.mu.Unlock()
}

func (s *cloudLogSink) matching(module string) []cloudLogRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []cloudLogRecord
	for _, r := range s.records {
		if r.module == module {
			out = append(out, r)
		}
	}
	return out
}

func attachCloudLogSink(t *testing.T) *cloudLogSink {
	t.Helper()
	sink := &cloudLogSink{}
	detach := logger.AttachNativeSink(sink)
	require.NoError(t, logger.Init(logger.Logging{
		Env:   "prod",
		Level: "info",
		Native: logger.NativeLogging{
			Enabled: true,
			Level:   "info",
			TTLDays: 7,
		},
	}))
	t.Cleanup(func() {
		detach()
		_ = logger.Init(logger.Logging{Env: "prod", Level: "info"})
	})
	return sink
}

type stubIndexGroupRegistry struct {
	schema.Group
	list   func() ([]*commonv1.Group, error)
	groups []*commonv1.Group
}

func (g *stubIndexGroupRegistry) ListGroup(_ context.Context) ([]*commonv1.Group, error) {
	if g.list != nil {
		return g.list()
	}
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
		svc := NewIndexService(nil, nil)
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

		svc := NewIndexService(repo, nil)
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

func TestIndexServiceLiveMetadataSync(t *testing.T) {
	gomega.RegisterTestingT(t)
	metaSvc, err := service.NewService()
	require.NoError(t, err)
	indexSvc := NewIndexService(metaSvc, nil)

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

	deleted, _, err := metaSvc.GroupRegistry().DeleteGroup(ctx, "cloud-group")
	require.NoError(t, err)
	require.True(t, deleted)

	require.Eventually(t, func() bool {
		idx, readErr := ReadIndex(indexPath)
		return readErr == nil && len(idx.Groups) == 0
	}, 5*time.Second, 20*time.Millisecond)
}

func TestIndexServiceStartupRecovery(t *testing.T) {
	group := makeTestGroup("cloud", commonv1.Catalog_CATALOG_STREAM,
		&commonv1.LifecycleStage{Name: "cold", CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "bucket"}})
	for _, initial := range []string{"missing", "corrupt", "stale"} {
		t.Run(initial, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), DefaultCloudGroupsIndexFile)
			switch initial {
			case "corrupt":
				require.NoError(t, os.WriteFile(path, []byte("{broken"), 0o600))
			case "stale":
				require.NoError(t, WriteIndex(path, BuildIndex(nil, time.Now())))
			}
			svc := NewIndexService(&stubIndexRepo{groups: &stubIndexGroupRegistry{groups: []*commonv1.Group{group}}}, nil)
			svc.indexPath = path
			require.NoError(t, svc.PreRun(context.Background()))
			got, err := ReadIndex(path)
			require.NoError(t, err)
			require.Equal(t, ExtractCloudEntries(group), got.Groups)
		})
	}
}

func TestIndexServiceDefaultPath(t *testing.T) {
	root := t.TempDir()
	dataPath := filepath.Join(root, "initial", "property", "data")
	repo := &stubIndexRepo{groups: &stubIndexGroupRegistry{}}
	svc := NewIndexService(repo, func() string { return dataPath })
	require.NoError(t, svc.FlagSet().Parse(nil))
	dataPath = filepath.Join(root, "configured", "property", "data")
	require.NoError(t, svc.Validate())
	require.NoError(t, svc.PreRun(context.Background()))
	require.Equal(t, filepath.Join(root, "configured", "property", "cloud", DefaultCloudGroupsIndexFile), svc.indexPath)
	_, err := ReadIndex(svc.indexPath)
	require.NoError(t, err)
	override := filepath.Join(root, "override", "index.json")
	svc = NewIndexService(repo, func() string { return dataPath })
	require.NoError(t, svc.FlagSet().Parse([]string{"--cloud-groups-index-path=" + override}))
	require.NoError(t, svc.PreRun(context.Background()))
	require.Equal(t, override, svc.indexPath)
	_, err = ReadIndex(override)
	require.NoError(t, err)
}

func TestIndexServiceStartupSerializesWatchEvents(t *testing.T) {
	old := makeTestGroup("cloud", commonv1.Catalog_CATALOG_STREAM,
		&commonv1.LifecycleStage{Name: "cold", CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "old"}})
	updated := makeTestGroup("cloud", commonv1.Catalog_CATALOG_STREAM,
		&commonv1.LifecycleStage{Name: "cold", CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "new"}})
	for _, change := range []string{"create", "update", "delete"} {
		t.Run(change, func(t *testing.T) {
			snapshotTaken := make(chan struct{})
			releaseSnapshot := make(chan struct{})
			var initial []*commonv1.Group
			if change != "create" {
				initial = []*commonv1.Group{old}
			}
			repo := &stubIndexRepo{groups: &stubIndexGroupRegistry{list: func() ([]*commonv1.Group, error) {
				close(snapshotTaken)
				<-releaseSnapshot
				return initial, nil
			}}}
			svc := NewIndexService(repo, nil)
			svc.indexPath = filepath.Join(t.TempDir(), DefaultCloudGroupsIndexFile)
			startupDone := make(chan error, 1)
			go func() { startupDone <- svc.PreRun(context.Background()) }()
			<-snapshotTaken
			eventStarted := make(chan struct{})
			eventDone := make(chan struct{})
			go func() {
				close(eventStarted)
				md := schema.Metadata{TypeMeta: schema.TypeMeta{Kind: schema.KindGroup, Name: "cloud"}, Spec: updated}
				if change == "delete" {
					svc.OnDelete(md)
				} else {
					svc.OnAddOrUpdate(md)
				}
				close(eventDone)
			}()
			<-eventStarted
			select {
			case <-eventDone:
				t.Error("watch event published before startup snapshot was seeded")
			case <-time.After(100 * time.Millisecond):
			}
			close(releaseSnapshot)
			require.NoError(t, <-startupDone)
			<-eventDone
			got, err := ReadIndex(svc.indexPath)
			require.NoError(t, err)
			if change == "delete" {
				require.Empty(t, got.Groups)
			} else {
				require.Equal(t, ExtractCloudEntries(updated), got.Groups)
			}
		})
	}
}

func TestIndexServiceCruiseLogging(t *testing.T) {
	sink := attachCloudLogSink(t)

	group := makeTestGroup("sw_metric", commonv1.Catalog_CATALOG_MEASURE,
		&commonv1.LifecycleStage{Name: "cold", Close: true, CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "b-cold"}})
	repo := &stubIndexRepo{groups: &stubIndexGroupRegistry{groups: []*commonv1.Group{group}}}

	svc := NewIndexService(repo, nil)
	svc.indexPath = filepath.Join(t.TempDir(), DefaultCloudGroupsIndexFile)
	require.NoError(t, svc.PreRun(context.Background()))

	records := sink.matching("CLOUD.INDEX")
	require.Len(t, records, 1)
	require.Equal(t, zerolog.InfoLevel, records[0].level)
	require.NotEmpty(t, records[0].fields["op_id"])
	require.Equal(t, float64(1), records[0].fields["entries"])
	require.Contains(t, records[0].fields, "duration")

	// Rebuild failure emits Error under CLOUD.INDEX.
	failRepo := &stubIndexRepo{groups: &stubIndexGroupRegistry{list: func() ([]*commonv1.Group, error) {
		return nil, errors.New("registry unavailable")
	}}}
	failSvc := NewIndexService(failRepo, nil)
	failSvc.indexPath = filepath.Join(t.TempDir(), DefaultCloudGroupsIndexFile)
	require.Error(t, failSvc.PreRun(context.Background()))

	records = sink.matching("CLOUD.INDEX")
	require.Len(t, records, 2)
	require.Equal(t, zerolog.ErrorLevel, records[1].level)
	require.NotEmpty(t, records[1].fields["op_id"])
	require.Contains(t, records[1].fields, "duration")
	require.Contains(t, records[1].fields, "error")
}
