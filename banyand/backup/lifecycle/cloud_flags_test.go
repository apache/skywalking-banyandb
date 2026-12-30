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
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/common"
	clusterv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/cluster/v1"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/cloud"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	metadataservice "github.com/apache/skywalking-banyandb/banyand/metadata/service"
	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/test"
)

func TestCloudOffloadFlagsWithCobra(t *testing.T) {
	cmd := NewCommand()

	indexPath := filepath.Join(t.TempDir(), cloud.DefaultCloudGroupsIndexFile)
	scratchDir := t.TempDir()

	require.NoError(t, cmd.ParseFlags([]string{
		"--cloud-groups-index-path=" + indexPath,
		"--lifecycle-pre-upload-compact=false",
		"--lifecycle-scratch-dir=" + scratchDir,
	}))

	gotIndex, err := cmd.Flags().GetString("cloud-groups-index-path")
	require.NoError(t, err)
	require.Equal(t, indexPath, gotIndex)

	gotCompact, err := cmd.Flags().GetBool("lifecycle-pre-upload-compact")
	require.NoError(t, err)
	require.False(t, gotCompact)

	gotScratch, err := cmd.Flags().GetString("lifecycle-scratch-dir")
	require.NoError(t, err)
	require.Equal(t, scratchDir, gotScratch)
}

func TestCloudOffloadFlagValidation(t *testing.T) {
	newSvc := func(args ...string) *lifecycleService {
		svc := &lifecycleService{}
		fs := svc.FlagSet()
		require.NoError(t, fs.Parse(args))
		return svc
	}

	t.Run("defaults_valid", func(t *testing.T) {
		svc := newSvc()
		require.True(t, svc.preUploadCompact)
		require.Equal(t, "/tmp", svc.propertyRoot)
		require.NoError(t, svc.validateCloudOffload())
		require.Equal(t, filepath.Join("/tmp", "property", "cloud", cloud.DefaultCloudGroupsIndexFile), svc.cloudGroupsIndexPath)
	})

	t.Run("default_index_path_follows_property_root_path", func(t *testing.T) {
		propRoot := t.TempDir()
		svc := newSvc("--property-root-path=" + propRoot)
		require.NoError(t, svc.validateCloudOffload())
		want := filepath.Join(propRoot, "property", "cloud", cloud.DefaultCloudGroupsIndexFile)
		require.Equal(t, want, svc.cloudGroupsIndexPath)
	})

	t.Run("explicit_index_path_overrides_property_root_path", func(t *testing.T) {
		propRoot := t.TempDir()
		override := filepath.Join(t.TempDir(), "custom-index.json")
		svc := newSvc("--property-root-path="+propRoot, "--cloud-groups-index-path="+override)
		require.NoError(t, svc.validateCloudOffload())
		require.Equal(t, override, svc.cloudGroupsIndexPath)
	})

	t.Run("rejects_directory_as_index_path", func(t *testing.T) {
		svc := newSvc("--cloud-groups-index-path=" + t.TempDir())
		require.ErrorContains(t, svc.validateCloudOffload(), "cloud-groups-index-path must be a file path")
	})

	t.Run("rejects_file_as_scratch_dir", func(t *testing.T) {
		filePath := filepath.Join(t.TempDir(), "not-a-dir")
		require.NoError(t, os.WriteFile(filePath, []byte("x"), 0o600))
		svc := newSvc("--lifecycle-scratch-dir=" + filePath)
		require.ErrorContains(t, svc.validateCloudOffload(), "lifecycle-scratch-dir must be a directory")
	})

	t.Run("validate_delegates_to_validateCloudOffload", func(t *testing.T) {
		svc := newSvc("--cloud-groups-index-path=" + t.TempDir())
		svc.orphanPolicyStr = "archive"
		svc.orphanArchiveSubdir = "archive"
		require.ErrorContains(t, svc.Validate(), "cloud-groups-index-path must be a file path")
	})
}

func TestLoadCloudGroupsIndex(t *testing.T) {
	svc := &lifecycleService{l: logger.GetLogger("test")}
	require.Nil(t, svc.loadCloudGroupsIndex(context.Background(), nil))

	indexPath := filepath.Join(t.TempDir(), cloud.DefaultCloudGroupsIndexFile)
	g := &commonv1.Group{
		Metadata: &commonv1.Metadata{Name: "sw_metric"},
		Catalog:  commonv1.Catalog_CATALOG_MEASURE,
		ResourceOpts: &commonv1.ResourceOpts{
			Stages: []*commonv1.LifecycleStage{
				{Name: "cold", Close: true, CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "bucket-1"}},
			},
		},
	}
	require.NoError(t, cloud.WriteIndex(indexPath, cloud.BuildIndex([]*commonv1.Group{g}, time.Unix(100, 0))))

	svc.cloudGroupsIndexPath = indexPath
	idx := svc.loadCloudGroupsIndex(context.Background(), []*commonv1.Group{g})
	require.NotNil(t, idx)
	require.Len(t, idx.Groups, 1)
	require.Equal(t, "sw_metric", idx.Groups[0].Name)

	t.Run("fallback_uses_cycle_snapshot_after_registry_changes", func(t *testing.T) {
		registry := &stubGroupRegistry{groups: []*commonv1.Group{g}}
		service := &lifecycleService{
			cloudGroupsIndexPath: filepath.Join(t.TempDir(), cloud.DefaultCloudGroupsIndexFile),
			metadata:             &stubLifecycleMetaRepo{groupReg: registry},
			l:                    logger.GetLogger("test"),
		}
		ctx := context.Background()
		_, snapshot, err := service.getGroupsToProcess(ctx, NewProgress("", service.l))
		require.NoError(t, err)
		registry.groups = nil
		got := service.loadCloudGroupsIndex(ctx, snapshot)
		entry, found := got.LookupStage("sw_metric", "cold")
		require.True(t, found)
		require.Equal(t, "bucket-1", entry.Target)
	})

	t.Run("loads_from_property_root_default", func(t *testing.T) {
		propRoot := t.TempDir()
		defaultIdxPath := filepath.Join(propRoot, "property", "cloud", cloud.DefaultCloudGroupsIndexFile)
		require.NoError(t, cloud.WriteIndex(defaultIdxPath, cloud.BuildIndex([]*commonv1.Group{g}, time.Unix(200, 0))))

		defaultSvc := &lifecycleService{l: logger.GetLogger("test"), orphanPolicyStr: "archive", orphanArchiveSubdir: "archive"}
		require.NoError(t, defaultSvc.FlagSet().Parse([]string{"--property-root-path=" + propRoot}))
		require.NoError(t, defaultSvc.Validate())

		got := defaultSvc.loadCloudGroupsIndex(context.Background(), []*commonv1.Group{g})
		require.NotNil(t, got)
		require.Len(t, got.Groups, 1)
		require.Equal(t, "sw_metric", got.Groups[0].Name)
	})

	t.Run("refreshes_stale_on_disk_index_in_memory_without_writing_disk", func(t *testing.T) {
		sink := attachLifecycleLogSink(t)
		stalePath := filepath.Join(t.TempDir(), cloud.DefaultCloudGroupsIndexFile)
		require.NoError(t, cloud.WriteIndex(stalePath, cloud.BuildIndex(nil, time.Unix(100, 0))))

		staleSvc := &lifecycleService{l: logger.GetLogger("test"), cloudGroupsIndexPath: stalePath}
		got := staleSvc.loadCloudGroupsIndex(context.Background(), []*commonv1.Group{g})
		require.NotNil(t, got)
		entry, ok := got.LookupStage("sw_metric", "cold")
		require.True(t, ok)
		require.Equal(t, "bucket-1", entry.Target)

		onDisk, err := cloud.ReadIndex(stalePath)
		require.NoError(t, err)
		require.Empty(t, onDisk.Groups, "stale refresh must stay in-memory and never overwrite IndexService file")

		records := sink.matching("CLOUD.INDEX")
		require.NotEmpty(t, records)
		require.Equal(t, zerolog.InfoLevel, records[len(records)-1].level)
	})
}

type lifecycleLogRecord struct {
	fields map[string]any
	module string
	level  zerolog.Level
}

type lifecycleLogSink struct {
	records []lifecycleLogRecord
	mu      sync.Mutex
}

func (s *lifecycleLogSink) Admit(level zerolog.Level, module string, line []byte) {
	var fields map[string]any
	_ = json.Unmarshal(line, &fields)
	s.mu.Lock()
	s.records = append(s.records, lifecycleLogRecord{module: module, level: level, fields: fields})
	s.mu.Unlock()
}

func (s *lifecycleLogSink) matching(module string) []lifecycleLogRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []lifecycleLogRecord
	for _, r := range s.records {
		if r.module == module {
			out = append(out, r)
		}
	}
	return out
}

func attachLifecycleLogSink(t *testing.T) *lifecycleLogSink {
	t.Helper()
	sink := &lifecycleLogSink{}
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

func TestLoadCloudGroupsIndex_CorruptOrUnreadableReturnsNilAndLogsError(t *testing.T) {
	sink := attachLifecycleLogSink(t)

	t.Run("corrupt_index_without_lister", func(t *testing.T) {
		badPath := filepath.Join(t.TempDir(), cloud.DefaultCloudGroupsIndexFile)
		require.NoError(t, os.WriteFile(badPath, []byte("{not-json"), 0o600))

		svc := &lifecycleService{l: logger.GetLogger("test"), cloudGroupsIndexPath: badPath}
		require.Nil(t, svc.loadCloudGroupsIndex(context.Background(), nil))

		records := sink.matching("CLOUD.INDEX")
		require.NotEmpty(t, records)
		last := records[len(records)-1]
		require.Equal(t, zerolog.ErrorLevel, last.level)
		require.NotEmpty(t, last.fields["op_id"])
	})

	t.Run("unwritable_parent_path", func(t *testing.T) {
		fileAsParent := filepath.Join(t.TempDir(), "not-a-dir")
		require.NoError(t, os.WriteFile(fileAsParent, []byte("x"), 0o600))

		svc := &lifecycleService{
			l:                    logger.GetLogger("test"),
			cloudGroupsIndexPath: filepath.Join(fileAsParent, cloud.DefaultCloudGroupsIndexFile),
		}
		require.Nil(t, svc.loadCloudGroupsIndex(context.Background(), nil))

		records := sink.matching("CLOUD.INDEX")
		require.NotEmpty(t, records)
		last := records[len(records)-1]
		require.Equal(t, zerolog.ErrorLevel, last.level)
	})
}

func TestProcessCloudGroup_SkipsWithoutCompletingAndWarns(t *testing.T) {
	sink := attachLifecycleLogSink(t)

	nodes := []*databasev1.Node{
		{Metadata: &commonv1.Metadata{Name: "data-hot-1"}, GrpcAddress: "127.0.0.1:17912", Labels: map[string]string{"type": "hot"}},
	}
	labels := map[string]string{"type": "hot"}

	newCloudGroup := func(name string, catalog commonv1.Catalog) *commonv1.Group {
		coldStage := stage(stageCold, "", 1, 30)
		coldStage.Close = true
		coldStage.CloudStorage = &commonv1.CloudStorage{Provider: "s3", Target: "archive-bucket"}
		return &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: name},
			Catalog:  catalog,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: dayInterval(1),
				Ttl:             dayInterval(7),
				Stages:          []*commonv1.LifecycleStage{coldStage},
			},
		}
	}

	cases := []struct {
		invoke  func(svc *lifecycleService, g *commonv1.Group, p *Progress)
		deleted func(p *Progress, name string) bool
		group   *commonv1.Group
		name    string
	}{
		{
			name:  "stream",
			group: newCloudGroup("sw_stream_cloud", commonv1.Catalog_CATALOG_STREAM),
			invoke: func(svc *lifecycleService, g *commonv1.Group, p *Progress) {
				svc.processStreamGroup(context.Background(), g, t.TempDir(), nodes, labels, p, cloud.BuildIndex([]*commonv1.Group{g}, time.Now()))
			},
			deleted: func(p *Progress, name string) bool { return p.IsStreamGroupDeleted(name) },
		},
		{
			name:  "measure",
			group: newCloudGroup("sw_measure_cloud", commonv1.Catalog_CATALOG_MEASURE),
			invoke: func(svc *lifecycleService, g *commonv1.Group, p *Progress) {
				svc.processMeasureGroup(context.Background(), g, t.TempDir(), nodes, labels, p, cloud.BuildIndex([]*commonv1.Group{g}, time.Now()))
			},
			deleted: func(p *Progress, name string) bool { return p.IsMeasureGroupDeleted(name) },
		},
		{
			name:  "trace",
			group: newCloudGroup("sw_trace_cloud", commonv1.Catalog_CATALOG_TRACE),
			invoke: func(svc *lifecycleService, g *commonv1.Group, p *Progress) {
				svc.processTraceGroup(context.Background(), g, t.TempDir(), nodes, labels, p, cloud.BuildIndex([]*commonv1.Group{g}, time.Now()))
			},
			deleted: func(p *Progress, name string) bool { return p.IsTraceGroupDeleted(name) },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			beforeLogs := len(sink.matching("LIFECYCLE"))
			svc := &lifecycleService{
				l:                logger.GetLogger("lifecycle"),
				gRPCAddr:         "127.0.0.1:17912",
				progressFilePath: filepath.Join(t.TempDir(), "progress.json"),
			}
			p := NewProgress(svc.progressFilePath, svc.l)

			tc.invoke(svc, tc.group, p)

			groupName := tc.group.Metadata.Name
			require.False(t, p.IsGroupCompleted(groupName), "cloud-skipped group must not be marked completed")
			require.True(t, p.IsGroupSkipped(groupName), "cloud-skipped group must be recorded as skipped")
			require.Empty(t, p.AllGroupsNotFullyCompleted([]*commonv1.Group{tc.group}), "skipped cloud group must not stall cycle completion")
			require.False(t, tc.deleted(p, groupName), "cloud-skipped group must not prune local segments")

			records := sink.matching("LIFECYCLE")[beforeLogs:]
			var warnCount int
			for _, r := range records {
				if r.level == zerolog.WarnLevel && r.fields["group"] == groupName && r.fields["stage"] == stageCold {
					warnCount++
				}
			}
			require.Equal(t, 1, warnCount, "expected one Warn log when skipping cloud stage in I-1")
		})
	}
}

func TestCloudGroupDoesNotBlockLaterCyclesOfOtherGroups(t *testing.T) {
	progressPath := filepath.Join(t.TempDir(), "progress.json")
	l := logger.GetLogger("test")
	nodes := []*databasev1.Node{
		{Metadata: &commonv1.Metadata{Name: "data-hot-1"}, GrpcAddress: "127.0.0.1:17912", Labels: map[string]string{"type": "hot"}},
	}
	labels := map[string]string{"type": "hot"}

	coldStage := stage(stageCold, "", 1, 30)
	coldStage.Close = true
	coldStage.CloudStorage = &commonv1.CloudStorage{Provider: "s3", Target: "archive-bucket"}
	cloudGroup := &commonv1.Group{
		Metadata: &commonv1.Metadata{Name: "sw_cloud"},
		Catalog:  commonv1.Catalog_CATALOG_STREAM,
		ResourceOpts: &commonv1.ResourceOpts{
			ShardNum:        1,
			SegmentInterval: dayInterval(1),
			Ttl:             dayInterval(7),
			Stages:          []*commonv1.LifecycleStage{coldStage},
		},
	}
	ordinaryGroup := &commonv1.Group{
		Metadata: &commonv1.Metadata{Name: "sw_ordinary"},
		Catalog:  commonv1.Catalog_CATALOG_STREAM,
		ResourceOpts: &commonv1.ResourceOpts{
			ShardNum:        1,
			SegmentInterval: dayInterval(1),
			Ttl:             dayInterval(7),
			Stages:          []*commonv1.LifecycleStage{stage(stageWarm, selectorWarm, 1, 14)},
		},
	}

	svc := &lifecycleService{
		l:                l,
		gRPCAddr:         "127.0.0.1:17912",
		progressFilePath: progressPath,
	}

	// Cycle 1: ordinary group completes and cloud group skips.
	p1 := LoadProgress(progressPath, l)
	p1.MarkGroupCompleted(ordinaryGroup.Metadata.Name)
	svc.processStreamGroup(context.Background(), cloudGroup, t.TempDir(), nodes, labels, p1, cloud.BuildIndex([]*commonv1.Group{cloudGroup}, time.Now()))
	p1.Save(progressPath, l)

	allGroups := []*commonv1.Group{ordinaryGroup, cloudGroup}
	require.Empty(t, p1.AllGroupsNotFullyCompleted(allGroups), "cloud skip must not block progress cleanup")
	p1.Remove(progressPath, l)
	_, statErr := os.Stat(progressPath)
	require.True(t, os.IsNotExist(statErr), "progress.json must be removed after cycle completes")

	// Cycle 2: fresh progress evaluates ordinaryGroup again instead of skipping it forever.
	p2 := LoadProgress(progressPath, l)
	require.False(t, p2.IsGroupCompleted(ordinaryGroup.Metadata.Name))
	require.False(t, p2.IsGroupSkipped(cloudGroup.Metadata.Name))
}

func TestProcessGroup_TerminalCloudStageHandlesNilConfig(t *testing.T) {
	nodes := []*databasev1.Node{
		{Metadata: &commonv1.Metadata{Name: "data-cold-1"}, GrpcAddress: "127.0.0.1:37912", Labels: map[string]string{"type": "cold"}},
	}
	labels := map[string]string{"type": "cold"}

	makeGroup := func(name string, catalog commonv1.Catalog) *commonv1.Group {
		coldStage := stage(stageCold, selectorCold, 1, 30)
		coldStage.Close = true
		coldStage.CloudStorage = &commonv1.CloudStorage{Provider: "s3", Target: "archive-bucket"}
		return &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: name},
			Catalog:  catalog,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: dayInterval(1),
				Ttl:             dayInterval(7),
				Stages:          []*commonv1.LifecycleStage{stage(stageWarm, selectorWarm, 1, 14), coldStage},
			},
		}
	}

	svc := &lifecycleService{
		l:                logger.GetLogger("test"),
		gRPCAddr:         "127.0.0.1:37912",
		progressFilePath: filepath.Join(t.TempDir(), "progress.json"),
	}
	p := NewProgress(svc.progressFilePath, svc.l)

	streamG := makeGroup("sw_stream_cold", commonv1.Catalog_CATALOG_STREAM)
	measureG := makeGroup("sw_measure_cold", commonv1.Catalog_CATALOG_MEASURE)
	traceG := makeGroup("sw_trace_cold", commonv1.Catalog_CATALOG_TRACE)

	require.NotPanics(t, func() {
		svc.processStreamGroup(context.Background(), streamG, t.TempDir(), nodes, labels, p, nil)
		svc.processMeasureGroup(context.Background(), measureG, t.TempDir(), nodes, labels, p, nil)
		svc.processTraceGroup(context.Background(), traceG, t.TempDir(), nodes, labels, p, nil)
	})
	require.True(t, p.IsGroupCompleted(streamG.Metadata.Name))
	require.True(t, p.IsGroupCompleted(measureG.Metadata.Name))
	require.True(t, p.IsGroupCompleted(traceG.Metadata.Name))
}

type stubGroupRegistry struct {
	schema.Group
	groups []*commonv1.Group
}

func (r *stubGroupRegistry) ListGroup(_ context.Context) ([]*commonv1.Group, error) {
	return r.groups, nil
}

type stubNodeRegistry struct {
	schema.Node
	nodes []*databasev1.Node
}

func (r *stubNodeRegistry) ListNode(_ context.Context, _ databasev1.Role) ([]*databasev1.Node, error) {
	return r.nodes, nil
}

type stubLifecycleMetaRepo struct {
	metadata.Repo
	groupReg schema.Group
	nodeReg  schema.Node
}

func (m *stubLifecycleMetaRepo) GroupRegistry() schema.Group {
	return m.groupReg
}

func (m *stubLifecycleMetaRepo) NodeRegistry() schema.Node {
	return m.nodeReg
}

func TestGetGroupsToProcess_SkipsCompletedAndSkippedAcrossReload(t *testing.T) {
	progressPath := filepath.Join(t.TempDir(), "progress.json")
	l := logger.GetLogger("test")

	ordinary := &commonv1.Group{
		Metadata:     &commonv1.Metadata{Name: "sw_ordinary"},
		Catalog:      commonv1.Catalog_CATALOG_STREAM,
		ResourceOpts: &commonv1.ResourceOpts{Stages: []*commonv1.LifecycleStage{stage(stageWarm, selectorWarm, 1, 14)}},
	}
	completed := &commonv1.Group{
		Metadata:     &commonv1.Metadata{Name: "sw_done"},
		Catalog:      commonv1.Catalog_CATALOG_MEASURE,
		ResourceOpts: &commonv1.ResourceOpts{Stages: []*commonv1.LifecycleStage{stage(stageWarm, selectorWarm, 1, 14)}},
	}
	cloudSkipped := &commonv1.Group{
		Metadata:     &commonv1.Metadata{Name: "sw_cloud"},
		Catalog:      commonv1.Catalog_CATALOG_TRACE,
		ResourceOpts: &commonv1.ResourceOpts{Stages: []*commonv1.LifecycleStage{stage(stageCold, "", 1, 30)}},
	}

	svc := &lifecycleService{
		l:                l,
		progressFilePath: progressPath,
		metadata: &stubLifecycleMetaRepo{
			groupReg: &stubGroupRegistry{groups: []*commonv1.Group{ordinary, completed, cloudSkipped}},
		},
	}

	p := NewProgress(progressPath, l)
	p.MarkGroupCompleted(completed.Metadata.Name)
	p.MarkGroupSkipped(cloudSkipped.Metadata.Name)
	p.Save(progressPath, l)

	reloaded := LoadProgress(progressPath, l)
	require.True(t, reloaded.IsGroupCompleted(completed.Metadata.Name))
	require.True(t, reloaded.IsGroupSkipped(cloudSkipped.Metadata.Name))

	got, allGot, err := svc.getGroupsToProcess(context.Background(), reloaded)
	require.NoError(t, err)
	require.Equal(t, []string{ordinary.Metadata.Name}, getGroupNames(got))
	require.Len(t, allGot, 3)

	reloaded.Remove(progressPath, l)
	fresh := LoadProgress(progressPath, l)
	gotAfterRemove, _, err := svc.getGroupsToProcess(context.Background(), fresh)
	require.NoError(t, err)
	require.Equal(t, []string{ordinary.Metadata.Name, completed.Metadata.Name, cloudSkipped.Metadata.Name}, getGroupNames(gotAfterRemove))
}

func TestCloudGroupsIndex_EndToEndWithMetadataAndIndexService(t *testing.T) {
	gomega.RegisterFailHandler(func(message string, _ ...int) { t.Fatalf("%s", message) })

	ctx := context.Background()
	metaSvc, err := metadataservice.NewService()
	require.NoError(t, err)
	indexSvc := cloud.NewIndexService(metaSvc, nil)

	metaPath, metaCleanup, err := test.NewSpace()
	require.NoError(t, err)
	defer metaCleanup()
	ports, err := test.AllocateFreePorts(1)
	require.NoError(t, err)

	indexPath := filepath.Join(t.TempDir(), cloud.DefaultCloudGroupsIndexFile)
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

	coldStage := stage(stageCold, "", 1, 30)
	coldStage.Close = true
	coldStage.CloudStorage = &commonv1.CloudStorage{Provider: "s3", Target: "live-bucket", Prefix: "prod"}
	_, err = metaSvc.GroupRegistry().CreateGroup(ctx, &commonv1.Group{
		Metadata: &commonv1.Metadata{Name: "sw_cloud_live"},
		Catalog:  commonv1.Catalog_CATALOG_STREAM,
		ResourceOpts: &commonv1.ResourceOpts{
			ShardNum:        1,
			SegmentInterval: dayInterval(1),
			Ttl:             dayInterval(7),
			Stages:          []*commonv1.LifecycleStage{coldStage},
		},
	})
	require.NoError(t, err)

	_, err = metaSvc.GroupRegistry().CreateGroup(ctx, &commonv1.Group{
		Metadata: &commonv1.Metadata{Name: "sw_physical_live"},
		Catalog:  commonv1.Catalog_CATALOG_STREAM,
		ResourceOpts: &commonv1.ResourceOpts{
			ShardNum:        1,
			SegmentInterval: dayInterval(1),
			Ttl:             dayInterval(7),
			Stages:          []*commonv1.LifecycleStage{stage(stageWarm, selectorWarm, 1, 14)},
		},
	})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		idx, readErr := cloud.ReadIndex(indexPath)
		if readErr != nil {
			return false
		}
		_, ok := idx.LookupStage("sw_cloud_live", stageCold)
		return ok && len(idx.Groups) == 1
	}, 10*time.Second, 25*time.Millisecond, "IndexService must write cloud_groups_index.json for cloud group")

	svc := &lifecycleService{
		l:                    logger.GetLogger("lifecycle"),
		metadata:             metaSvc,
		cloudGroupsIndexPath: indexPath,
		gRPCAddr:             "127.0.0.1:17912",
		progressFilePath:     filepath.Join(t.TempDir(), "progress.json"),
	}
	p := NewProgress(svc.progressFilePath, svc.l)

	groups, allGroups, err := svc.getGroupsToProcess(ctx, p)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"sw_cloud_live", "sw_physical_live"}, getGroupNames(groups))

	cloudIdx := svc.loadCloudGroupsIndex(ctx, allGroups)
	require.NotNil(t, cloudIdx)
	entry, ok := cloudIdx.LookupStage("sw_cloud_live", stageCold)
	require.True(t, ok)
	require.Equal(t, "live-bucket", entry.Target)
	_, ok = cloudIdx.LookupStage("sw_physical_live", stageWarm)
	require.False(t, ok)

	nodes := []*databasev1.Node{
		{Metadata: &commonv1.Metadata{Name: "data-hot-1"}, GrpcAddress: "127.0.0.1:17912", Labels: map[string]string{"type": "hot"}},
	}
	labels := map[string]string{"type": "hot"}

	for _, g := range groups {
		if g.Metadata.Name == "sw_cloud_live" {
			svc.processStreamGroup(ctx, g, t.TempDir(), nodes, labels, p, cloudIdx)
		}
	}
	require.True(t, p.IsGroupSkipped("sw_cloud_live"))
	require.False(t, p.IsGroupCompleted("sw_cloud_live"))
}

func TestBuildMigrationReport_SkippedCloudGroupIsCleanCycle(t *testing.T) {
	l := logger.GetLogger("test")
	svc := &lifecycleService{l: l}

	t.Run("mixed_ordinary_and_skipped_cloud_group", func(t *testing.T) {
		p := NewProgress("", l)
		p.SetGroupsToProcess([]string{"sw_ordinary", "sw_cloud"})
		p.MarkGroupCompleted("sw_ordinary")
		p.MarkGroupSkipped("sw_cloud")

		report := svc.buildMigrationReport(p)
		summary := report["summary"].(map[string]interface{})
		ms := summary["migration_status"].(map[string]interface{})

		require.Equal(t, 1, ms["total_groups"])
		require.Equal(t, 1, ms["completed_groups"])
		require.Equal(t, 1, ms["skipped_groups"])
		require.InDelta(t, 100.0, ms["completion_rate"], 1e-9)
	})

	t.Run("all_skipped_cloud_groups", func(t *testing.T) {
		p := NewProgress("", l)
		p.SetGroupsToProcess([]string{"sw_cloud"})
		p.MarkGroupSkipped("sw_cloud")

		report := svc.buildMigrationReport(p)
		summary := report["summary"].(map[string]interface{})
		ms := summary["migration_status"].(map[string]interface{})

		require.Equal(t, 0, ms["total_groups"])
		require.Equal(t, 0, ms["completed_groups"])
		require.Equal(t, 1, ms["skipped_groups"])
		require.InDelta(t, 0.0, ms["completion_rate"], 1e-9)
	})
}

type f30FakeLifecycleServer struct {
	databasev1.UnimplementedSnapshotServiceServer
	streamv1.UnimplementedStreamServiceServer
	clusterv1.UnimplementedServiceServer
	snapshotName      string
	snapshotCalls     atomic.Int32
	streamDeleteCalls atomic.Int32
	traceDeleteCalls  atomic.Int32
}

func (s *f30FakeLifecycleServer) Snapshot(_ context.Context, _ *databasev1.SnapshotRequest) (*databasev1.SnapshotResponse, error) {
	s.snapshotCalls.Add(1)
	return &databasev1.SnapshotResponse{
		Snapshots: []*databasev1.Snapshot{
			{Name: s.snapshotName, Catalog: commonv1.Catalog_CATALOG_STREAM},
			{Name: s.snapshotName, Catalog: commonv1.Catalog_CATALOG_TRACE},
		},
	}, nil
}

func (s *f30FakeLifecycleServer) DeleteExpiredSegments(_ context.Context, _ *streamv1.DeleteExpiredSegmentsRequest) (*streamv1.DeleteExpiredSegmentsResponse, error) {
	s.streamDeleteCalls.Add(1)
	return &streamv1.DeleteExpiredSegmentsResponse{}, nil
}

func (s *f30FakeLifecycleServer) HealthCheck(_ context.Context, _ *clusterv1.HealthCheckRequest) (*clusterv1.HealthCheckResponse, error) {
	return &clusterv1.HealthCheckResponse{}, nil
}

type f30FakeTraceServer struct {
	tracev1.UnimplementedTraceServiceServer
	parent *f30FakeLifecycleServer
}

func (s *f30FakeTraceServer) DeleteExpiredSegments(_ context.Context, _ *tracev1.DeleteExpiredSegmentsRequest) (*tracev1.DeleteExpiredSegmentsResponse, error) {
	s.parent.traceDeleteCalls.Add(1)
	return &tracev1.DeleteExpiredSegmentsResponse{}, nil
}

func startF30FakeServer(t *testing.T, snapshotName string) (*f30FakeLifecycleServer, string) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpclib.NewServer()
	fake := &f30FakeLifecycleServer{snapshotName: snapshotName}
	databasev1.RegisterSnapshotServiceServer(srv, fake)
	streamv1.RegisterStreamServiceServer(srv, fake)
	tracev1.RegisterTraceServiceServer(srv, &f30FakeTraceServer{parent: fake})
	clusterv1.RegisterServiceServer(srv, fake)
	grpc_health_v1.RegisterHealthServer(srv, health.NewServer())
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})
	return fake, lis.Addr().String()
}

func TestCloudSkip_DoesNotStrandSamplingAttemptsAcrossCycles(t *testing.T) {
	prevLabels := common.FlagNodeLabels
	common.FlagNodeLabels = []string{"type=warm"}
	t.Cleanup(func() { common.FlagNodeLabels = prevLabels })

	newFixture := func(t *testing.T) (
		svc *lifecycleService, fake *f30FakeLifecycleServer, oldTraceSnap string,
		pinnedPhysicalTrace *commonv1.Group, liveCloudTrace *commonv1.Group,
	) {
		t.Helper()
		fake, addr := startF30FakeServer(t, "snap-fresh")
		root := t.TempDir()
		streamRoot := filepath.Join(root, "stream-root")
		traceRoot := filepath.Join(root, "trace-root")
		require.NoError(t, os.MkdirAll(filepath.Join(streamRoot, "stream", "snapshots", "snap-fresh", "sw_stream"), 0o755))
		require.NoError(t, os.MkdirAll(filepath.Join(traceRoot, "trace", "snapshots", "snap-fresh", "sw_trace"), 0o755))

		oldTraceSnap = filepath.Join(traceRoot, "trace", "snapshots", "snap-pinned")
		require.NoError(t, os.MkdirAll(filepath.Join(oldTraceSnap, "sw_trace"), 0o755))

		streamGroup := &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: "sw_stream"},
			Catalog:  commonv1.Catalog_CATALOG_STREAM,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: dayInterval(1),
				Ttl:             dayInterval(7),
				Stages: []*commonv1.LifecycleStage{
					stage(stageWarm, selectorWarm, 1, 14),
					stage(stageCold, selectorCold, 1, 30),
				},
			},
		}
		pinnedPhysicalTrace = &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: "sw_trace"},
			Catalog:  commonv1.Catalog_CATALOG_TRACE,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: dayInterval(1),
				Ttl:             dayInterval(7),
				Stages: []*commonv1.LifecycleStage{
					stage(stageWarm, selectorWarm, 1, 14),
					stage(stageCold, selectorCold, 1, 30),
				},
			},
		}
		cloudCold := stage(stageCold, selectorCold, 1, 30)
		cloudCold.Close = true
		cloudCold.CloudStorage = &commonv1.CloudStorage{Provider: "s3", Target: "b-cold"}
		liveCloudTrace = &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: "sw_trace"},
			Catalog:  commonv1.Catalog_CATALOG_TRACE,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: dayInterval(1),
				Ttl:             dayInterval(7),
				Stages: []*commonv1.LifecycleStage{
					stage(stageWarm, selectorWarm, 1, 14),
					cloudCold,
				},
			},
		}

		indexPath := filepath.Join(root, cloud.DefaultCloudGroupsIndexFile)
		require.NoError(t, cloud.WriteIndex(indexPath, cloud.BuildIndex([]*commonv1.Group{liveCloudTrace}, time.Now())))

		nodes := []*databasev1.Node{
			{Metadata: &commonv1.Metadata{Name: "data-warm-1"}, GrpcAddress: addr, Labels: map[string]string{"type": "warm"}},
			{Metadata: &commonv1.Metadata{Name: "data-cold-1"}, GrpcAddress: addr, Labels: map[string]string{"type": "cold"}},
		}
		svc = &lifecycleService{
			l:                    logger.GetLogger("test"),
			gRPCAddr:             addr,
			insecure:             true,
			streamRoot:           streamRoot,
			traceRoot:            traceRoot,
			progressFilePath:     filepath.Join(root, "progress.json"),
			reportDir:            filepath.Join(root, "reports"),
			cloudGroupsIndexPath: indexPath,
			clusterStateMgr:      &clusterStateManager{},
			omr:                  observability.BypassRegistry,
			metadata: &stubLifecycleMetaRepo{
				groupReg: &stubGroupRegistry{groups: []*commonv1.Group{streamGroup, liveCloudTrace}},
				nodeReg:  &stubNodeRegistry{nodes: nodes},
			},
		}
		return svc, fake, oldTraceSnap, pinnedPhysicalTrace, liveCloudTrace
	}

	t.Run("pinned_physical_attempt_completes_against_pinned_schema_and_unblocks_next_cycle", func(t *testing.T) {
		svc, fake, oldTraceSnap, pinnedPhysicalTrace, _ := newFixture(t)
		artifactRoot := svc.progressFilePath + ".sampling"
		artifactDir := filepath.Join(artifactRoot, "sw_trace")
		require.NoError(t, makeSamplingDirectory(artifactDir))
		encoded, err := proto.Marshal(pinnedPhysicalTrace)
		require.NoError(t, err)
		require.NoError(t, saveSamplingMode(filepath.Join(artifactDir, "mode.json"), samplingModeRecord{
			Snapshot:    oldTraceSnap,
			GroupConfig: encoded,
			Sampled:     true,
		}))

		// Cycle 1: finishes pinned physical trace migration despite live cloud_groups_index.json,
		// removes .sampling/sw_trace and progress.json.
		require.NoError(t, svc.action(context.Background()))
		require.Equal(t, int32(1), fake.traceDeleteCalls.Load(), "pinned physical trace attempt must finish")
		_, statErr := os.Stat(artifactDir)
		require.True(t, os.IsNotExist(statErr), "pinned sampling artifact must be cleaned up")

		// Cycle 2: fresh snapshots run; ordinary stream group migrates while live cloud trace skips cleanly.
		require.NoError(t, svc.action(context.Background()))
		require.Equal(t, int32(1), fake.snapshotCalls.Load(), "cycle 2 must take fresh stream+trace snapshots")
		require.Equal(t, int32(1), fake.streamDeleteCalls.Load(), "ordinary stream group must migrate on cycle 2")
		require.Equal(t, int32(1), fake.traceDeleteCalls.Load(), "cloud trace group must skip deletion on cycle 2")
	})

	t.Run("mode_only_unpinned_sampling_artifact_is_cleaned_on_cloud_skip", func(t *testing.T) {
		svc, fake, oldTraceSnap, _, _ := newFixture(t)
		artifactRoot := svc.progressFilePath + ".sampling"
		selected, err := selectSamplingMode(artifactRoot, "sw_trace", oldTraceSnap, false, true)
		require.NoError(t, err)
		require.True(t, selected)

		// Cycle 1: unpinned group sees live cloud stage, removes mode-only .sampling/sw_trace, and skips.
		require.NoError(t, svc.action(context.Background()))
		require.Equal(t, int32(0), fake.traceDeleteCalls.Load())
		_, statErr := os.Stat(filepath.Join(artifactRoot, "sw_trace"))
		require.True(t, os.IsNotExist(statErr), "mode-only sampling artifact must be removed on cloud skip")

		// Cycle 2: fresh snapshots run and stream group migrates.
		require.NoError(t, svc.action(context.Background()))
		require.Equal(t, int32(1), fake.snapshotCalls.Load())
		require.Equal(t, int32(1), fake.streamDeleteCalls.Load())
	})

	t.Run("prepared_sampling_artifact_targeting_cloud_refuses_clean_cycle", func(t *testing.T) {
		svc, _, oldTraceSnap, _, liveCloudTrace := newFixture(t)
		artifactRoot := svc.progressFilePath + ".sampling"
		selected, err := selectSamplingMode(artifactRoot, "sw_trace", oldTraceSnap, false, true)
		require.NoError(t, err)
		require.True(t, selected)

		encoded, err := proto.Marshal(liveCloudTrace)
		require.NoError(t, err)
		manifest := samplingManifest{
			Version:     samplingArtifactVersion,
			Snapshot:    oldTraceSnap,
			Group:       "sw_trace",
			GroupConfig: encoded,
		}
		require.NoError(t, sealSamplingManifest(&manifest))
		pubDir := filepath.Join(artifactRoot, "sw_trace", "published")
		require.NoError(t, os.MkdirAll(pubDir, 0o700))
		require.NoError(t, atomicSamplingJSON(filepath.Join(pubDir, "manifest.json"), &manifest))
		require.NoError(t, registerPreparedSampling(artifactRoot, &preparedTraceMigration{directory: pubDir, manifest: manifest}))

		err = svc.action(context.Background())
		require.ErrorContains(t, err, "not fully completed")
		_, statErr := os.Stat(filepath.Join(pubDir, "manifest.json"))
		require.NoError(t, statErr, "prepared manifest must not be silently deleted")
	})
}
