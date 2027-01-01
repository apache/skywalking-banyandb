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
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
)

type stubGroupLister struct {
	err    error
	onList func()
	groups []*commonv1.Group
	calls  int
}

func (s *stubGroupLister) ListGroup(_ context.Context) ([]*commonv1.Group, error) {
	s.calls++
	if s.onList != nil {
		s.onList()
	}
	if s.err != nil {
		return nil, s.err
	}
	return s.groups, nil
}

func makeTestGroup(name string, catalog commonv1.Catalog, stages ...*commonv1.LifecycleStage) *commonv1.Group {
	return &commonv1.Group{
		Metadata:     &commonv1.Metadata{Name: name},
		Catalog:      catalog,
		ResourceOpts: &commonv1.ResourceOpts{Stages: stages},
	}
}

func TestBuildIndex(t *testing.T) {
	now := time.Unix(1741764000, 0)
	localOnly := makeTestGroup("local_stream", commonv1.Catalog_CATALOG_STREAM, &commonv1.LifecycleStage{Name: "warm"})
	multiStage := makeTestGroup("sw_metric", commonv1.Catalog_CATALOG_MEASURE,
		&commonv1.LifecycleStage{Name: "warm", CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "b-warm"}},
		&commonv1.LifecycleStage{Name: "cold", CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "b-cold", Prefix: "prod"}},
	)
	traceCloud := makeTestGroup("alpha_trace", commonv1.Catalog_CATALOG_TRACE,
		&commonv1.LifecycleStage{Name: "archive", CloudStorage: &commonv1.CloudStorage{Provider: "gcs", Target: "g-arch"}},
	)

	idx := BuildIndex([]*commonv1.Group{nil, {}, localOnly, multiStage, traceCloud}, now)
	require.Equal(t, now.UnixNano(), idx.UpdatedAtNanos)
	require.Equal(t, []GroupEntry{
		{Name: "alpha_trace", Catalog: "CATALOG_TRACE", CloudStage: "archive", Provider: "gcs", Target: "g-arch"},
		{Name: "sw_metric", Catalog: "CATALOG_MEASURE", CloudStage: "cold", Provider: "s3", Target: "b-cold", Prefix: "prod"},
		{Name: "sw_metric", Catalog: "CATALOG_MEASURE", CloudStage: "warm", Provider: "s3", Target: "b-warm"},
	}, idx.Groups)
}

func TestWriteAndReadIndex(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nested", DefaultCloudGroupsIndexFile)

	t.Run("atomic_round_trip_and_no_leftover_tmp", func(t *testing.T) {
		want := &GroupsIndex{
			UpdatedAtNanos: 12345,
			Groups: []GroupEntry{
				{Name: "sw_metric", Catalog: "CATALOG_MEASURE", CloudStage: "cold", Provider: "s3", Target: "banyandb-cold", Prefix: "prod"},
			},
		}
		require.NoError(t, WriteIndex(path, want))
		got, err := ReadIndex(path)
		require.NoError(t, err)
		require.Equal(t, want, got)
		fileInfo, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o600), fileInfo.Mode().Perm())
		dirInfo, err := os.Stat(filepath.Dir(path))
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o700), dirInfo.Mode().Perm())

		entries, err := os.ReadDir(filepath.Dir(path))
		require.NoError(t, err)
		require.Len(t, entries, 1)
		require.Equal(t, DefaultCloudGroupsIndexFile, entries[0].Name())
	})

	t.Run("lookup_after_reading_unsorted_entries", func(t *testing.T) {
		unsortedPath := filepath.Join(dir, "unsorted.json")
		entries := []GroupEntry{
			{Name: "sw_trace", CloudStage: "cold", Target: "trace"},
			{Name: "sw_metric", CloudStage: "cold", Target: "metric"},
			{Name: "sw_metric", CloudStage: "archive", Target: "archive"},
		}
		require.NoError(t, WriteIndex(unsortedPath, &GroupsIndex{Groups: entries}))
		idx, err := ReadIndex(unsortedPath)
		require.NoError(t, err)
		for _, want := range entries {
			got, found := idx.LookupStage(want.Name, want.CloudStage)
			require.True(t, found)
			require.Equal(t, want, got)
		}
	})

	t.Run("empty_groups_serializes_non_null", func(t *testing.T) {
		emptyPath := filepath.Join(dir, "empty.json")
		original := &GroupsIndex{UpdatedAtNanos: 1}
		require.NoError(t, WriteIndex(emptyPath, original))
		require.Nil(t, original.Groups)
		got, err := ReadIndex(emptyPath)
		require.NoError(t, err)
		require.NotNil(t, got.Groups)
		require.Empty(t, got.Groups)
	})

	t.Run("guard_clauses_and_corrupt_files", func(t *testing.T) {
		require.ErrorContains(t, WriteIndex("", &GroupsIndex{}), "path is empty")
		require.ErrorContains(t, WriteIndex(path, nil), "index is nil")
		_, err := ReadIndex("")
		require.ErrorContains(t, err, "path is empty")

		badJSON := filepath.Join(dir, "bad.json")
		require.NoError(t, os.WriteFile(badJSON, []byte("{broken"), 0o600))
		_, err = ReadIndex(badJSON)
		require.ErrorContains(t, err, "parse cloud groups index")

		missingGroups := filepath.Join(dir, "missing_groups.json")
		require.NoError(t, os.WriteFile(missingGroups, []byte(`{"updated_at_nanos":1}`), 0o600))
		_, err = ReadIndex(missingGroups)
		require.ErrorContains(t, err, "missing groups field")
	})
}

func TestRebuildIndexErrors(t *testing.T) {
	path := filepath.Join(t.TempDir(), DefaultCloudGroupsIndexFile)
	_, err := RebuildIndex(context.Background(), path, nil)
	require.ErrorContains(t, err, "group lister is nil")
	_, err = RebuildIndex(context.Background(), path, &stubGroupLister{err: errors.New("registry down")})
	require.ErrorContains(t, err, "registry down")
}

func TestLoadOrRebuildIndex(t *testing.T) {
	ctx := context.Background()
	cloudGroup := makeTestGroup("sw_metric", commonv1.Catalog_CATALOG_MEASURE,
		&commonv1.LifecycleStage{Name: "cold", CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "b-cold"}},
	)

	t.Run("valid_file_skips_lister", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), DefaultCloudGroupsIndexFile)
		require.NoError(t, WriteIndex(path, BuildIndex([]*commonv1.Group{cloudGroup}, time.Unix(100, 0))))

		lister := &stubGroupLister{groups: []*commonv1.Group{cloudGroup}}
		idx, rebuilt, err := LoadOrRebuildIndex(ctx, path, lister)
		require.NoError(t, err)
		require.False(t, rebuilt)
		require.Zero(t, lister.calls)
		require.Len(t, idx.Groups, 1)
		require.Equal(t, "sw_metric", idx.Groups[0].Name)
	})

	t.Run("missing_file_builds_in_memory_without_writing_disk", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), DefaultCloudGroupsIndexFile)
		lister := &stubGroupLister{groups: []*commonv1.Group{cloudGroup}}

		idx, rebuilt, err := LoadOrRebuildIndex(ctx, path, lister)
		require.NoError(t, err)
		require.True(t, rebuilt)
		require.Equal(t, 1, lister.calls)
		require.Len(t, idx.Groups, 1)

		_, statErr := os.Stat(path)
		require.True(t, os.IsNotExist(statErr), "LoadOrRebuildIndex must not write the shared index file")
	})

	t.Run("corrupt_file_builds_in_memory_without_overwriting_disk", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), DefaultCloudGroupsIndexFile)
		require.NoError(t, os.WriteFile(path, []byte("{corrupt"), 0o600))
		lister := &stubGroupLister{groups: []*commonv1.Group{cloudGroup}}

		idx, rebuilt, err := LoadOrRebuildIndex(ctx, path, lister)
		require.NoError(t, err)
		require.True(t, rebuilt)
		require.Equal(t, 1, lister.calls)
		require.Len(t, idx.Groups, 1)

		raw, readErr := os.ReadFile(path)
		require.NoError(t, readErr)
		require.Equal(t, "{corrupt", string(raw), "LoadOrRebuildIndex must leave disk writes to IndexService")
	})

	t.Run("keeps_newer_index_written_by_owner_during_fallback", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), DefaultCloudGroupsIndexFile)
		groupA := makeTestGroup("group_a", commonv1.Catalog_CATALOG_MEASURE,
			&commonv1.LifecycleStage{Name: "cold", CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "bucket"}},
		)
		groupB := makeTestGroup("group_b", commonv1.Catalog_CATALOG_MEASURE,
			&commonv1.LifecycleStage{Name: "cold", CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "bucket"}},
		)
		lister := &stubGroupLister{
			groups: []*commonv1.Group{groupA},
			onList: func() {
				// Simulate IndexService writing a newer [group_a, group_b] snapshot
				// while the lifecycle agent is running its fallback listing.
				require.NoError(t, WriteIndex(path, BuildIndex([]*commonv1.Group{groupA, groupB}, time.Unix(200, 0))))
			},
		}

		idx, rebuilt, err := LoadOrRebuildIndex(ctx, path, lister)
		require.NoError(t, err)
		require.True(t, rebuilt)
		require.Len(t, idx.Groups, 1)

		onDisk, err := ReadIndex(path)
		require.NoError(t, err)
		require.Len(t, onDisk.Groups, 2, "agent fallback must not overwrite owner's newer index")
		require.Equal(t, "group_a", onDisk.Groups[0].Name)
		require.Equal(t, "group_b", onDisk.Groups[1].Name)
	})

	t.Run("empty_path_and_rebuild_error", func(t *testing.T) {
		_, _, err := LoadOrRebuildIndex(ctx, "", &stubGroupLister{})
		require.ErrorContains(t, err, "path is empty")

		path := filepath.Join(t.TempDir(), DefaultCloudGroupsIndexFile)
		_, _, err = LoadOrRebuildIndex(ctx, path, &stubGroupLister{err: errors.New("registry down")})
		require.ErrorContains(t, err, "load cloud groups index")
		require.ErrorContains(t, err, "registry down")
	})
}

func TestGroupsIndexLookupStageAndMatchesGroups(t *testing.T) {
	var nilIdx *GroupsIndex
	_, ok := nilIdx.LookupStage("sw_metric", "cold")
	require.False(t, ok)
	require.False(t, nilIdx.MatchesGroups(nil))

	cloudGroup := makeTestGroup("sw_metric", commonv1.Catalog_CATALOG_MEASURE,
		&commonv1.LifecycleStage{Name: "warm"},
		&commonv1.LifecycleStage{Name: "cold", CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "b-cold", Prefix: "prod"}},
	)
	localGroup := makeTestGroup("sw_local", commonv1.Catalog_CATALOG_STREAM,
		&commonv1.LifecycleStage{Name: "warm"},
	)

	idx := BuildIndex([]*commonv1.Group{cloudGroup, localGroup}, time.Unix(100, 0))

	entry, ok := idx.LookupStage("sw_metric", "cold")
	require.True(t, ok)
	require.Equal(t, GroupEntry{
		Name:       "sw_metric",
		Catalog:    commonv1.Catalog_CATALOG_MEASURE.String(),
		CloudStage: "cold",
		Provider:   "s3",
		Target:     "b-cold",
		Prefix:     "prod",
	}, entry)

	_, ok = idx.LookupStage("sw_metric", "warm")
	require.False(t, ok)
	_, ok = idx.LookupStage("sw_local", "warm")
	require.False(t, ok)
	_, ok = idx.LookupStage("", "cold")
	require.False(t, ok)

	require.True(t, idx.MatchesGroups([]*commonv1.Group{localGroup, cloudGroup}))

	extraCloud := makeTestGroup("sw_trace", commonv1.Catalog_CATALOG_TRACE,
		&commonv1.LifecycleStage{Name: "cold", CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "b-trace"}},
	)
	require.False(t, idx.MatchesGroups([]*commonv1.Group{cloudGroup, extraCloud}))
	require.False(t, idx.MatchesGroups([]*commonv1.Group{localGroup}))
}
