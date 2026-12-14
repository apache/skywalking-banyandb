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
	groups []*commonv1.Group
	calls  int
}

func (s *stubGroupLister) ListGroup(_ context.Context) ([]*commonv1.Group, error) {
	s.calls++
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
	require.Equal(t, []CloudGroupEntry{
		{Name: "alpha_trace", Catalog: "CATALOG_TRACE", CloudStage: "archive", Provider: "gcs", Target: "g-arch"},
		{Name: "sw_metric", Catalog: "CATALOG_MEASURE", CloudStage: "cold", Provider: "s3", Target: "b-cold", Prefix: "prod"},
		{Name: "sw_metric", Catalog: "CATALOG_MEASURE", CloudStage: "warm", Provider: "s3", Target: "b-warm"},
	}, idx.Groups)
}

func TestWriteAndReadIndex(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nested", DefaultCloudGroupsIndexFile)

	t.Run("atomic_round_trip_and_no_leftover_tmp", func(t *testing.T) {
		want := &CloudGroupsIndex{
			UpdatedAtNanos: 12345,
			Groups: []CloudGroupEntry{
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

	t.Run("empty_groups_serializes_non_null", func(t *testing.T) {
		emptyPath := filepath.Join(dir, "empty.json")
		original := &CloudGroupsIndex{UpdatedAtNanos: 1}
		require.NoError(t, WriteIndex(emptyPath, original))
		require.Nil(t, original.Groups)
		got, err := ReadIndex(emptyPath)
		require.NoError(t, err)
		require.NotNil(t, got.Groups)
		require.Empty(t, got.Groups)
	})

	t.Run("guard_clauses_and_corrupt_files", func(t *testing.T) {
		require.ErrorContains(t, WriteIndex("", &CloudGroupsIndex{}), "path is empty")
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
