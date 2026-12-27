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
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	"github.com/apache/skywalking-banyandb/banyand/cloud"
	"github.com/apache/skywalking-banyandb/pkg/logger"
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
		svc := &lifecycleService{orphanPolicyStr: "archive", orphanArchiveSubdir: "archive"}
		fs := svc.FlagSet()
		require.NoError(t, fs.Parse(args))
		return svc
	}

	t.Run("defaults_valid", func(t *testing.T) {
		svc := newSvc()
		require.True(t, svc.preUploadCompact)
		require.NoError(t, svc.Validate())
	})

	t.Run("rejects_directory_as_index_path", func(t *testing.T) {
		svc := newSvc("--cloud-groups-index-path=" + t.TempDir())
		require.ErrorContains(t, svc.Validate(), "cloud-groups-index-path must be a file path")
	})

	t.Run("rejects_file_as_scratch_dir", func(t *testing.T) {
		filePath := filepath.Join(t.TempDir(), "not-a-dir")
		require.NoError(t, os.WriteFile(filePath, []byte("x"), 0o600))
		svc := newSvc("--lifecycle-scratch-dir=" + filePath)
		require.ErrorContains(t, svc.Validate(), "lifecycle-scratch-dir must be a directory")
	})
}

func TestLoadCloudGroupsIndex(t *testing.T) {
	svc := &lifecycleService{l: logger.GetLogger("test")}
	require.Nil(t, svc.loadCloudGroupsIndex(context.Background()))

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
	idx := svc.loadCloudGroupsIndex(context.Background())
	require.NotNil(t, idx)
	require.Len(t, idx.Groups, 1)
	require.Equal(t, "sw_metric", idx.Groups[0].Name)
}
