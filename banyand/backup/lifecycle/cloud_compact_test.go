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

	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
)

func TestCompactShardParts_GuardsAndBypass(t *testing.T) {
	ctx := context.Background()
	p1 := filepath.Join(t.TempDir(), "0000000000000001")
	p2 := filepath.Join(t.TempDir(), "0000000000000002")

	t.Run("disabled_returns_original_parts", func(t *testing.T) {
		got, cleanup, err := compactShardParts(ctx, commonv1.Catalog_CATALOG_MEASURE, []string{p1, p2}, t.TempDir(), false)
		defer cleanup()
		require.NoError(t, err)
		require.Equal(t, []string{p1, p2}, got)
	})

	t.Run("single_part_is_noop", func(t *testing.T) {
		got, cleanup, err := compactShardParts(ctx, commonv1.Catalog_CATALOG_STREAM, []string{p1}, t.TempDir(), true)
		defer cleanup()
		require.NoError(t, err)
		require.Equal(t, []string{p1}, got)
	})

	t.Run("unsupported_catalog_errors_and_cleans_scratch", func(t *testing.T) {
		scratch := t.TempDir()
		_, cleanup, err := compactShardParts(ctx, commonv1.Catalog_CATALOG_PROPERTY, []string{p1, p2}, scratch, true)
		defer cleanup()
		require.ErrorContains(t, err, "unsupported catalog")
		entries, readErr := filepath.Glob(filepath.Join(scratch, "banyandb-cloud-compact-*"))
		require.NoError(t, readErr)
		require.Empty(t, entries)
	})

	t.Run("next_compacted_part_id", func(t *testing.T) {
		require.Equal(t, uint64(0x11), nextCompactedPartID([]string{
			"/tmp/000000000000000a",
			"/tmp/0000000000000010",
		}))
	})
}

func TestCompactShardParts_CorruptPartReturnsErrorAndCleansScratch(t *testing.T) {
	ctx := context.Background()
	catalogs := []struct {
		name    string
		catalog commonv1.Catalog
	}{
		{name: "measure", catalog: commonv1.Catalog_CATALOG_MEASURE},
		{name: "stream", catalog: commonv1.Catalog_CATALOG_STREAM},
		{name: "trace", catalog: commonv1.Catalog_CATALOG_TRACE},
	}

	for _, tc := range catalogs {
		t.Run(tc.name, func(t *testing.T) {
			shardDir := t.TempDir()
			p1 := filepath.Join(shardDir, "0000000000000001")
			p2 := filepath.Join(shardDir, "0000000000000002")
			require.NoError(t, os.MkdirAll(p1, 0o755))
			require.NoError(t, os.MkdirAll(p2, 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(p1, "metadata.json"), []byte("{truncated"), 0o600))

			scratch := t.TempDir()
			var (
				cleanup func()
				err     error
			)
			require.NotPanics(t, func() {
				_, cleanup, err = compactShardParts(ctx, tc.catalog, []string{p1, p2}, scratch, true)
			})
			defer cleanup()
			require.Error(t, err)

			entries, readErr := filepath.Glob(filepath.Join(scratch, "banyandb-cloud-compact-*"))
			require.NoError(t, readErr)
			require.Empty(t, entries, "scratch work dir must be removed on corrupt part failure")
		})
	}
}
