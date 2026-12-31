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

package stream

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/fs"
)

func TestCompactParts(t *testing.T) {
	fileSystem := fs.NewLocalFileSystem()
	srcRoot := t.TempDir()
	dstRoot := t.TempDir()

	p1 := partPath(srcRoot, 1)
	mp1 := generateMemPart()
	mp1.mustInitFromElements(esTS1)
	wantCount := mp1.partMetadata.TotalCount
	mp1.mustFlush(fileSystem, p1)
	releaseMemPart(mp1)

	p2 := partPath(srcRoot, 2)
	mp2 := generateMemPart()
	mp2.mustInitFromElements(esTS2)
	wantCount += mp2.partMetadata.TotalCount
	mp2.mustFlush(fileSystem, p2)
	releaseMemPart(mp2)

	t.Run("merges_multiple_parts_into_one", func(t *testing.T) {
		outPath, err := CompactParts(context.Background(), fileSystem, []string{p1, p2}, dstRoot, 10)
		require.NoError(t, err)
		require.Equal(t, partPath(dstRoot, 10), outPath)

		merged := mustOpenFilePart(10, dstRoot, fileSystem)
		defer merged.close()
		require.Equal(t, wantCount, merged.partMetadata.TotalCount)
	})

	t.Run("single_part_noop", func(t *testing.T) {
		outPath, err := CompactParts(context.Background(), fileSystem, []string{p1}, dstRoot, 11)
		require.NoError(t, err)
		require.Equal(t, p1, outPath)
	})

	t.Run("guard_errors", func(t *testing.T) {
		_, err := CompactParts(context.Background(), fileSystem, nil, dstRoot, 12)
		require.ErrorIs(t, err, errNoPartToMerge)

		_, err = CompactParts(context.Background(), fileSystem, []string{p1, filepath.Join(srcRoot, "not-hex")}, dstRoot, 13)
		require.ErrorContains(t, err, "parse stream part id")
	})

	t.Run("corrupt_part_returns_error_without_panic", func(t *testing.T) {
		corruptRoot := t.TempDir()
		bad1 := partPath(corruptRoot, 1)
		bad2 := partPath(corruptRoot, 2)
		require.NoError(t, os.MkdirAll(bad1, 0o755))
		require.NoError(t, os.MkdirAll(bad2, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(bad1, metadataFilename), []byte("{truncated"), 0o600))

		require.NotPanics(t, func() {
			_, err := CompactParts(context.Background(), fileSystem, []string{bad1, bad2}, t.TempDir(), 20)
			require.Error(t, err)
		})
	})
}
