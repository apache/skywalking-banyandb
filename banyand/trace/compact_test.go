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

package trace

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/fs"
)

func TestCompactParts(t *testing.T) {
	fileSystem := fs.NewLocalFileSystem()
	srcRoot := t.TempDir()
	dstRoot := t.TempDir()

	p1 := partPath(srcRoot, 1)
	mp1 := generateMemPart()
	mp1.mustInitFromTraces(tsTS1)
	wantCount := mp1.partMetadata.TotalCount
	mp1.mustFlush(fileSystem, p1)
	releaseMemPart(mp1)

	p2 := partPath(srcRoot, 2)
	mp2 := generateMemPart()
	mp2.mustInitFromTraces(tsTS2)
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

	t.Run("merges_companion_sidx_parts_under_dst_part_id", func(t *testing.T) {
		sidxSrcRoot := t.TempDir()
		sidxDstRoot := t.TempDir()

		cp1 := partPath(sidxSrcRoot, 1)
		cmp1 := generateMemPart()
		cmp1.mustInitFromTraces(tsTS1)
		cmp1.mustFlush(fileSystem, cp1)
		releaseMemPart(cmp1)

		cp2 := partPath(sidxSrcRoot, 2)
		cmp2 := generateMemPart()
		cmp2.mustInitFromTraces(tsTS2)
		cmp2.mustFlush(fileSystem, cp2)
		releaseMemPart(cmp2)

		latencyDir := filepath.Join(sidxSrcRoot, sidxDirName, "latency")
		opts, err := sidx.NewOptions(latencyDir, protector.Nop{})
		require.NoError(t, err)
		idx, err := sidx.NewSIDX(fileSystem, opts)
		require.NoError(t, err)

		sm1, err := idx.ConvertToMemPart([]sidx.WriteRequest{{SeriesID: 1, Key: 100, Data: []byte("trace-1")}}, 0, nil, nil)
		require.NoError(t, err)
		idx.IntroduceMemPart(1, sm1)
		sm2, err := idx.ConvertToMemPart([]sidx.WriteRequest{{SeriesID: 1, Key: 200, Data: []byte("trace-2")}}, 0, nil, nil)
		require.NoError(t, err)
		idx.IntroduceMemPart(2, sm2)

		fi, err := idx.Flush(nil, map[uint64]struct{}{1: {}, 2: {}})
		require.NoError(t, err)
		idx.IntroduceFlushed(fi)
		require.NoError(t, idx.Close())

		outPath, err := CompactParts(context.Background(), fileSystem, []string{cp1, cp2}, sidxDstRoot, 10)
		require.NoError(t, err)
		require.Equal(t, partPath(sidxDstRoot, 10), outPath)

		mergedSidxPath := sidxPartPath(sidxDstRoot, "latency", 10)
		sidxMeta, err := sidx.ParsePartMetadata(fileSystem, mergedSidxPath)
		require.NoError(t, err, "compacted trace part 10 must have a matching compacted sidx part")
		require.Equal(t, uint64(2), sidxMeta.TotalCount)

		t.Run("preserves_existing_sidx_on_destination_collision", func(t *testing.T) {
			existing := sidxPartPath(sidxDstRoot, "latency", 12)
			require.NoError(t, os.MkdirAll(existing, 0o755))
			sentinel := filepath.Join(existing, "sentinel")
			require.NoError(t, os.WriteFile(sentinel, []byte("keep"), 0o600))

			_, compactErr := CompactParts(t.Context(), fileSystem, []string{cp1, cp2}, sidxDstRoot, 12)
			require.Error(t, compactErr)
			require.NoDirExists(t, partPath(sidxDstRoot, 12))
			data, readErr := os.ReadFile(sentinel)
			require.NoError(t, readErr)
			require.Equal(t, "keep", string(data))
		})

		// Regression guard for F20: failing a second compaction into the same sidxDstRoot
		// must clean only the failed dstPartID outputs and keep part 10's sidx intact.
		badSrcRoot := t.TempDir()
		bp1 := partPath(badSrcRoot, 3)
		bmp1 := generateMemPart()
		bmp1.mustInitFromTraces(tsTS1)
		bmp1.mustFlush(fileSystem, bp1)
		releaseMemPart(bmp1)

		bp2 := partPath(badSrcRoot, 4)
		bmp2 := generateMemPart()
		bmp2.mustInitFromTraces(tsTS2)
		bmp2.mustFlush(fileSystem, bp2)
		releaseMemPart(bmp2)

		badSidxDir := sidxPartPath(badSrcRoot, "latency", 3)
		require.NoError(t, os.MkdirAll(badSidxDir, 0o755))

		_, err = CompactParts(context.Background(), fileSystem, []string{bp1, bp2}, sidxDstRoot, 11)
		require.Error(t, err)

		_, statErr := os.Stat(partPath(sidxDstRoot, 11))
		require.True(t, os.IsNotExist(statErr), "failed core part 11 must be removed")
		_, statErr = os.Stat(sidxPartPath(sidxDstRoot, "latency", 11))
		require.True(t, os.IsNotExist(statErr), "failed sidx part 11 must be removed")

		keptMeta, err := sidx.ParsePartMetadata(fileSystem, mergedSidxPath)
		require.NoError(t, err, "previously compacted sidx part 10 must remain intact")
		require.Equal(t, uint64(2), keptMeta.TotalCount)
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

	t.Run("single_part_noop", func(t *testing.T) {
		outPath, err := CompactParts(context.Background(), fileSystem, []string{p1}, dstRoot, 11)
		require.NoError(t, err)
		require.Equal(t, p1, outPath)
	})

	t.Run("guard_errors", func(t *testing.T) {
		_, err := CompactParts(context.Background(), fileSystem, nil, dstRoot, 12)
		require.ErrorIs(t, err, errNoPartToMerge)

		_, err = CompactParts(context.Background(), fileSystem, []string{p1, filepath.Join(srcRoot, "not-hex")}, dstRoot, 13)
		require.ErrorContains(t, err, "parse trace part id")
	})
}
