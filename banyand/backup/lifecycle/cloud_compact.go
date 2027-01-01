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
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	"github.com/apache/skywalking-banyandb/banyand/measure"
	"github.com/apache/skywalking-banyandb/banyand/stream"
	"github.com/apache/skywalking-banyandb/banyand/trace"
	"github.com/apache/skywalking-banyandb/pkg/fs"
)

func compactShardParts(
	ctx context.Context,
	catalog commonv1.Catalog,
	partPaths []string,
	scratchDir string,
	enabled bool,
) ([]string, func(), error) {
	noop := func() {}
	if !enabled || len(partPaths) <= 1 {
		return partPaths, noop, nil
	}
	if scratchDir != "" {
		if err := os.MkdirAll(scratchDir, 0o700); err != nil {
			return nil, noop, fmt.Errorf("create compact scratch dir %q: %w", scratchDir, err)
		}
	}
	workDir, err := os.MkdirTemp(scratchDir, "banyandb-cloud-compact-*")
	if err != nil {
		return nil, noop, fmt.Errorf("create compact work dir: %w", err)
	}
	cleanup := func() { _ = os.RemoveAll(workDir) }

	dstID := nextCompactedPartID(partPaths)
	fileSystem := fs.NewLocalFileSystem()

	var mergedPath string
	switch catalog {
	case commonv1.Catalog_CATALOG_MEASURE:
		mergedPath, err = measure.CompactParts(ctx, fileSystem, partPaths, workDir, dstID)
	case commonv1.Catalog_CATALOG_STREAM:
		mergedPath, err = stream.CompactParts(ctx, fileSystem, partPaths, workDir, dstID)
	case commonv1.Catalog_CATALOG_TRACE:
		mergedPath, err = trace.CompactParts(ctx, fileSystem, partPaths, workDir, dstID)
	default:
		cleanup()
		return nil, noop, fmt.Errorf("unsupported catalog for pre-upload compaction: %s", catalog)
	}
	if err != nil {
		cleanup()
		return nil, noop, err
	}
	return []string{mergedPath}, cleanup, nil
}

func nextCompactedPartID(partPaths []string) uint64 {
	var maxID uint64
	for _, p := range partPaths {
		id, err := strconv.ParseUint(filepath.Base(p), 16, 64)
		if err == nil && id > maxID {
			maxID = id
		}
	}
	return maxID + 1
}
