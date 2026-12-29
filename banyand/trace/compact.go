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
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"

	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/fs"
)

// CompactParts merges multiple sealed trace part directories into one part under dstRoot,
// co-compacting any companion sidx secondary-index parts under the same dstPartID.
func CompactParts(ctx context.Context, fileSystem fs.FileSystem, partPaths []string, dstRoot string, dstPartID uint64) (outPath string, err error) {
	if len(partPaths) == 0 {
		return "", errNoPartToMerge
	}
	if len(partPaths) == 1 {
		return partPaths[0], nil
	}
	wrappers := make([]*partWrapper, 0, len(partPaths))
	defer func() {
		for _, pw := range wrappers {
			pw.decRef()
		}
	}()
	defer func() {
		if r := recover(); r != nil {
			outPath = ""
			err = fmt.Errorf("compact trace parts panicked: %v", r)
		}
	}()
	partIDs := make([]uint64, 0, len(partPaths))
	for _, p := range partPaths {
		id, parseErr := strconv.ParseUint(filepath.Base(p), 16, 64)
		if parseErr != nil {
			return "", fmt.Errorf("parse trace part id %q: %w", p, parseErr)
		}
		pw := newPartWrapper(nil, mustOpenFilePart(id, filepath.Dir(p), fileSystem))
		pw.p.partMetadata.ID = id
		wrappers = append(wrappers, pw)
		partIDs = append(partIDs, id)
	}
	tst := &tsTable{pm: protector.Nop{}}
	merged, dropped, mergeErr := tst.mergeParts( //nolint:contextcheck // mergeParts consumes ctx.Done() directly
		fileSystem, ctx.Done(), wrappers, dstPartID, dstRoot, nil, nil,
	)
	releaseDroppedTraceIDs(dropped)
	if mergeErr != nil {
		return "", mergeErr
	}
	merged.decRef()
	outPath = partPath(dstRoot, dstPartID)
	if sidxErr := compactCompanionSidxParts(ctx, fileSystem, partPaths, partIDs, dstRoot, dstPartID); sidxErr != nil {
		fileSystem.MustRMAll(outPath)
		return "", sidxErr
	}
	return outPath, nil
}

func compactCompanionSidxParts(
	ctx context.Context,
	fileSystem fs.FileSystem,
	partPaths []string,
	partIDs []uint64,
	dstRoot string,
	dstPartID uint64,
) error {
	names, err := companionSidxNames(partPaths)
	if err != nil {
		return err
	}
	if len(names) == 0 {
		return nil
	}

	var created []string
	for _, name := range names {
		srcSidxPaths, pathsErr := companionSidxPaths(partPaths, partIDs, name)
		if pathsErr != nil {
			removeSidxPartOutputs(fileSystem, created)
			return pathsErr
		}
		if len(srcSidxPaths) == 0 {
			continue
		}
		dstSidxRoot := filepath.Join(dstRoot, sidxDirName, name)
		outSidxPath, mergeErr := sidx.CompactParts(ctx, fileSystem, srcSidxPaths, dstSidxRoot, dstPartID)
		if mergeErr != nil {
			removeSidxPartOutputs(fileSystem, created)
			fileSystem.MustRMAll(sidxPartPath(dstRoot, name, dstPartID))
			return fmt.Errorf("compact trace sidx %q: %w", name, mergeErr)
		}
		created = append(created, outSidxPath)
	}
	return nil
}

func removeSidxPartOutputs(fileSystem fs.FileSystem, paths []string) {
	for _, p := range paths {
		fileSystem.MustRMAll(p)
	}
}

func companionSidxNames(partPaths []string) ([]string, error) {
	sidxNames := make(map[string]struct{})
	for _, p := range partPaths {
		sidxBase := filepath.Join(filepath.Dir(p), sidxDirName)
		entries, readErr := os.ReadDir(sidxBase)
		if readErr != nil {
			if os.IsNotExist(readErr) {
				continue
			}
			return nil, fmt.Errorf("read trace sidx dir %q: %w", sidxBase, readErr)
		}
		for _, e := range entries {
			if e.IsDir() {
				sidxNames[e.Name()] = struct{}{}
			}
		}
	}
	return slices.Sorted(maps.Keys(sidxNames)), nil
}

func companionSidxPaths(partPaths []string, partIDs []uint64, name string) ([]string, error) {
	srcSidxPaths := make([]string, 0, len(partPaths))
	for i, p := range partPaths {
		candidate := sidxPartPath(filepath.Dir(p), name, partIDs[i])
		info, statErr := os.Stat(candidate)
		if statErr != nil {
			if os.IsNotExist(statErr) {
				continue
			}
			return nil, fmt.Errorf("stat trace sidx part %q: %w", candidate, statErr)
		}
		if info.IsDir() {
			srcSidxPaths = append(srcSidxPaths, candidate)
		}
	}
	return srcSidxPaths, nil
}
