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

package sidx

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"

	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/fs"
)

// CompactParts merges one or more sealed sidx part directories into a single part
// under dstRoot with ID dstPartID. A single source part is still rewritten under
// dstPartID so its ID matches the compacted parent trace part.
func CompactParts(ctx context.Context, fileSystem fs.FileSystem, partPaths []string, dstRoot string, dstPartID uint64) (outPath string, err error) {
	if len(partPaths) == 0 {
		return "", errNoPartToMerge
	}
	wrappers := make([]*partWrapper, 0, len(partPaths))
	defer func() { //nolint:contextcheck // reference counting cleanup does not require context
		for _, pw := range wrappers {
			pw.release()
		}
	}()
	defer func() {
		if r := recover(); r != nil {
			outPath = ""
			err = fmt.Errorf("compact sidx parts panicked: %v", r)
		}
	}()
	for _, p := range partPaths {
		id, parseErr := strconv.ParseUint(filepath.Base(p), 16, 64)
		if parseErr != nil {
			return "", fmt.Errorf("parse sidx part id %q: %w", p, parseErr)
		}
		pw := newPartWrapper(nil, mustOpenPartReadOnly(id, p, fileSystem))
		wrappers = append(wrappers, pw)
	}
	fileSystem.MkdirIfNotExist(dstRoot, storage.DirPerm)
	s := &sidx{pm: protector.Nop{}}
	merged, mergeErr := s.mergeParts(fileSystem, ctx.Done(), wrappers, dstPartID, dstRoot, nil)
	if mergeErr != nil {
		return "", mergeErr
	}
	merged.release() //nolint:contextcheck // reference counting cleanup does not require context
	return partPath(dstRoot, dstPartID), nil
}
