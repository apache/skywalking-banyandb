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

package measure

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"

	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/fs"
)

// CompactParts merges multiple sealed measure part directories into one part under dstRoot.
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
			err = fmt.Errorf("compact measure parts panicked: %v", r)
		}
	}()
	for _, p := range partPaths {
		id, parseErr := strconv.ParseUint(filepath.Base(p), 16, 64)
		if parseErr != nil {
			return "", fmt.Errorf("parse measure part id %q: %w", p, parseErr)
		}
		pw := newPartWrapper(nil, mustOpenFilePart(id, filepath.Dir(p), fileSystem))
		pw.p.partMetadata.ID = id
		wrappers = append(wrappers, pw)
	}
	tst := &tsTable{pm: protector.Nop{}}
	merged, mergeErr := tst.mergeParts(fileSystem, ctx.Done(), wrappers, dstPartID, dstRoot)
	if mergeErr != nil {
		return "", mergeErr
	}
	merged.decRef()
	return partPath(dstRoot, dstPartID), nil
}
