// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	pkgbytes "github.com/apache/skywalking-banyandb/pkg/bytes"
	"github.com/apache/skywalking-banyandb/pkg/compress/zstd"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

// A primary block is reserved by the size its frame declares, so nothing beyond that frame is decompressed.
func TestQualificationDecompressesOnlyTheReservedFrame(t *testing.T) {
	open := qualificationView(t, func(at time.Time) *partWrapper {
		columns := make([]*tagValue, 40)
		for i := range columns {
			columns[i] = &tagValue{tag: fmt.Sprintf("tag-%02d", i), valueType: pbv1.ValueTypeStr, value: []byte("v")}
		}
		data := &traces{}
		appendSpan(data, "big", "span-0", at, columns...)
		wrapper := viewOf(data)
		require.Len(t, wrapper.p.primaryBlockMetadata, 1)
		stored := wrapper.p.primaryBlockMetadata[0]
		compressed := make([]byte, stored.size)
		_, err := wrapper.p.primary.Read(int64(stored.offset), compressed)
		require.NoError(t, err)
		_, declared, err := zstd.FrameContentSize(compressed)
		require.NoError(t, err)
		require.True(t, declared, "the first frame declares its size")
		compressed = append(compressed, zstd.Compress(nil, make([]byte, 32<<20), 1)...)
		wrapper.p.primary = &pkgbytes.Buffer{Buf: compressed}
		wrapper.p.primaryBlockMetadata[0].offset, wrapper.p.primaryBlockMetadata[0].size = 0, uint64(len(compressed))
		return wrapper
	})
	lease := &countingLease{limit: 1 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := open(ctx)
	defer release()
	next := qualification(t, source, nil, []string{"strTag"})
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, _, pullErr := next(ctx)
	runtime.ReadMemStats(&after)
	t.Logf("the pull ended with %v", pullErr)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(8<<20), "more was decompressed than the lease of 1 MiB holds")
}
