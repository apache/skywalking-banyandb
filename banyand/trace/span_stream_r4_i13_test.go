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
	"bytes"
	"context"
	"testing"

	klauspost "github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

// TestSpanStreamUndeclaredPrimaryFrameOverLimitIsResourceExhausted decompresses a primary frame that declares no content size and
// expands to 1 MiB under a 64 KiB lease. The failure is a query budget failure and must keep the identity of one, so that it
// is reported as resource exhausted rather than as an internal error.
func TestSpanStreamUndeclaredPrimaryFrameOverLimitIsResourceExhausted(t *testing.T) {
	var frame bytes.Buffer
	enc, err := klauspost.NewWriter(&frame)
	require.NoError(t, err)
	chunk := bytes.Repeat([]byte{'A'}, 512<<10)
	_, err = enc.Write(chunk)
	require.NoError(t, err)
	require.NoError(t, enc.Flush())
	_, err = enc.Write(chunk)
	require.NoError(t, err)
	require.NoError(t, enc.Close())

	lease := &spanTestLease{limit: 64 << 10}
	ctx := query.WithBudgetLease(context.Background(), lease)
	budget := &primaryBlockBudget{ctx: ctx}
	pi := &partIter{compressedPrimaryBuf: frame.Bytes()}
	_, err = budget.decompress(pi)
	require.Error(t, err)
	require.ErrorIs(t, err, vectorized.ErrMemoryBudgetExceeded)
}
