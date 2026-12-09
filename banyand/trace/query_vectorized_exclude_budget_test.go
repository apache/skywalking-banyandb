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
	cryptorand "crypto/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// excludeBudgetPayload returns size incompressible bytes.
func excludeBudgetPayload(t *testing.T, size int) []byte {
	t.Helper()
	b := make([]byte, size)
	_, err := cryptorand.Read(b)
	require.NoError(t, err)
	return b
}

// TestMaterializeExcludeSpanEnforcesBudgetAfterDecode verifies the documented contract of the query memory threshold
// for span-excluded reads: a query that cannot be completed inside the threshold fails, and only the first block may
// exceed it. Two traces each hold 600 KiB of projected tag bytes, so together they exceed a 1 MiB budget although
// neither block exceeds it alone.
func TestMaterializeExcludeSpanEnforcesBudgetAfterDecode(t *testing.T) {
	const tagSize = 600 * 1024
	ts := &traces{
		traceIDs:   []string{"budget-trace-a", "budget-trace-b"},
		timestamps: []int64{1, 1},
		tags: [][]*tagValue{
			{{tag: "payloadTag", valueType: pbv1.ValueTypeBinaryData, value: excludeBudgetPayload(t, tagSize)}},
			{{tag: "payloadTag", valueType: pbv1.ValueTypeBinaryData, value: excludeBudgetPayload(t, tagSize)}},
		},
		spans:   [][]byte{[]byte("a"), []byte("b")},
		spanIDs: []string{"span-a", "span-b"},
	}
	tst, cleanup := newParityTSTable(t, ts)
	defer cleanup()

	tr := newParityTrace()
	ctx := context.Background()
	qo := queryOptions{
		TraceQueryOptions: model.TraceQueryOptions{
			TagProjection: &model.TagProjection{Names: []string{"payloadTag"}},
			ExcludeSpan:   true,
		},
		schemaTagTypes: map[string]pbv1.ValueType{"payloadTag": pbv1.ValueTypeBinaryData},
		traceIDs:       []string{"budget-trace-a", "budget-trace-b"},
		QueryMemoryMiB: 1,
	}

	phase1Batch, phase1Err := tr.buildVectorizedPhase1TraceBatch(ctx, qo, nil, sidx.QueryRequest{}, false, 0)
	require.NoError(t, phase1Err)
	sb, sbErr := tr.buildVectorizedScanBatch(ctx, []*tsTable{tst}, qo, phase1Batch)
	require.NoError(t, sbErr)
	require.NotNil(t, sb)
	require.Len(t, sb.cursors, 2, "each trace must be its own block")

	results, err := materializeVectorizedTraceResults(ctx, sb, qo)
	require.ErrorIs(t, err, errVectorizedTraceQueryMemoryBudgetExceeded,
		"span IDs and projected tags beyond the budget must fail the query, not only the first block may exceed it")
	require.Nil(t, results, "a budget-limited query must not return results")
	require.Nil(t, sb.cursors, "every cursor must be released")
}
