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
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// TestTraceGroupLoaderSizesExcludedSpanGroupsByPayload verifies that a span-excluded query loads its traces in groups
// sized by what a group actually holds (span IDs and projected tags), as traceGroupLoader documents: a group is as many
// whole traces as the budget has room for, at least one. Each trace has a 1-byte span body and 256 KiB of projected tag
// bytes; the lease has room for two traces at once but not three, so the query must succeed one trace per group.
func TestTraceGroupLoaderSizesExcludedSpanGroupsByPayload(t *testing.T) {
	const tagSize = 256 * 1024
	traceIDs := []string{"group-trace-a", "group-trace-b", "group-trace-c"}
	ts := &traces{
		traceIDs:   traceIDs,
		timestamps: []int64{1, 1, 1},
		spans:      [][]byte{[]byte("a"), []byte("b"), []byte("c")},
		spanIDs:    []string{"span-a", "span-b", "span-c"},
	}
	for range traceIDs {
		payload := make([]byte, tagSize)
		_, err := cryptorand.Read(payload)
		require.NoError(t, err)
		ts.tags = append(ts.tags, []*tagValue{{tag: "groupPayloadTag", valueType: pbv1.ValueTypeBinaryData, value: payload}})
	}
	tst, cleanup := newParityTSTable(t, ts)
	defer cleanup()

	tr := newParityTrace()
	qo := queryOptions{
		TraceQueryOptions: model.TraceQueryOptions{
			TagProjection: &model.TagProjection{Names: []string{"groupPayloadTag"}},
			ExcludeSpan:   true,
		},
		schemaTagTypes: map[string]pbv1.ValueType{"groupPayloadTag": pbv1.ValueTypeBinaryData},
		traceIDs:       traceIDs,
	}
	buildCtx := context.Background()
	phase1Batch, phase1Err := tr.buildVectorizedPhase1TraceBatch(buildCtx, qo, nil, sidx.QueryRequest{}, false, 0)
	require.NoError(t, phase1Err)
	batch, batchErr := tr.buildVectorizedScanBatch(buildCtx, []*tsTable{tst}, qo, phase1Batch)
	require.NoError(t, batchErr)
	require.Len(t, batch.cursors, 3, "each trace must be its own block")

	// Room for two traces of projected tags at once, not three. A group may use a quarter of the free lease, which is
	// less than one trace, so every group holds exactly one trace and the query fits the lease.
	lease := &groupTestLease{limit: 600 * 1024}
	ctx := query.WithBudgetLease(context.Background(), lease)
	result, err := newVectorizedTraceQueryResult(ctx, batch, qo, nil, nil, nil, nil)
	require.NoError(t, err, "each trace fits the lease on its own, so the query must not fail")
	var got []*model.TraceResult
	for next := result.Pull(); next != nil; next = result.Pull() {
		require.NoError(t, next.Error)
		got = append(got, next)
	}
	result.Release()
	require.ElementsMatch(t, traceIDs, resultTraceIDs(got))
	for _, r := range got {
		require.Len(t, r.SpanIDs, 1)
		require.Len(t, r.Spans, 1)
		require.Nil(t, r.Spans[0])
	}
	require.Zero(t, lease.Used(), "every charge is refunded")
	require.LessOrEqual(t, lease.peak.Load(), lease.limit)
}
