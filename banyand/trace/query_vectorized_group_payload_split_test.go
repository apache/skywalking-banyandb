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

const splitPayloadTag = "splitPayloadTag"

// splitPayloadScanBatch writes one single-span trace per entry of tagSizes, each with a projected binary tag of that many
// incompressible bytes, and returns a span-excluded scan batch over them in the given order.
func splitPayloadScanBatch(t *testing.T, traceIDs []string, tagSizes []int, queryMemoryMiB int) (*scanBatch, queryOptions) {
	t.Helper()
	fixture := &traces{}
	for i, traceID := range traceIDs {
		payload := make([]byte, tagSizes[i])
		_, err := cryptorand.Read(payload)
		require.NoError(t, err)
		fixture.traceIDs = append(fixture.traceIDs, traceID)
		fixture.timestamps = append(fixture.timestamps, 1)
		fixture.spans = append(fixture.spans, []byte{byte('a' + i)})
		fixture.spanIDs = append(fixture.spanIDs, "span-"+traceID)
		fixture.tags = append(fixture.tags, []*tagValue{{tag: splitPayloadTag, valueType: pbv1.ValueTypeBinaryData, value: payload}})
	}
	tst, cleanup := newParityTSTable(t, fixture)
	t.Cleanup(cleanup)

	tr := newParityTrace()
	qo := queryOptions{
		TraceQueryOptions: model.TraceQueryOptions{
			TagProjection: &model.TagProjection{Names: []string{splitPayloadTag}},
			ExcludeSpan:   true,
		},
		schemaTagTypes: map[string]pbv1.ValueType{splitPayloadTag: pbv1.ValueTypeBinaryData},
		traceIDs:       traceIDs,
		QueryMemoryMiB: queryMemoryMiB,
	}
	buildCtx := context.Background()
	phase1Batch, phase1Err := tr.buildVectorizedPhase1TraceBatch(buildCtx, qo, nil, sidx.QueryRequest{}, false, 0)
	require.NoError(t, phase1Err)
	batch, batchErr := tr.buildVectorizedScanBatch(buildCtx, []*tsTable{tst}, qo, phase1Batch)
	require.NoError(t, batchErr)
	require.Len(t, batch.cursors, len(traceIDs), "each trace must be its own block")
	return batch, qo
}

// splitPayloadBytes is what a span-excluded trace result holds: its span IDs and its projected tag bytes.
func splitPayloadBytes(r *model.TraceResult) int {
	n := 0
	for _, spanID := range r.SpanIDs {
		n += len(spanID)
	}
	for _, tag := range r.Tags {
		for _, value := range tag.Values {
			n += len(value.GetBinaryData())
		}
	}
	return n
}

// TestTraceGroupLoaderKeepsExcludedSpanGroupsWithinBudget verifies the traceGroupLoader contract for span-excluded queries:
// a group is as many whole traces as the budget has room for, and at least one, so a query whose traces each fit the
// budget on their own must not fail, and a group of more than one trace never holds more than the query's threshold.
func TestTraceGroupLoaderKeepsExcludedSpanGroupsWithinBudget(t *testing.T) {
	t.Run("a small trace followed by a large one fits the lease one group each", func(t *testing.T) {
		// The small trace stays below the group limit (a quarter of the 600 KiB lease), so it must not pull the large trace
		// into its group: together they exceed the lease, while each fits it alone.
		traceIDs := []string{"split-trace-a-small", "split-trace-b-large"}
		batch, qo := splitPayloadScanBatch(t, traceIDs, []int{100 * 1024, 550 * 1024}, 0)
		lease := &groupTestLease{limit: 600 * 1024}
		ctx := query.WithBudgetLease(context.Background(), lease)
		result, err := newVectorizedTraceQueryResult(ctx, batch, qo, nil, nil, nil, nil)
		require.NoError(t, err, "each trace fits the lease on its own, so the query must not fail")
		var got []*model.TraceResult
		for next := result.Pull(); next != nil; next = result.Pull() {
			require.NoError(t, next.Error, "each trace fits the lease on its own, so the query must not fail")
			got = append(got, next)
		}
		result.Release()
		require.ElementsMatch(t, traceIDs, resultTraceIDs(got))
		require.Zero(t, lease.Used(), "every charge is refunded")
		require.LessOrEqual(t, lease.peak.Load(), lease.limit)
	})

	t.Run("a group of several traces stays within QueryMemoryMiB", func(t *testing.T) {
		// Two traces of 600 KiB each fit a 1 MiB threshold alone but not together, so they must not share a group.
		const queryMemoryMiB = 1
		traceIDs := []string{"split-trace-c-first", "split-trace-d-second"}
		batch, qo := splitPayloadScanBatch(t, traceIDs, []int{600 * 1024, 600 * 1024}, queryMemoryMiB)
		ctx := context.Background()
		loader := newTraceGroupLoader(batch, qo)
		defer loader.release(ctx)
		var got []*model.TraceResult
		for !loader.exhausted() {
			group, loadErr := loader.load(ctx)
			require.NoError(t, loadErr, "each trace fits the threshold on its own, so the query must not fail")
			if len(group) > 1 {
				held := 0
				for _, r := range group {
					held += splitPayloadBytes(r)
				}
				require.LessOrEqual(t, held, queryMemoryMiB*1024*1024,
					"a group of %d traces holds %d bytes, more than the %d MiB threshold", len(group), held, queryMemoryMiB)
			}
			got = append(got, group...)
		}
		require.ElementsMatch(t, traceIDs, resultTraceIDs(got))
	})
}
