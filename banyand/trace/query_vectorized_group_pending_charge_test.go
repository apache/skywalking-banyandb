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
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// retainedLookaheadBytes is the payload of any decoded trace the loader keeps between loads for a later group.
func retainedLookaheadBytes(loader *traceGroupLoader) uint64 {
	pending := reflect.ValueOf(loader).Elem().FieldByName("pending")
	if !pending.IsValid() || pending.Kind() != reflect.Ptr || pending.IsNil() {
		return 0
	}
	size := pending.Elem().FieldByName("bytes")
	if !size.IsValid() {
		return 0
	}
	return size.Uint()
}

// TestTraceGroupLoaderChargesEveryRetainedExcludedTrace verifies that every span-excluded trace the loader keeps in memory
// is charged to the query lease: while the caller works on a group, the lease must account for the group and for any
// decoded trace the loader holds back for the next group.
func TestTraceGroupLoaderChargesEveryRetainedExcludedTrace(t *testing.T) {
	// The small trace fits the group limit (a quarter of the 600 KiB lease) and the large one does not join it.
	traceIDs := []string{"pending-trace-a-small", "pending-trace-b-large"}
	batch, qo := splitPayloadScanBatch(t, traceIDs, []int{100 * 1024, 550 * 1024}, 0)
	lease := &groupTestLease{limit: 600 * 1024}
	ctx := query.WithBudgetLease(context.Background(), lease)
	loader := newTraceGroupLoader(batch, qo)
	defer loader.release(ctx)

	var got []*model.TraceResult
	for !loader.exhausted() {
		group, loadErr := loader.load(ctx)
		require.NoError(t, loadErr, "each trace fits the lease on its own, so the query must not fail")
		var retained uint64
		for _, r := range group {
			retained += uint64(splitPayloadBytes(r))
		}
		retained += retainedLookaheadBytes(loader)
		require.GreaterOrEqual(t, lease.Used(), retained,
			"the lease must account for every decoded trace the loader holds: the group in hand and any trace kept for the next group")
		got = append(got, group...)
	}
	require.ElementsMatch(t, traceIDs, resultTraceIDs(got))
}
