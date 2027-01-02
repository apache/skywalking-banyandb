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
	"runtime"
	"runtime/debug"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// Once a stream has given its charges back, the iterator it returns to the pool keeps neither its budget nor its buffers.
func TestSpanStreamCloseLeavesNoBudgetInThePooledIterator(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: fixture.boundary.Add(time.Hour)}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)

	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	for it := tstIterPool.Get(); it != nil; it = tstIterPool.Get() {
		tstIterPool.Discard(it)
	}
	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)
	stream, err := fixture.tr.QuerySpans(ctx, model.TraceSpanQueryOptions{TraceID: "big", TimeRange: &timeRange, Tags: []string{"strTag"}})
	require.NoError(t, err)
	defer stream.Close()
	for {
		event, nextErr := stream.Next(ctx)
		require.NoError(t, nextErr)
		if event.Kind == model.TraceSpanEventEndTrace {
			break
		}
		event.Batch.Release()
	}
	stream.Close()
	require.Zero(t, lease.Used())

	pooled := tstIterPool.Get()
	if pooled == nil {
		return
	}
	defer tstIterPool.Put(pooled)
	for _, pi := range pooled.piPool[:cap(pooled.piPool)] {
		if pi == nil {
			continue
		}
		require.Nil(t, pi.budget, "the pooled iterator still reaches the budget, with its context and lease")
		require.Zero(t, cap(pi.compressedPrimaryBuf)+cap(pi.primaryBuf), "the pooled iterator keeps buffers whose charge was given back")
	}
}
