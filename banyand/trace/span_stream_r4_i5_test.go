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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// TestSpanStreamChargesRetainedRowArraysOfAnEarlierLargerBlock reads a trace stored as a one-span part, a part of 4000 tiny
// spans and another one-span part. The decoded block keeps the row arrays of the large block when the small one is decoded
// into it, so the lease must keep accounting for them: at least a span-ID header (16 bytes) and a body header (24 bytes) per
// retained row slot.
func TestSpanStreamChargesRetainedRowArraysOfAnEarlierLargerBlock(t *testing.T) {
	fixture := openSpanTestFixture(t)
	noon := spanTestNoon()
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{fixtureSpan("t-big", "first", "b", "x", 1, noon)}))
	big := make([]SpanStreamFixtureSpan, 0, 4000)
	for i := 0; i < 4000; i++ {
		big = append(big, fixtureSpan("t-big", fmt.Sprintf("s-%05d", i), "b", "x", int64(i), noon.Add(time.Second)))
	}
	require.NoError(t, fixture.AddPart(big))
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{fixtureSpan("t-big", "last", "b", "x", 2, noon.Add(2*time.Second))}))
	lease := &spanTestLease{limit: 64 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	stream := openSpans(ctx, t, fixture, "t-big", dayRange(noon), nil)
	s, ok := stream.(*spanStream)
	require.True(t, ok)
	for {
		event, err := stream.Next(ctx)
		require.NoError(t, err)
		if event.Kind == model.TraceSpanEventEndTrace {
			break
		}
		retained := uint64(cap(s.decoded.spanIDs))*16 + uint64(cap(s.decoded.spans))*24
		require.GreaterOrEqual(t, lease.Used(), retained,
			"the decoded block still holds %d bytes of row arrays but the lease holds %d", retained, lease.Used())
		event.Batch.Release()
	}
}
