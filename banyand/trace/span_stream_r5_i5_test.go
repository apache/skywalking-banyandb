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

// TestSpanStreamKeepsRetainedRowArraysChargedAfterTheLastBlock reads a trace stored as a part of 4000 tiny spans and then a
// one-span part. The decoded block keeps the row arrays of the large block until the stream is closed, so the lease must still
// account for at least a span-ID header (16 bytes) and a body header (24 bytes) per retained row slot when the end of the trace
// has been delivered.
func TestSpanStreamKeepsRetainedRowArraysChargedAfterTheLastBlock(t *testing.T) {
	fixture := openSpanTestFixture(t)
	noon := spanTestNoon()
	big := make([]SpanStreamFixtureSpan, 0, 4000)
	for i := 0; i < 4000; i++ {
		big = append(big, fixtureSpan("t-end", fmt.Sprintf("s-%05d", i), "b", "x", int64(i), noon))
	}
	require.NoError(t, fixture.AddPart(big))
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{fixtureSpan("t-end", "last", "b", "x", 2, noon.Add(time.Second))}))
	lease := &spanTestLease{limit: 64 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	stream := openSpans(ctx, t, fixture, "t-end", dayRange(noon), nil)
	s, ok := stream.(*spanStream)
	require.True(t, ok)
	for {
		event, err := stream.Next(ctx)
		require.NoError(t, err)
		if event.Kind == model.TraceSpanEventEndTrace {
			break
		}
		event.Batch.Release()
	}
	require.NotNil(t, s.decoded)
	retained := uint64(cap(s.decoded.spanIDs))*16 + uint64(cap(s.decoded.spans))*24
	require.GreaterOrEqual(t, lease.Used(), retained,
		"after the end of the trace the decoded block still holds %d bytes of row arrays but the lease holds %d", retained, lease.Used())
}
