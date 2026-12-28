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

// TestSpanStreamKeepsRetainedPrimaryBuffersChargedAcrossParts reads a trace stored in a part with large primary blocks and then
// in a small part. The walk hands the buffers of the first part on to the second one, so they stay allocated while the second
// primary block is read, and the lease must still account for them.
func TestSpanStreamKeepsRetainedPrimaryBuffersChargedAcrossParts(t *testing.T) {
	fixture := openSpanTestFixture(t)
	noon := spanTestNoon()
	spans := make([]SpanStreamFixtureSpan, 0, 20000)
	for i := 0; i < 20000; i++ {
		id := fmt.Sprintf("t-%05d", i)
		spans = append(spans, fixtureSpan(id, "s"+id, "b", "x", int64(i), noon))
	}
	require.NoError(t, fixture.AddPart(spans))
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{fixtureSpan("t-10000", "second", "b", "x", 1, noon.Add(time.Second))}))
	lease := &spanTestLease{limit: 64 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	stream := openSpans(ctx, t, fixture, "t-10000", dayRange(noon), nil)
	s, ok := stream.(*spanStream)
	require.True(t, ok)
	batches := 0
	for {
		event, err := stream.Next(ctx)
		require.NoError(t, err)
		if event.Kind == model.TraceSpanEventEndTrace {
			break
		}
		event.Batch.Release()
		batches++
		var retained uint64
		for _, pi := range s.tstIter.piPool {
			retained += uint64(cap(pi.primaryBuf) + cap(pi.compressedPrimaryBuf))
		}
		require.GreaterOrEqual(t, lease.Used(), retained/2,
			"batch %d: %d bytes of primary buffers are still allocated but the lease holds %d", batches, retained, lease.Used())
	}
	require.Equal(t, 2, batches)
}
