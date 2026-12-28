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
	"testing"

	"github.com/stretchr/testify/require"
)

// TestSpanStreamClearsSpanIDsBeforeRefundingTheBlock reads one block to its end, when the stream refunds the decode unit, and
// requires that the reused block no longer references the span-ID strings of the finished block.
func TestSpanStreamClearsSpanIDsBeforeRefundingTheBlock(t *testing.T) {
	fixture := openSpanTestFixture(t)
	noon := spanTestNoon()
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{
		fixtureSpan("trace-I7", "span-id-one", "b1", "x", 1, noon),
		fixtureSpan("trace-I7", "span-id-two", "b2", "x", 2, noon.Add(1)),
		fixtureSpan("trace-I7", "span-id-three", "b3", "x", 3, noon.Add(2)),
	}))
	ctx := context.Background()
	stream := openSpans(ctx, t, fixture, "trace-I7", dayRange(noon), nil)
	got := drainSpans(ctx, t, stream)
	require.Len(t, got.ids, 3)
	s, ok := stream.(*spanStream)
	require.True(t, ok)
	require.NotNil(t, s.decoded)
	for i, id := range s.decoded.spanIDs[:cap(s.decoded.spanIDs)] {
		require.Empty(t, id, "span ID slot %d of the finished block is still referenced", i)
	}
}
