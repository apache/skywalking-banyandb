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
	"crypto/rand"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// TestSpanStreamReservesTheWholeSpanIDDecodeBeforeAllocating stores 96 incompressible 5000-byte span IDs, 480000 bytes in all,
// and reads them under a 1 MiB lease. The compressed IDs, the decoder's copy and the string copies coexist, about 1.4 MiB, so
// the read must be rejected before the decoder and string copies, about 960000 bytes, are allocated.
func TestSpanStreamReservesTheWholeSpanIDDecodeBeforeAllocating(t *testing.T) {
	fixture := openSpanTestFixture(t)
	noon := spanTestNoon()
	spans := make([]SpanStreamFixtureSpan, 0, 96)
	for i := 0; i < 96; i++ {
		id := make([]byte, 5000)
		_, err := rand.Read(id)
		require.NoError(t, err)
		spans = append(spans, fixtureSpan("trace-I10b", string(id), "b", "x", 1, noon))
	}
	require.NoError(t, fixture.AddPart(spans))
	lease := &spanTestLease{limit: 1 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	stream := openSpans(ctx, t, fixture, "trace-I10b", dayRange(noon), nil)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := stream.Next(ctx)
	runtime.ReadMemStats(&after)
	require.Error(t, err, "the span IDs need more than the lease while they are decoded")
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(700<<10), "the decoded span IDs were allocated before the lease rejected them")
}
