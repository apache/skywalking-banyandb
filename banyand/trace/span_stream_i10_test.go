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
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// TestSpanStreamDoesNotDecodeSpanIDsBeyondTheLease stores 500 highly compressible 4 KB span IDs (about 2 MB expanded) and reads
// them under a 256 KiB lease. The read fails, and it must fail before the expanded IDs are allocated.
func TestSpanStreamDoesNotDecodeSpanIDsBeyondTheLease(t *testing.T) {
	fixture := openSpanTestFixture(t)
	noon := spanTestNoon()
	prefix := strings.Repeat("A", 4000)
	spans := make([]SpanStreamFixtureSpan, 0, 500)
	for i := 0; i < 500; i++ {
		spans = append(spans, fixtureSpan("trace-I10", fmt.Sprintf("%s%04d", prefix, i), "b", "x", 1, noon))
	}
	require.NoError(t, fixture.AddPart(spans))
	lease := &spanTestLease{limit: 256 << 10}
	ctx := query.WithBudgetLease(context.Background(), lease)
	stream := openSpans(ctx, t, fixture, "trace-I10", dayRange(noon), nil)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := stream.Next(ctx)
	runtime.ReadMemStats(&after)
	require.Error(t, err)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20), "the expanded span IDs were allocated before the lease rejected them")
}
