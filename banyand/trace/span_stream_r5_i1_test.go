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
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// TestSpanStreamSharesDecodeAllowanceBetweenSpanIDAndDictionaryTag stores one span with a compressible 400 KiB span ID and a
// compressible 400 KiB dictionary string tag and reads it with the bodies excluded under a 1 MiB lease. Each value alone fits,
// together with the string copy of the ID they need about 1.2 MiB, so the read fails, and it must fail before the block
// expands past the lease.
func TestSpanStreamSharesDecodeAllowanceBetweenSpanIDAndDictionaryTag(t *testing.T) {
	fixture := openSpanTestFixture(t)
	noon := spanTestNoon()
	big := strings.Repeat("A", 400<<10)
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{fixtureSpan("trace-idtag", big, "b", big, 1, noon)}))
	lease := &spanTestLease{limit: 1 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	stream := openSpans(ctx, t, fixture, "trace-idtag", dayRange(noon), func(o *model.TraceSpanQueryOptions) {
		o.ExcludeSpan = true
		o.Tags = []string{"svc"}
	})
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := stream.Next(ctx)
	runtime.ReadMemStats(&after)
	require.Error(t, err)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20), "the span ID and the tag expanded past the whole lease before it rejected the block")
}
