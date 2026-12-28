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

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// TestSpanStreamChargesBodyArrayHeadersWhenSpansAreExcluded reads a block of 2000 tiny spans with exclude_span. The decoded
// block still holds one nil body slice per row, so with a span-ID header of 16 bytes, a body header of 24 bytes and two
// projected tag-value headers of 24 bytes each, the decode unit must cover at least 88 bytes per row.
func TestSpanStreamChargesBodyArrayHeadersWhenSpansAreExcluded(t *testing.T) {
	fixture := openSpanTestFixture(t)
	noon := spanTestNoon()
	const rows = 2000
	spans := make([]SpanStreamFixtureSpan, 0, rows)
	for i := 0; i < rows; i++ {
		spans = append(spans, fixtureSpan("trace-X5", fmt.Sprintf("s%04d", i), "b", "x", 1, noon))
	}
	require.NoError(t, fixture.AddPart(spans))
	lease := &spanTestLease{limit: 64 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	stream := openSpans(ctx, t, fixture, "trace-X5", dayRange(noon), func(o *model.TraceSpanQueryOptions) { o.ExcludeSpan = true })
	event, err := stream.Next(ctx)
	require.NoError(t, err)
	event.Batch.Release()
	s, ok := stream.(*spanStream)
	require.True(t, ok)
	require.GreaterOrEqual(t, s.unit.Size(), uint64(rows*88), "the body array headers of an excluded-span block are still allocated")
}
