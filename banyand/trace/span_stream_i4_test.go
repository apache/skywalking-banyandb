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
)

// TestSpanStreamReservesPrimaryBlockBuffers stores 20000 one-span traces in one part, so its primary-index blocks are large,
// and reads one of them under a 64 KiB lease. Reading and decompressing a primary block needs more than the lease holds, so the
// stream must fail instead of succeeding with those buffers unaccounted.
func TestSpanStreamReservesPrimaryBlockBuffers(t *testing.T) {
	fixture := openSpanTestFixture(t)
	noon := spanTestNoon()
	spans := make([]SpanStreamFixtureSpan, 0, 20000)
	for i := 0; i < 20000; i++ {
		id := fmt.Sprintf("t-%05d", i)
		spans = append(spans, fixtureSpan(id, "s"+id, "b", "x", int64(i), noon))
	}
	require.NoError(t, fixture.AddPart(spans))
	lease := &spanTestLease{limit: 64 << 10}
	ctx := query.WithBudgetLease(context.Background(), lease)
	stream := openSpans(ctx, t, fixture, "t-10000", dayRange(noon), nil)
	_, err := stream.Next(ctx)
	require.Error(t, err, "the primary block buffers do not fit the lease")
}
