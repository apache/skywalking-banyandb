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
)

// TestSpanStreamBoundsDictionaryTagExpansionByTheLease stores one span with a repetitive 4 MiB projected string tag, which the
// storage keeps dictionary encoded and compressed in a few hundred bytes, and reads it under a 64 KiB lease. The read fails,
// and it must fail before the expanded value is allocated.
func TestSpanStreamBoundsDictionaryTagExpansionByTheLease(t *testing.T) {
	fixture := openSpanTestFixture(t)
	noon := spanTestNoon()
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{{
		TraceID: "trace-dict", SpanID: "d1", Span: []byte("b"), Timestamp: noon,
		Tags: map[string]any{"svc": strings.Repeat("A", 4<<20), "code": int64(1)},
	}}))
	lease := &spanTestLease{limit: 64 << 10}
	ctx := query.WithBudgetLease(context.Background(), lease)
	stream := openSpans(ctx, t, fixture, "trace-dict", dayRange(noon), nil)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := stream.Next(ctx)
	runtime.ReadMemStats(&after)
	require.Error(t, err)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20), "the expanded tag value was allocated before the lease rejected it")
}
