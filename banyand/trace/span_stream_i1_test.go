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
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// TestSpanStreamReservesProjectedTagPayloadBeforeDecoding stores one span with a 256 KiB incompressible projected tag and
// checks that the lease already holds at least that payload when the block read starts.
func TestSpanStreamReservesProjectedTagPayloadBeforeDecoding(t *testing.T) {
	fixture := openSpanTestFixture(t)
	payload := make([]byte, 256<<10)
	_, err := rand.Read(payload)
	require.NoError(t, err)
	noon := spanTestNoon()
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{{
		TraceID: "trace-T", SpanID: "t1", Span: []byte("b"), Timestamp: noon,
		Tags: map[string]any{"svc": string(payload), "code": int64(1)},
	}}))
	lease := &spanTestLease{limit: 64 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	var usedAtDecode atomic.Uint64
	restore := SetSpanBlockReadHookForTest(func(int) { usedAtDecode.Store(lease.Used()) })
	defer restore()
	stream := openSpans(ctx, t, fixture, "trace-T", dayRange(noon), nil)
	event, err := stream.Next(ctx)
	require.NoError(t, err)
	event.Batch.Release()
	require.GreaterOrEqual(t, usedAtDecode.Load(), uint64(200<<10), "the projected tag payload must be reserved before it is decoded")
}
