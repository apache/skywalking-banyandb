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

package query

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/trace"
	"github.com/apache/skywalking-banyandb/pkg/bus"
)

// TestTraceSpanQueryWideProjectionIsRejectedBeforeReadyOrServed projects 256 tags of a stored span. The request may be rejected
// before READY, or served completely, but must not send READY and then fail the first batch.
func TestTraceSpanQueryWideProjectionIsRejectedBeforeReadyOrServed(t *testing.T) {
	schema := spanTestSchema("gw")
	names := make([]string, 0, 256)
	for i := 0; i < 256; i++ {
		name := fmt.Sprintf("w%03d", i)
		schema.Tags = append(schema.Tags, &databasev1.TraceTagSpec{Name: name, Type: databasev1.TagType_TAG_TYPE_STRING})
		names = append(names, name)
	}
	fixture, err := trace.OpenSpanStreamFixture(t.TempDir(), schema)
	require.NoError(t, err)
	t.Cleanup(fixture.Close)
	require.NoError(t, fixture.AddPart([]trace.SpanStreamFixtureSpan{{
		TraceID: "trace-A", SpanID: "a-1", Span: []byte("payload"), Timestamp: spanTestDay(),
		Tags: map[string]any{"svc": "s", "code": int64(1)},
	}}))
	proc := newSpanProcessor(protector.NewQueryBudget(&protector.Nop{}), map[string]trace.Trace{"gw": fixture.Trace()})
	sink := &recordingSink{}
	runErr := proc.RevStream(context.Background(), bus.NewMessage(1, spanQueryRequest([]string{"gw"}, "trace-A", names...)), sink)
	if runErr != nil {
		require.Empty(t, sink.chunks, "a request that fails must fail before READY is sent")
		return
	}
	records := collectSpanRecords(t, sink.chunks)
	require.NoError(t, records.checker.Complete())
	require.Len(t, records.ready.Columns, 256)
	require.Equal(t, []string{"a-1"}, records.spans)
	_ = time.Second
}
