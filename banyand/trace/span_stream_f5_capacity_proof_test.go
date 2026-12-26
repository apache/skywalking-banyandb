// Licensed to the Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with this work for additional
// information regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file except
// in compliance with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed
// under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
// CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package trace

import (
	"context"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

func TestSpanStreamF5RetainedDictionaryCapacity(t *testing.T) {
	fixture := openSpanTestFixture(t)
	noon := spanTestNoon()
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{
		fixtureSpan("f5-capacity", "a", "", "same", 1, noon),
		fixtureSpan("f5-capacity", "b", "", "same", 1, noon),
		fixtureSpan("f5-capacity", "c", "", "same", 1, noon),
	}))

	lease := &spanTestLease{limit: 64 << 10}
	ctx := query.WithBudgetLease(context.Background(), lease)
	stream := openSpans(ctx, t, fixture, "f5-capacity", dayRange(noon), func(opts *model.TraceSpanQueryOptions) {
		opts.Tags = []string{"svc"}
		opts.ExcludeSpan = true
	})
	s, ok := stream.(*spanStream)
	require.True(t, ok)

	event, err := stream.Next(ctx)
	require.NoError(t, err)
	require.Equal(t, model.TraceSpanEventBatch, event.Kind)
	require.NotNil(t, event.Batch)
	t.Cleanup(event.Batch.Release)
	require.Len(t, event.Batch.SpanIDs, 3)
	event.Batch.Release()

	event, err = stream.Next(ctx)
	require.NoError(t, err)
	require.Equal(t, model.TraceSpanEventEndTrace, event.Kind)
	require.Equal(t, uint64(3), event.Spans)

	var arrayBytes uint64
	if decoded := s.decoded; decoded != nil {
		arrayBytes += uint64(cap(decoded.spanIDs)) * uint64(unsafe.Sizeof(string("")))
		arrayBytes += uint64(cap(decoded.spans)) * uint64(unsafe.Sizeof([]byte(nil)))
		// reset truncates tags to zero length but preserves their backing arrays.
		for _, column := range decoded.tags[:cap(decoded.tags)] {
			arrayBytes += uint64(cap(column.values)) * uint64(unsafe.Sizeof([]byte(nil)))
		}
	}
	// Metadata reservations belong to other retained objects and cannot also pay
	// for these arrays. All returned batches have already released their charges.
	metadataBytes := s.base.Size()
	if s.primary != nil {
		metadataBytes += s.primary.held.Size()
	}
	require.GreaterOrEqual(t, lease.Used(), metadataBytes+arrayBytes,
		"retained row arrays need %d bytes in addition to %d bytes reserved for metadata", arrayBytes, metadataBytes)

	stream.Close()
	require.Zero(t, lease.Used())
}
