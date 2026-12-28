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
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

// TestSpanStreamSizesTagArraysToBlockRows checks that a dictionary-encoded tag column, which the decoder fills one row at a
// time, is decoded into an array the stream sized to the rows of the block before the decode, so the decode never grows it
// past what was reserved, and that the retained charge is exactly what the row arrays occupy.
func TestSpanStreamSizesTagArraysToBlockRows(t *testing.T) {
	fixture := openSpanTestFixture(t)
	noon := spanTestNoon()
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{
		fixtureSpan("tag-capacity", "a", "", "same", 1, noon),
		fixtureSpan("tag-capacity", "b", "", "same", 1, noon),
		fixtureSpan("tag-capacity", "c", "", "same", 1, noon),
	}))

	lease := &spanTestLease{limit: 64 << 10}
	ctx := query.WithBudgetLease(context.Background(), lease)
	stream := openSpans(ctx, t, fixture, "tag-capacity", dayRange(noon), func(opts *model.TraceSpanQueryOptions) {
		opts.Tags = []string{"svc"}
		opts.ExcludeSpan = true
	})
	t.Cleanup(stream.Close)
	s, ok := stream.(*spanStream)
	require.True(t, ok)

	event, err := stream.Next(ctx)
	require.NoError(t, err)
	require.Equal(t, model.TraceSpanEventBatch, event.Kind)
	require.Len(t, event.Batch.SpanIDs, 3)
	event.Batch.Release()

	require.Len(t, s.decoded.tags, 1)
	for _, column := range s.decoded.tags[:cap(s.decoded.tags)] {
		require.Equal(t, 3, cap(column.values), "tag %q grew past the rows of its block", column.name)
	}

	event, err = stream.Next(ctx)
	require.NoError(t, err)
	require.Equal(t, model.TraceSpanEventEndTrace, event.Kind)
	require.Equal(t, retainedArrayBytes(s.decoded), s.retained.Size())

	stream.Close()
	require.Zero(t, lease.Used())
}

// TestSpanStreamReservesTagArrayGrowthBeforeDecode checks, for every block, that what the row arrays grow by in the decode is
// already priced by the reservation taken before it, also when a later block has more rows than the arrays have room for.
func TestSpanStreamReservesTagArrayGrowthBeforeDecode(t *testing.T) {
	fixture := openSpanTestFixture(t)
	noon := spanTestNoon()
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{
		fixtureSpan("tag-growth", "a", "", "same", 1, noon),
	}))
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{
		fixtureSpan("tag-growth", "b", "", "same", 1, noon),
		fixtureSpan("tag-growth", "c", "", "same", 2, noon),
		fixtureSpan("tag-growth", "d", "", "other", 3, noon),
		fixtureSpan("tag-growth", "e", "", "same", 4, noon),
		fixtureSpan("tag-growth", "f", "", "same", 5, noon),
	}))

	lease := &spanTestLease{limit: 256 << 10}
	ctx := query.WithBudgetLease(context.Background(), lease)
	stream := openSpans(ctx, t, fixture, "tag-growth", dayRange(noon), func(opts *model.TraceSpanQueryOptions) {
		opts.ExcludeSpan = true
	})
	t.Cleanup(stream.Close)
	s, ok := stream.(*spanStream)
	require.True(t, ok)

	var before, priced uint64
	hook := func(int) {
		// The reservation is taken and nothing is decoded yet.
		before = 0
		if s.decoded != nil {
			before = retainedArrayBytes(s.decoded)
		}
		priced = rowArrayGrowthBytes(s.decoded, s.cursor.bm.count, len(s.cursor.bm.tagProjection.Names))
	}
	spanBlockReadHook.Store(&hook)
	t.Cleanup(func() { spanBlockReadHook.Store(nil) })

	blocks := 0
	for {
		event, err := stream.Next(ctx)
		require.NoError(t, err)
		if event.Kind == model.TraceSpanEventEndTrace {
			require.Equal(t, uint64(6), event.Spans)
			break
		}
		rows := len(event.Batch.SpanIDs)
		event.Batch.Release()
		if s.row != rows {
			continue
		}
		blocks++
		after := retainedArrayBytes(s.decoded)
		require.LessOrEqual(t, after-min(after, before), priced, "block %d grew its row arrays beyond the reservation", blocks)
		for _, column := range s.decoded.tags {
			require.GreaterOrEqual(t, cap(column.values), len(s.decoded.spanIDs))
		}
	}
	require.Equal(t, 2, blocks)
	require.Equal(t, retainedArrayBytes(s.decoded), s.retained.Size())

	stream.Close()
	require.Zero(t, lease.Used())
}

// TestSpanStreamFailedDecodeRetainsNoUnchargedTagArray checks that a decode that fails after the tag arrays are allocated
// does not leave them behind once their reservation is refunded.
func TestSpanStreamFailedDecodeRetainsNoUnchargedTagArray(t *testing.T) {
	fixture := openSpanTestFixture(t)
	noon := spanTestNoon()
	require.NoError(t, fixture.AddPart([]SpanStreamFixtureSpan{
		fixtureSpan("tag-failure", "span-a", "", "same", 1, noon),
		fixtureSpan("tag-failure", "span-b", "", "same", 1, noon),
		fixtureSpan("tag-failure", "span-c", "", "same", 1, noon),
	}))

	lease := &spanTestLease{limit: 64 << 10}
	ctx := query.WithBudgetLease(context.Background(), lease)
	stream := openSpans(ctx, t, fixture, "tag-failure", dayRange(noon), func(opts *model.TraceSpanQueryOptions) {
		opts.Tags = []string{"svc"}
		opts.ExcludeSpan = true
	})
	t.Cleanup(stream.Close)
	s, ok := stream.(*spanStream)
	require.True(t, ok)

	// Once the decode is reserved the lease has nothing left, so the bounded decoder refuses the span IDs.
	hook := func(int) {
		lease.mu.Lock()
		lease.limit = lease.used
		lease.mu.Unlock()
	}
	spanBlockReadHook.Store(&hook)
	t.Cleanup(func() { spanBlockReadHook.Store(nil) })

	_, err := stream.Next(ctx)
	require.Error(t, err)
	require.True(t, errors.Is(err, vectorized.ErrMemoryBudgetExceeded), "%v", err)
	var arrays uint64
	if s.decoded != nil {
		arrays = retainedArrayBytes(s.decoded)
	}
	require.LessOrEqual(t, arrays, s.retained.Size(), "a failed decode keeps row arrays its refunded reservation paid for")

	stream.Close()
	require.Zero(t, lease.Used())
}
