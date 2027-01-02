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
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	pkgbytes "github.com/apache/skywalking-banyandb/pkg/bytes"
	"github.com/apache/skywalking-banyandb/pkg/compress/zstd"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/encoding"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// A stream of QuerySpans that cannot reserve the selection of its parts holds nothing, and one whose parts all reject the
// trace holds what it reserved, which covers the tag types of the schema, until it is closed.
func TestSpanStreamSelectionReservation(t *testing.T) {
	fixture := openSpanTestFixture(t)
	writeSizedBlocks(t, fixture, 1<<10, 2)
	baseline := settledSnapshotRefs(t, fixture)
	querier, ok := fixture.Trace().(SpanQuerier)
	require.True(t, ok)
	timeRange := dayRange(spanTestNoon())
	opts := model.TraceSpanQueryOptions{Name: "segment", TraceID: "trace-absent", TimeRange: &timeRange, Tags: []string{"svc"}}

	t.Run("refused", func(t *testing.T) {
		lease := &spanTestLease{limit: 1}
		stream, err := querier.QuerySpans(query.WithBudgetLease(context.Background(), lease), opts)
		require.ErrorContains(t, err, "reserve the selection")
		require.ErrorContains(t, err, "lease exhausted")
		require.Nil(t, stream)
		require.Zero(t, lease.Used())
		requireSnapshotRefs(t, fixture, baseline)
	})

	t.Run("every part rejects the trace", func(t *testing.T) {
		lease := &spanTestLease{limit: 1 << 20}
		ctx := query.WithBudgetLease(context.Background(), lease)
		stream, err := querier.QuerySpans(ctx, opts)
		require.NoError(t, err)
		defer stream.Close()
		// An entry of the tag types takes at least the header of its name.
		held := lease.Used()
		require.GreaterOrEqual(t, held, uint64(len(spanTestSchema().GetTags()))*16)
		event, err := stream.Next(ctx)
		require.NoError(t, err)
		require.Equal(t, model.TraceSpanEventEndTrace, event.Kind)
		require.Zero(t, event.Spans)
		require.Equal(t, held, lease.Used(), "the stream keeps the tag types until it is closed")
		stream.Close()
		require.Zero(t, lease.Used())
		requireSnapshotRefs(t, fixture, baseline)
	})
}

// openedView is an ordered source over a view of the test. The returned function releases the source.
type openedView = func(ctx context.Context) (*orderedTraceSource, func())

// qualificationView returns what opens an ordered source over the trace "big" whose view is the part of wrapper.
func qualificationView(t *testing.T, wrapper func(at time.Time) *partWrapper) openedView {
	t.Helper()
	fixture := newOrderedFixture(t)
	t.Cleanup(fixture.cleanup)
	at := fixture.boundary.Add(time.Hour)
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)
	view := wrapper(at)
	t.Cleanup(view.decRef)
	return func(ctx context.Context) (*orderedTraceSource, func()) {
		source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
		pinned := source.snapshots
		source.snapshots = []*snapshot{{parts: []*partWrapper{view}, ref: 1}}
		return source, func() {
			// The source releases the snapshots it pinned, not the view of the test.
			source.snapshots = pinned
			release()
		}
	}
}

func viewOf(data *traces) *partWrapper {
	mp := memPartOfTraces(data)
	mp.partMetadata.ID = 1 << 40
	return newPartWrapper(mp, openMemPart(mp))
}

// A float tag is decoded through two arrays, one more than an integer tag, and all of them are reserved before the decode.
func TestQualificationReservesExpandedFloatValues(t *testing.T) {
	const rows = 50_000
	checkNumericReservation(t, func(at time.Time) *partWrapper {
		data := &traces{}
		for range rows {
			appendSpan(data, "big", "s", at, &tagValue{tag: "num", valueType: pbv1.ValueTypeFloat64, value: convert.Float64ToBytes(7.5)})
		}
		return viewOf(data)
	}, rows*(24+8+8+8)) // Slice header, value, integer and float scratch per row.
}

// malformedPrimary builds a part whose primary block has one entry of the trace, changed by corrupt after its trace ID.
func malformedPrimary(t *testing.T, at time.Time, corrupt func(entry []byte) []byte) *partWrapper {
	t.Helper()
	data := &traces{}
	appendSpan(data, "big", "span-0", at, strTagColumn([]byte("v")))
	wrapper := viewOf(data)
	require.Len(t, wrapper.p.primaryBlockMetadata, 1)
	stored := wrapper.p.primaryBlockMetadata[0]
	compressed := make([]byte, stored.size)
	_, err := wrapper.p.primary.Read(int64(stored.offset), compressed)
	require.NoError(t, err)
	entry, err := zstd.Decompress(nil, compressed)
	require.NoError(t, err)
	broken := zstd.Compress(nil, corrupt(entry), 1)
	wrapper.p.primary = &pkgbytes.Buffer{Buf: broken}
	wrapper.p.primaryBlockMetadata[0].offset, wrapper.p.primaryBlockMetadata[0].size = 0, uint64(len(broken))
	return wrapper
}

// The block metadata is counted before it is unmarshaled, to reserve it. A primary block the count cannot walk fails the
// qualification for good and holds nothing.
func TestQualificationFailsOnMalformedPrimaryMetadata(t *testing.T) {
	for _, tc := range []struct {
		corrupt func(t *testing.T, entry []byte) []byte
		name    string
		failure string
	}{
		{
			name: "timestamp bounds marker", failure: "cannot skip timestamp bounds marker",
			corrupt: func(t *testing.T, entry []byte) []byte {
				t.Helper()
				rest, _, err := encoding.DecodeBytes(entry)
				require.NoError(t, err)
				rest, _ = encoding.BytesToVarUint64(rest) // uncompressedSpanSizeBytes
				rest, _ = encoding.BytesToVarUint64(rest) // count
				rest[0] = 2
				return entry
			},
		},
		{
			name: "truncated tag name", failure: "cannot skip tag name",
			corrupt: func(t *testing.T, entry []byte) []byte {
				t.Helper()
				name := bytes.Index(entry, []byte("strTag"))
				require.Positive(t, name)
				return entry[:name+3]
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lease := &countingLease{limit: 1 << 30}
			ctx := query.WithBudgetLease(context.Background(), lease)
			cursorRefs := blockCursorPool.RefsCount()
			source, release := qualificationView(t, func(at time.Time) *partWrapper {
				return malformedPrimary(t, at, func(entry []byte) []byte { return tc.corrupt(t, entry) })
			})(ctx)
			defer release()
			next := qualification(t, source, []string{"span-0"}, []string{"strTag"})
			_, found, err := next(ctx)
			// The failure is the one of the counting pass.
			require.ErrorContains(t, err, "cannot skip blockMetadata entry")
			require.ErrorContains(t, err, tc.failure)
			require.False(t, found)
			require.Zero(t, lease.Used())
			require.Equal(t, cursorRefs, blockCursorPool.RefsCount())
			_, found, again := next(ctx)
			require.ErrorIs(t, again, err, "the failure stays")
			require.False(t, found)
		})
	}
}

// The predicate columns of a block are all held while the block is matched, and the query budget has to hold them together:
// a budget that holds either of them alone does not hold both.
func TestQualificationBoundsThePredicateColumnsTogether(t *testing.T) {
	const rows, valueBytes = 300, 2 << 10
	const columnBytes = rows * valueBytes
	part := func(at time.Time) *partWrapper {
		data := &traces{}
		for row := range rows {
			// Every value is unique, so the columns are stored plain.
			value := fmt.Appendf(nil, "%04d%s", row, strings.Repeat("x", valueBytes-4))
			appendSpan(data, "big", fmt.Sprintf("span-%04d", row), at,
				&tagValue{tag: "first", valueType: pbv1.ValueTypeStr, value: value},
				&tagValue{tag: "second", valueType: pbv1.ValueTypeStr, value: value})
		}
		return viewOf(data)
	}
	// One column and what goes with it fits, two columns do not, however they are decoded.
	const limit = 3 * columnBytes / 2
	open := qualificationView(t, part)

	for _, column := range []string{"first", "second"} {
		t.Run(column+" alone", func(t *testing.T) {
			lease := &countingLease{limit: limit}
			ctx := query.WithBudgetLease(context.Background(), lease)
			source, release := open(ctx)
			defer release()
			_, found, err := qualification(t, source, []string{"span-0000"}, []string{column})(ctx)
			require.NoError(t, err)
			require.True(t, found)
		})
	}

	t.Run("together", func(t *testing.T) {
		lease := &countingLease{limit: limit}
		ctx := query.WithBudgetLease(context.Background(), lease)
		cursorRefs := blockCursorPool.RefsCount()
		source, release := open(ctx)
		defer release()
		next := qualification(t, source, []string{"span-0000"}, []string{"first", "second"})
		_, found, err := next(ctx)
		require.ErrorContains(t, err, "over the limit", "the lease refuses the second column")
		require.False(t, found)
		require.Zero(t, lease.Used())
		require.Equal(t, cursorRefs, blockCursorPool.RefsCount())
		_, found, again := next(ctx)
		require.ErrorIs(t, again, err, "the failure stays")
		require.False(t, found)
	})
}
