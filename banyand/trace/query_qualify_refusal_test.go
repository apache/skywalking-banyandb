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
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	klauspost "github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/compress/zstd"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// allocatedBy returns what the process allocated while run ran.
func allocatedBy(run func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	run()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// Nothing that grows with the predicate is built for a query whose lease cannot pay for it, from the moment the
// qualification step is asked for.
func TestQualificationBuildsNothingItCannotReserve(t *testing.T) {
	const names = 1 << 19
	for _, tc := range []struct {
		name          string
		spanIDs, tags bool
	}{
		{name: "span IDs", spanIDs: true},
		{name: "predicate tags", tags: true},
		{name: "predicate tags with a span ID", spanIDs: true, tags: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newOrderedFixture(t)
			defer fixture.cleanup()
			timeRange := writeStraddlingTrace(t, fixture, "")
			fixture.settle(t, timeRange)
			many := make([]string, names)
			for i := range many {
				many[i] = fmt.Sprintf("absent-%d", i)
			}
			spanIDs, tags := []string{"first"}, []string{"strTag"}
			switch {
			case tc.spanIDs && tc.tags:
				tags = many
			case tc.spanIDs:
				spanIDs = many
			default:
				spanIDs, tags = nil, many
			}
			lease := &countingLease{limit: 1 << 20}
			ctx := query.WithBudgetLease(context.Background(), lease)
			source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
			defer release()
			var found bool
			var err error
			allocated := allocatedBy(func() { _, found, err = qualification(t, source, spanIDs, tags)(ctx) })
			require.ErrorContains(t, err, "over the limit")
			require.False(t, found)
			require.Zero(t, lease.Used())
			// An entry of a table of the names takes at least the header of its string.
			require.Less(t, allocated, uint64(names*16), "the table was built before it was reserved")
		})
	}
}

// The parts of a view that a candidate rejects are refused before the selection is made over them.
func TestQualificationRefusesThePartsBeforeSelectingThem(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	timeRange := writeStraddlingTrace(t, fixture, "")
	fixture.settle(t, timeRange)
	filler := rejectingPart(fixture.boundary.UnixNano())
	defer filler.decRef()
	const rejected = 100_000
	extra := &snapshot{parts: slices.Repeat([]*partWrapper{filler}, rejected), ref: 1}
	pull := func(extra ...*snapshot) (uint64, error) {
		lease := &countingLease{limit: 256 << 10}
		ctx := query.WithBudgetLease(context.Background(), lease)
		source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
		pinned := source.snapshots
		// The source releases the snapshots it pinned, not the ones of the test.
		defer func() {
			source.snapshots = pinned
			release()
		}()
		source.snapshots = append(slices.Clone(pinned), extra...)
		next := qualification(t, source, nil, nil)
		var err error
		allocated := allocatedBy(func() { _, _, err = next(ctx) })
		return allocated, err
	}

	// A first pull sets up what the process keeps.
	_, err := pull()
	require.NoError(t, err)
	without, err := pull()
	require.NoError(t, err)
	refused, err := pull(extra)
	require.ErrorContains(t, err, "over the limit")
	// A selection over the parts lists the ID of each rejected one, which takes 8 bytes a part at the least.
	require.Less(t, refused, without+rejected*8, "the parts were selected before their selection was reserved")
}

// An analysis the lease cannot hold is refused before it starts, and the failure stays.
func TestQualificationRefusesTheTextAnalysisBeforeItStarts(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	fixture.tr.OnIndexUpdate([]*databasev1.IndexRule{
		{Metadata: &commonv1.Metadata{Name: orderedTimestampIndex}, Tags: []string{"timestamp"}},
		{Metadata: &commonv1.Metadata{Name: orderedDurationIndex}, Tags: []string{"duration"}},
		{Metadata: &commonv1.Metadata{Name: "strTag"}, Tags: []string{"strTag"}, Analyzer: index.AnalyzerSimple},
	})
	at := fixture.boundary.Add(time.Hour)
	const valueBytes = 1 << 20
	data := &traces{}
	appendSpan(data, "big", "span-0", at, strTagColumn([]byte(strings.Repeat("a ", valueBytes/2))))
	addIndexed(t, fixture, memPartOfTraces(data), []orderedSpan{{traceID: "big", tag: "a", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	requireReleased := fixture.settle(t, timeRange)
	criteria := both(spanIDIn("span-0"), condition("strTag", modelv1.Condition_BINARY_OP_MATCH, strTagValue("a")))
	_, options := existingQuery(t, fixture, criteria, orderedTimestampIndex, false, timeRange)

	// The lease holds the value and its copies, not what the analysis makes of it.
	lease := &countingLease{limit: 8 * valueBytes}
	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := qualificationSource(ctx, t, fixture, options)
	defer release()
	next := qualification(t, source, []string{"span-0"}, []string{"strTag"})
	var found bool
	var err error
	allocated := allocatedBy(func() { _, found, err = next(ctx) })
	require.ErrorContains(t, err, "over the limit")
	require.False(t, found)
	require.Zero(t, lease.Used(), "the failure releases everything before the source is released")
	// The words of the value take more than 20 times its size once they are made.
	require.Less(t, allocated, uint64(16*valueBytes), "the value was analyzed before it was refused")
	_, found, again := next(ctx)
	require.ErrorIs(t, again, err, "the failure stays")
	require.False(t, found)
	release()
	requireReleased(t)
}

// The arrays of a block that a larger one replaces stay charged, and the whole of the new ones is reserved, whatever else the
// larger block takes.
func TestQualificationReservesTheReplacedArraysInFull(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)
	const smaller, larger = 40_000, 41_000
	// reservedAtLastDecode returns what is held when the last block of parts of these rows is about to be decoded.
	reservedAtLastDecode := func(rows ...int) uint64 {
		wrappers := make([]*partWrapper, len(rows))
		for i, n := range rows {
			wrappers[i] = growingPart(at.UnixNano(), 1<<40+uint64(i), n)
			defer wrappers[i].decRef()
		}
		lease := &countingLease{limit: 1 << 30}
		ctx := query.WithBudgetLease(context.Background(), lease)
		source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
		pinned := source.snapshots
		// The source releases the snapshots it pinned, not the view of the test.
		defer func() {
			source.snapshots = pinned
			release()
		}()
		// The walk reads the parts in this order.
		source.snapshots = []*snapshot{{parts: wrappers, ref: 1}}
		var reserved uint64
		decodes := countDecodes(t, func() { reserved = lease.Used() })
		_, found, err := qualification(t, source, []string{"missing"}, nil)(ctx)
		require.NoError(t, err)
		require.False(t, found)
		require.Equal(t, len(rows), *decodes)
		return reserved
	}

	alone := reservedAtLastDecode(larger)
	after := reservedAtLastDecode(smaller, larger)
	// A row takes the header of its ID (16 bytes) and of its body (24) in the arrays that are replaced.
	require.GreaterOrEqual(t, after-alone, uint64(smaller*(16+24)))
}

// A primary frame that declares no size is decoded into reserved buffers only: one that advertises a large window takes no
// more than its content needs, and one that expands far beyond the buffer it starts with is decoded whole when the lease has
// room and refused when it has none.
func TestQualificationDecompressesAnUndeclaredPrimaryBlockWithinItsReservation(t *testing.T) {
	plain := make([]byte, 0, 96<<10)
	for i := 0; len(plain) < 96<<10; i++ {
		plain = fmt.Appendf(plain, "entry-%d;", i)
	}
	var stream bytes.Buffer
	encoder, err := klauspost.NewWriter(&stream)
	require.NoError(t, err)
	_, err = encoder.Write(plain[:len(plain)/2])
	require.NoError(t, err)
	require.NoError(t, encoder.Flush())
	_, err = encoder.Write(plain[len(plain)/2:])
	require.NoError(t, err)
	require.NoError(t, encoder.Close())
	_, declared, err := zstd.FrameContentSize(stream.Bytes())
	require.NoError(t, err)
	require.False(t, declared)

	decompress := func(limit uint64) ([]byte, uint64, error) {
		lease := &countingLease{limit: limit}
		budget := &primaryBlockBudget{ctx: query.WithBudgetLease(context.Background(), lease)}
		defer budget.release()
		pi := &partIter{compressedPrimaryBuf: stream.Bytes()}
		decoded, decompressErr := budget.decompress(pi)
		return decoded, lease.Used(), decompressErr
	}
	// The first call builds the decoder that every call shares.
	_, _, err = decompress(1 << 20)
	require.NoError(t, err)
	var decoded []byte
	var used uint64
	// The buffers of the attempts add up to less than four times the content, far below the 8 MiB window of the frame.
	require.Less(t, allocatedBy(func() { decoded, used, err = decompress(1 << 20) }), uint64(2<<20))
	require.NoError(t, err)
	require.Equal(t, plain, decoded)
	require.GreaterOrEqual(t, used, uint64(cap(decoded)), "the decoded block is held without a reservation")

	decoded, used, err = decompress(64 << 10)
	require.ErrorIs(t, err, vectorized.ErrMemoryBudgetExceeded)
	require.Nil(t, decoded)
	require.LessOrEqual(t, used, uint64(64<<10))
}
