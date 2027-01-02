// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// narrowMetadataPart builds an in-memory part, outside every table, with many blocks of the trace that have one tag each.
func narrowMetadataPart(at int64, blocks int) *partWrapper {
	mp := generateMemPart()
	mp.reset()
	writer := generateBlockWriter()
	defer releaseBlockWriter(writer)
	writer.MustInitForMemPart(mp, 1)
	for range blocks {
		b := &block{}
		b.mustInitFromTrace([][]byte{[]byte("x")}, [][]*tagValue{{{tag: "t", valueType: pbv1.ValueTypeStr, value: []byte("v")}}},
			[]int64{at}, []string{"s"})
		writer.mustWriteBlock("big", b)
	}
	writer.Flush(&mp.partMetadata, &mp.traceIDFilter, &mp.tagType)
	mp.partMetadata.ID = 1 << 40
	return newPartWrapper(mp, openMemPart(mp))
}

// The metadata of many small blocks, each with its maps, is paid for by the query budget while the walk holds it.
func TestQualificationReservesNarrowBlockMetadata(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)
	// The entries fit one primary block.
	wrapper := narrowMetadataPart(at.UnixNano(), 3000)
	defer wrapper.decRef()

	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)
	var before, live int64
	var charged uint64
	measuring := false
	// The first decode comes after the metadata of the whole primary block was materialized.
	countDecodes(t, func() {
		if measuring {
			measuring = false
			live, charged = heapAfterLookup(), lease.Used()
		}
	})
	pull := func(measure bool) {
		source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
		pinned := source.snapshots
		// The source releases the snapshots it pinned, not the view of the test.
		defer func() {
			source.snapshots = pinned
			release()
		}()
		source.snapshots = []*snapshot{{parts: []*partWrapper{wrapper}, ref: 1}}
		next := qualification(t, source, []string{"missing"}, nil)
		before = heapAfterLookup()
		measuring = measure
		_, found, err := next(ctx)
		require.NoError(t, err)
		require.False(t, found)
	}
	// The first pull sets up what the process keeps, the second one is measured.
	pull(false)
	pull(true)
	require.NotZero(t, charged)
	require.LessOrEqual(t, live-before, int64(charged)+128<<10, "the walk keeps more alive than the lease holds")
}
