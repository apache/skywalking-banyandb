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
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// rejectingPart builds an in-memory part, outside every table, that holds nothing of the trace the test qualifies.
func rejectingPart(at int64) *partWrapper {
	mp := generateMemPart()
	mp.mustInitFromTraces(&traces{
		traceIDs: []string{"filler"}, timestamps: []int64{at}, spanIDs: []string{"filler-span"},
		spans: [][]byte{[]byte("x")}, tags: [][]*tagValue{nil},
	})
	mp.partMetadata.ID = 1 << 40
	return newPartWrapper(mp, openMemPart(mp))
}

// Selecting the parts of a candidate takes memory for every part of the view, the rejected ones included, so the query
// budget has to have room for it.
func TestQualificationReservesThePartSelection(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	timeRange := writeStraddlingTrace(t, fixture, "")
	fixture.settle(t, timeRange)
	filler := rejectingPart(fixture.boundary.UnixNano())
	defer filler.decRef()
	require.False(t, filler.p.traceIDFilter.filter.MightContain([]byte("straddle")))
	// The ID of each rejected part alone makes the selection several times as large as the lease.
	const rejected = 100_000
	pull := func(extra ...*snapshot) (bool, error) {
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
		_, found, err := qualification(t, source, nil, nil)(ctx)
		if err != nil {
			require.Zero(t, lease.Used())
		}
		return found, err
	}

	found, err := pull()
	require.NoError(t, err)
	require.True(t, found)
	found, err = pull(&snapshot{parts: slices.Repeat([]*partWrapper{filler}, rejected), ref: 1})
	require.ErrorContains(t, err, "over the limit")
	require.False(t, found)
}
