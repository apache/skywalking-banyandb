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

	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// growingPart builds an in-memory part, outside every table, with one block of the trace of the given number of rows.
func growingPart(at int64, id uint64, rows int) *partWrapper {
	data := &traces{}
	for range rows {
		data.traceIDs = append(data.traceIDs, "big")
		data.timestamps = append(data.timestamps, at)
		data.spanIDs = append(data.spanIDs, "s")
		data.spans = append(data.spans, []byte("x"))
		data.tags = append(data.tags, nil)
	}
	mp := generateMemPart()
	mp.mustInitFromTraces(data)
	mp.partMetadata.ID = id
	return newPartWrapper(mp, openMemPart(mp))
}

// A larger block makes the row arrays of the smaller one be replaced. Both are alive while the rows move, so the old arrays
// stay charged and the whole of the new ones is reserved.
func TestQualificationReservesTheReplacedArrays(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)
	const smaller, larger = 40_000, 41_000
	first := growingPart(at.UnixNano(), 1<<40, smaller)
	defer first.decRef()
	second := growingPart(at.UnixNano(), 1<<40+1, larger)
	defer second.decRef()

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
	source.snapshots = []*snapshot{{parts: []*partWrapper{first, second}, ref: 1}}
	var reserved []uint64
	decodes := countDecodes(t, func() { reserved = append(reserved, lease.Used()) })
	_, found, err := qualification(t, source, []string{"missing"}, nil)(ctx)
	require.NoError(t, err)
	require.False(t, found)
	require.Equal(t, 2, *decodes)
	// A row takes the header of its ID (16 bytes) and of its body (24) in the old arrays and in the new ones.
	require.GreaterOrEqual(t, reserved[1], uint64((smaller+larger)*(16+24)))
}
