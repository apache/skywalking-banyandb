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
	"unsafe"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// What the buffer of candidates retains stays charged to the query after a part of the buffer is consumed: its backing array
// by the candidates, and the buffered IDs by the duplicate state, which owns them.
func TestTraceCandidatesChargeTheRetainedBuffer(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	written, timeRange := writeCandidateDays(t, fixture, 8*candidatesPerDay)
	requireReleased := fixture.settle(t, timeRange)
	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)
	// The limit ends the index once all traces are buffered, so only the view, the candidates and the duplicate state stay
	// charged.
	source, release := openCandidateSource(ctx, t, fixture,
		orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, limit: len(written)}, 0, 1)
	defer release()
	view := lease.Used()
	require.NoError(t, source.selectTraces(ctx, len(written)))
	require.Len(t, source.pending, len(written))

	source.consume(ctx, len(written)-1)
	require.Len(t, source.pending, 1)
	retained := uint64(cap(source.pending)) * uint64(unsafe.Sizeof(selectedTrace{}))
	require.GreaterOrEqual(t, lease.Used(), view+source.seen.charged+retained, "the retained buffer stays charged")
	id := source.pending[0].id
	require.Same(t, unsafe.StringData(source.seen.id(id)), unsafe.StringData(id), "the buffered ID is the owned copy")
	require.Equal(t, seenTracesCharge(source.seen), source.seen.charged, "the owned IDs stay charged")

	release()
	require.Zero(t, lease.Used())
	requireReleased(t)
}

// seenTracesCharge is what the duplicate state has to be charged for: its slots, and the IDs it owns.
func seenTracesCharge(seen *seenTraces) uint64 {
	size := uint64(seen.slots)*seenTraceBytes + uint64(cap(seen.ends))*traceEndBytes
	for id := range seen.traces {
		size += uint64(len(id))
	}
	return size
}
