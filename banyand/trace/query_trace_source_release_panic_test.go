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
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// panickingRefundLease takes the first refund back after it is armed, and then panics.
type panickingRefundLease struct {
	countingLease
	armed bool
}

func (l *panickingRefundLease) Refund(bytes uint64) {
	l.countingLease.Refund(bytes)
	if l.armed {
		l.armed = false
		panic("cannot refund")
	}
}

func (l *panickingRefundLease) Owner() any { return l }

// The view of an ordered source is released also when the cleanup of its candidates panics.
func TestOrderedTraceSourceReleasesViewAfterCandidatePanic(t *testing.T) {
	const seenBytes = 100
	tableSnapshot, completionSnapshot := &snapshot{ref: 1}, &snapshot{ref: 1}
	released := 0
	tsdb := stubTSDB{segments: []storage.Segment[*tsTable, option]{
		stubSegment{tables: []*tsTable{{snapshot: completionSnapshot}}, released: &released},
	}}
	lease := &panickingRefundLease{countingLease: countingLease{limit: 1 << 30}}
	ctx := query.WithBudgetLease(context.Background(), lease)
	view, err := (&trace{}).pinTraceView(ctx, nil, []*tsTable{{snapshot: tableSnapshot}}, tsdb, nil, timestamp.TimeRange{})
	require.NoError(t, err)
	require.NoError(t, lease.Charge(seenBytes))
	source := &orderedTraceSource{
		view:            view,
		traceCandidates: &traceCandidates{cursor: &sidx.QueryCursor{}, seen: &seenTraces{charged: seenBytes}},
	}
	lease.armed = true

	func() {
		defer func() { _ = recover() }()
		source.release(ctx)
	}()

	require.False(t, lease.armed, "the failure is injected")
	assert.Equal(t, int32(1), atomic.LoadInt32(&tableSnapshot.ref), "the table snapshot stays referenced")
	assert.Equal(t, int32(1), atomic.LoadInt32(&completionSnapshot.ref), "the completion table snapshot stays referenced")
	assert.Equal(t, 1, released, "the completion segment stays open")
	assert.Zero(t, lease.Used(), "the view stays charged")
}
