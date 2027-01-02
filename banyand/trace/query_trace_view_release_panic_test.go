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
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// unclosableReader fails to close, which makes releasing the last reference of its part panic.
type unclosableReader struct {
	fs.Reader
	closes *int
}

func (r unclosableReader) Close() error {
	*r.closes++
	return errors.New("cannot close")
}

func (unclosableReader) Path() string { return "unclosable" }

// unreleasableSegment panics when it is released.
type unreleasableSegment struct {
	storage.Segment[*tsTable, option]
	releases *int
	tables   []*tsTable
}

func (s unreleasableSegment) Tables() ([]*tsTable, []storage.Cache) { return s.tables, nil }

func (s unreleasableSegment) DecRef() {
	*s.releases++
	panic("cannot release the segment")
}

func releaseViewRecovering(ctx context.Context, view *traceView) {
	defer func() { _ = recover() }()
	view.release(ctx)
}

// A release of the view that panics for one reference still gives back the other references and the reservation.
func TestTraceViewReleaseContinuesAfterFailedReference(t *testing.T) {
	t.Run("a table snapshot", func(t *testing.T) {
		closes, released := 0, 0
		failing := &snapshot{ref: 1, parts: []*partWrapper{newPartWrapper(nil, &part{primary: unclosableReader{closes: &closes}})}}
		other := &snapshot{ref: 1}
		tsdb := stubTSDB{segments: []storage.Segment[*tsTable, option]{
			stubSegment{tables: []*tsTable{{snapshot: other}}, released: &released},
		}}
		lease := &countingLease{limit: 1 << 30}
		ctx := query.WithBudgetLease(context.Background(), lease)
		view, err := (&trace{}).pinTraceView(ctx, nil, []*tsTable{{snapshot: failing}}, tsdb, nil, timestamp.TimeRange{})
		require.NoError(t, err)
		require.NotZero(t, lease.Used())
		// A newer publication retires the snapshot, so the view has its last reference.
		failing.decRef()

		releaseViewRecovering(ctx, view)

		require.Equal(t, 1, closes, "the failure is injected")
		assert.Equal(t, int32(1), atomic.LoadInt32(&other.ref), "the other table snapshot stays referenced")
		assert.Equal(t, 1, released, "the completion segment stays open")
		assert.Zero(t, lease.Used(), "the view stays charged")
	})

	t.Run("a completion segment", func(t *testing.T) {
		failed, released := 0, 0
		tsdb := stubTSDB{segments: []storage.Segment[*tsTable, option]{
			unreleasableSegment{tables: []*tsTable{{}}, releases: &failed},
			stubSegment{tables: []*tsTable{{}}, released: &released},
		}}
		lease := &countingLease{limit: 1 << 30}
		ctx := query.WithBudgetLease(context.Background(), lease)
		view, err := (&trace{}).pinTraceView(ctx, nil, []*tsTable{{}}, tsdb, nil, timestamp.TimeRange{})
		require.NoError(t, err)
		require.NotZero(t, lease.Used())

		releaseViewRecovering(ctx, view)

		require.Equal(t, 1, failed, "the failure is injected")
		assert.Equal(t, 1, released, "the other completion segment stays open")
		assert.Zero(t, lease.Used(), "the view stays charged")
	})
}
