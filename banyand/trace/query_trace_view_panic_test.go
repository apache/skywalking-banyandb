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
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

const injectedPanic = "injected panic"

// panickingSIDX panics when its snapshot is taken.
type panickingSIDX struct {
	sidx.SIDX
}

func (panickingSIDX) CurrentSnapshot() *sidx.Snapshot { panic(injectedPanic) }

// clockPanicContext panics the first time the scan clock is looked up, which the index cursor does while it is built.
type clockPanicContext struct {
	context.Context
	fired *bool
}

func (c clockPanicContext) Value(key any) any {
	if !*c.fired && fmt.Sprintf("%T", key) == "query.scanClockKey" {
		*c.fired = true
		panic(injectedPanic)
	}
	return c.Context.Value(key)
}

// openRecovering opens the ordered source of the timestamp index as Query does, with extra index instances after those of
// the selected tables, and returns what it panicked with. A source that opens is released. The selected segments, which
// Query releases also after a panic, are released in both cases.
func openRecovering(ctx context.Context, t *testing.T, f *orderedFixture, tsdb storage.TSDB[*tsTable, option],
	timeRange timestamp.TimeRange, extra ...sidx.SIDX,
) (recovered any) {
	t.Helper()
	segments, err := f.tsdb.SelectSegments(timeRange, true)
	require.NoError(t, err)
	defer func() {
		for _, segment := range segments {
			segment.DecRef()
		}
	}()
	tables := collectTables(segments)
	options := f.options(orderedQuery{index: orderedTimestampIndex, timeRange: timeRange})
	qo := queryOptions{
		TraceQueryOptions: options, schemaTagTypes: map[string]pbv1.ValueType{"strTag": pbv1.ValueTypeStr},
		seriesToEntity: map[common.SeriesID][]*modelv1.TagValue{1: nil},
	}
	instances, req, _, err := f.tr.prepareSIDXStreaming(options, qo, tables)
	require.NoError(t, err)
	defer func() { recovered = recover() }()
	source, err := f.tr.newOrderedTraceSource(ctx, tables, qo, append(instances, extra...), req, 0, tsdb, segments, timeRange)
	require.NoError(t, err)
	source.release(ctx)
	return nil
}

// A panic before the ordered source owns the pinned view leaves no snapshot reference, completion segment or charge behind.
func TestOrderedTraceViewReleasedOnPanic(t *testing.T) {
	// setup returns a fixture of its own, so that what one case leaves behind does not show in another, a range that the
	// next day completes, and a reference to every snapshot of both days.
	setup := func(t *testing.T) (*orderedFixture, timestamp.TimeRange, *heldSnapshots) {
		t.Helper()
		fixture := newViewFixture(t, 4)
		t.Cleanup(fixture.cleanup)
		completed := timestamp.NewInclusiveTimeRange(fixture.boundary.Add(2*time.Hour), fixture.boundary.Add(23*time.Hour+30*time.Minute))
		held := holdSnapshots(t, fixture, timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(47*time.Hour)))
		t.Cleanup(held.release)
		held.requireRefs(t, 2)
		return fixture, completed, held
	}
	requireNothingHeld := func(t *testing.T, lease *countingLease, open *atomic.Int64, held *heldSnapshots) {
		t.Helper()
		require.Zero(t, lease.Used(), "bytes stay charged")
		require.Zero(t, open.Load(), "a completion segment is still open")
		held.requireRefs(t, 2)
	}

	t.Run("while an index snapshot is taken", func(t *testing.T) {
		fixture, completed, held := setup(t)
		var open atomic.Int64
		lease := &countingLease{limit: 1 << 30}
		ctx := query.WithBudgetLease(context.Background(), lease)
		recovered := openRecovering(ctx, t, fixture, countingTSDB{TSDB: fixture.tsdb, open: &open}, completed, panickingSIDX{})
		require.Equal(t, injectedPanic, recovered)
		requireNothingHeld(t, lease, &open, held)
	})

	t.Run("while the index cursor is built", func(t *testing.T) {
		fixture, completed, held := setup(t)
		var open atomic.Int64
		lease := &countingLease{limit: 1 << 30}
		fired := false
		ctx := clockPanicContext{Context: query.WithBudgetLease(context.Background(), lease), fired: &fired}
		recovered := openRecovering(ctx, t, fixture, countingTSDB{TSDB: fixture.tsdb, open: &open}, completed)
		require.Equal(t, injectedPanic, recovered)
		requireNothingHeld(t, lease, &open, held)
	})

	t.Run("at each charge", func(t *testing.T) {
		fixture, completed, held := setup(t)
		var open atomic.Int64
		panicked := 0
		for n := 1; ; n++ {
			calls := 0
			lease := &refusingLease{countingLease: countingLease{limit: 1 << 30}, refuse: func(uint64) bool {
				calls++
				if calls == n {
					panic(injectedPanic)
				}
				return false
			}}
			ctx := query.WithBudgetLease(context.Background(), lease)
			recovered := openRecovering(ctx, t, fixture, countingTSDB{TSDB: fixture.tsdb, open: &open}, completed)
			requireNothingHeld(t, &lease.countingLease, &open, held)
			if recovered == nil {
				break
			}
			require.Equal(t, injectedPanic, recovered)
			panicked++
		}
		require.NotZero(t, panicked, "no panic was injected")
	})
}
