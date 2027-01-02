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

package storage

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

func TestForwardRotation(t *testing.T) {
	t.Run("create a new segment when the time is up", func(t *testing.T) {
		tsdb, c, segCtrl, dfFn := setUpDB(t)
		defer dfFn()
		ts := c.Now().Add(23*time.Hour + time.Second)
		t.Logf("current time: %s", ts.Format(time.RFC3339))
		tsdb.Tick(ts.UnixNano())
		assert.Eventually(t, func() bool {
			segments, _ := segCtrl.segments(context.Background(), false)
			return len(segments) == 2
		}, flags.EventuallyTimeout, time.Millisecond, "wait for the second segment to be created")
	})

	t.Run("no new segment created when the time is not up", func(t *testing.T) {
		tsdb, c, segCtrl, dfFn := setUpDB(t)
		defer dfFn()
		ts := c.Now().Add(22*time.Hour + 59*time.Minute + 59*time.Second)
		t.Logf("current time: %s", ts.Format(time.RFC3339))
		tsdb.Tick(ts.UnixNano())
		assert.Never(t, func() bool {
			segments, _ := segCtrl.segments(context.Background(), false)
			return len(segments) == 2
		}, flags.NeverTimeout, time.Millisecond, "wait for the second segment never to be created")
	})
}

func TestRetention(t *testing.T) {
	t.Run("delete the segment and index when the TTL is up", func(t *testing.T) {
		tsdb, c, segCtrl, dfFn := setUpDB(t, 5) // Use 5-day TTL to avoid early deletion
		defer dfFn()
		ts := c.Now()
		for i := 0; i < 4; i++ {
			ts = ts.Add(23 * time.Hour)

			t.Logf("current time: %s", ts.Format(time.RFC3339))
			c.Set(ts)
			tsdb.Tick(ts.UnixNano())
			expected := i + 2
			require.EventuallyWithTf(t, func(ct *assert.CollectT) {
				segments, _ := segCtrl.segments(context.Background(), false)
				if len(segments) != expected {
					ct.Errorf("expect %d segments, got %d", expected, len(segments))
					tsdb.Tick(ts.UnixNano())
				}
			}, flags.EventuallyTimeout, 500*time.Millisecond, "wait for %d segment to be created", expected)
			// amend the time to the next day
			ts = ts.Add(time.Hour)
		}

		// Verify all 5 segments exist before testing TTL deletion (initial + 4 created)
		require.EventuallyWithTf(t, func(ct *assert.CollectT) {
			segments, _ := segCtrl.segments(context.Background(), false)
			if len(segments) != 5 {
				ct.Errorf("expect 5 segments before TTL test, got %d", len(segments))
			}
		}, flags.EventuallyTimeout, time.Millisecond, "wait for 5 segments to be created")

		// Now test TTL deletion by advancing time beyond the original TTL
		// Move forward enough days to exceed the 5-day TTL we set
		ts = ts.Add(2 * 24 * time.Hour) // Total of 6+ days from the first segment
		t.Logf("current time after TTL advancement: %s", ts.Format(time.RFC3339))
		c.Set(ts)
		tsdb.Tick(ts.UnixNano())

		assert.Eventually(t, func() bool {
			segments, _ := segCtrl.segments(context.Background(), false)
			// Should have fewer than 5 segments as old ones get deleted
			return len(segments) < 5
		}, flags.EventuallyTimeout, time.Millisecond, "wait for old segments to be deleted by TTL")
	})

	t.Run("keep the segment volume stable", func(t *testing.T) {
		tsdb, c, segCtrl, dfFn := setUpDB(t)
		defer dfFn()
		ts := c.Now()
		for i := 0; i < 10; i++ {
			ts = ts.Add(23 * time.Hour)
			c.Set(ts)
			tsdb.Tick(ts.UnixNano())
			ts = ts.Add(time.Hour)
			require.EventuallyWithTf(t, func(ct *assert.CollectT) {
				ss, _ := segCtrl.segments(context.Background(), false)
				defer func() {
					for i := range ss {
						ss[i].DecRef()
					}
				}()
				latest := ss[len(ss)-1]
				if !latest.Contains(ts.UnixNano()) {
					ct.Errorf("expect the last segment %s to contain the time %s", latest, ts.Format(time.RFC3339))
					return
				}
				if tsdb.rotationProcessOn.Load() {
					ct.Errorf("expect the rotation process to be off")
				}
			}, flags.EventuallyTimeout, time.Millisecond, "wait for segment to be created")
			// amend the time to the next day
			c.Set(ts)
			tsdb.Tick(ts.UnixNano())
			require.EventuallyWithTf(t, func(ct *assert.CollectT) {
				ss, _ := segCtrl.segments(context.Background(), false)
				defer func() {
					for i := range ss {
						ss[i].DecRef()
					}
				}()
				if len(ss) > 4 {
					ct.Errorf("expect the segment number never to exceed 4, got %d", len(ss))
					return
				}
				if tsdb.rotationProcessOn.Load() {
					ct.Errorf("expect the rotation process to be off")
				}
			}, flags.EventuallyTimeout, time.Millisecond, "wait for the segment number never to exceed 4")
		}
	})
}

// A group update changes the TTL of an open database. Retention must follow the new TTL, not the one it was opened with.
func TestRetentionFollowsTTLUpdate(t *testing.T) {
	for _, tc := range []struct {
		name     string
		openTTL  int
		newTTL   uint32
		wantKept bool
	}{
		{name: "a longer TTL keeps the segment", openTTL: 3, newTTL: 30, wantKept: true},
		{name: "a shorter TTL removes the segment", openTTL: 30, newTTL: 3, wantKept: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, c, segCtrl, dfFn := setUpDB(t, tc.openTTL)
			defer dfFn()
			segmentDir := segCtrl.copySegments()[0].location
			db.UpdateOptions(&commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 1},
				Ttl:             &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: tc.newTTL},
			})

			ts := c.Now().AddDate(0, 0, 10).UnixNano()
			db.tsEventCh <- ts
			// The worker takes the second event only after the retention run of the first one is done.
			db.tsEventCh <- ts

			if tc.wantKept {
				require.DirExists(t, segmentDir)
			} else {
				require.NoDirExists(t, segmentDir)
			}
		})
	}
}

func setUpDB(t *testing.T, ttlDays ...int) (*database[*MockTSTable, any], timestamp.MockClock, *segmentController[*MockTSTable, any], func()) {
	dir, defFn := test.Space(require.New(t))

	ttl := 3
	if len(ttlDays) > 0 {
		ttl = ttlDays[0]
	}

	TSDBOpts := TSDBOpts[*MockTSTable, any]{
		RootLease:       staticTestLease{},
		Location:        dir,
		SegmentInterval: IntervalRule{Unit: DAY, Num: 1},
		TTL:             IntervalRule{Unit: DAY, Num: ttl},
		ShardNum:        1,
		TSTableCreator:  MockTSTableCreator,
	}
	ctx := context.Background()
	mc := timestamp.NewMockClock()
	ts, err := time.ParseInLocation("2006-01-02 15:04:05", "2024-05-01 00:00:00", time.Local)
	require.NoError(t, err)
	mc.Set(ts)
	ctx = timestamp.SetClock(ctx, mc)

	sc := NewServiceCache()
	tsdb, err := OpenTSDB(ctx, TSDBOpts, sc, group)
	require.NoError(t, err)
	seg, err := tsdb.CreateSegmentIfNotExist(ts)
	require.NoError(t, err)
	defer seg.DecRef()

	db := tsdb.(*database[*MockTSTable, any])
	// copySegments takes no reference, so retention can remove the directory of the segment.
	require.Len(t, db.segmentController.copySegments(), 1)
	return db, mc, db.segmentController, func() {
		tsdb.Close()
		defFn()
	}
}

type MockTSTable struct{}

func (m *MockTSTable) Close() error {
	return nil
}

func (m *MockTSTable) Collect(_ Metrics) {}

func (m *MockTSTable) TakeFileSnapshot(_ string) (bool, error) {
	return true, nil
}

var MockTSTableCreator = func(_ fs.FileSystem, _ string, _ common.Position,
	_ *logger.Logger, _ timestamp.TimeRange, _, _ any,
) (*MockTSTable, error) {
	return &MockTSTable{}, nil
}

type SnapshotMockTSTable struct{}

func (m *SnapshotMockTSTable) Close() error { return nil }

func (m *SnapshotMockTSTable) Collect(_ Metrics) {}

func (m *SnapshotMockTSTable) TakeFileSnapshot(_ string) (bool, error) {
	return true, nil
}

var SnapshotMockTSTableCreator = func(_ fs.FileSystem, _ string, _ common.Position,
	_ *logger.Logger, _ timestamp.TimeRange, _, _ any,
) (*SnapshotMockTSTable, error) {
	return &SnapshotMockTSTable{}, nil
}

type MockMetrics struct{}

func (m *MockMetrics) DeleteAll() {}

func (m *MockMetrics) Factory() observability.Factory {
	return nil
}

var MockMetricsCreator = func(_ common.Position) Metrics { return &MockMetrics{} }

func TestRotationDisabled(t *testing.T) {
	t.Run("rotation should not create segments when disabled", func(t *testing.T) {
		dir, defFn := test.Space(require.New(t))
		defer defFn()

		TSDBOpts := TSDBOpts[*MockTSTable, any]{
			RootLease:       staticTestLease{},
			Location:        dir,
			SegmentInterval: IntervalRule{Unit: DAY, Num: 3},
			TTL:             IntervalRule{Unit: DAY, Num: 30},
			ShardNum:        1,
			TSTableCreator:  MockTSTableCreator,
			DisableRotation: true,
		}
		ctx := context.Background()
		mc := timestamp.NewMockClock()
		// 2024-05-02 is day 19845 since the Unix epoch which is divisible by 3,
		// so it lies on the 3-day epoch-aligned grid produced by
		// IntervalRule.Standard. Picking an aligned day keeps the assertions
		// simple: 6 consecutive days collapse into exactly two 3-day segments.
		ts, err := time.ParseInLocation("2006-01-02 15:04:05", "2024-05-02 00:00:00", time.UTC)
		require.NoError(t, err)
		mc.Set(ts)
		ctx = timestamp.SetClock(ctx, mc)

		sc := NewServiceCache()
		tsdb, err := OpenTSDB(ctx, TSDBOpts, sc, group)
		require.NoError(t, err)
		defer tsdb.Close()

		// Create initial segment for day 1
		seg, err := tsdb.CreateSegmentIfNotExist(ts)
		require.NoError(t, err)
		seg.DecRef()

		db := tsdb.(*database[*MockTSTable, any])
		segCtrl := db.segmentController

		// Simulate data arriving day by day for 6 days (mimicking lifecycle migration).
		// Day 1 (05-02): already in segment [05-02, 05-05)
		// Day 2 (05-03): still in [05-02, 05-05)
		// Day 3 (05-04): still in [05-02, 05-05)
		// Day 4 (05-05): need new segment [05-05, 05-08)
		for day := 0; day < 6; day++ {
			dayTime := ts.AddDate(0, 0, day)
			mc.Set(dayTime)
			// Simulate what migration does: CreateSegmentIfNotExist then Tick
			seg, segErr := tsdb.CreateSegmentIfNotExist(dayTime)
			require.NoError(t, segErr)
			seg.DecRef()
			// Tick with max timestamp near end of day (like migration does with ctx.MaxTimestamp)
			maxTS := dayTime.Add(23*time.Hour + 59*time.Minute + 59*time.Second)
			tsdb.Tick(maxTS.UnixNano())
		}

		// Verify: only 2 segments created, both on the 3-day epoch-aligned grid.
		segments, _ := segCtrl.segments(context.Background(), false)
		defer func() {
			for i := range segments {
				segments[i].DecRef()
			}
		}()
		require.Equal(t, 2, len(segments), "expected 2 segments for 6 days with 3-day interval")

		// First segment: [05-02, 05-05)
		assert.Equal(t, "2024-05-02 00:00:00", segments[0].Start.UTC().Format("2006-01-02 15:04:05"))
		assert.Equal(t, "2024-05-05 00:00:00", segments[0].End.UTC().Format("2006-01-02 15:04:05"))

		// Second segment: [05-05, 05-08)
		assert.Equal(t, "2024-05-05 00:00:00", segments[1].Start.UTC().Format("2006-01-02 15:04:05"))
		assert.Equal(t, "2024-05-08 00:00:00", segments[1].End.UTC().Format("2006-01-02 15:04:05"))
	})
}

func TestTickRejectsZeroTimestamp(t *testing.T) {
	logger.Init(logger.Logging{
		Env:   "dev",
		Level: flags.LogLevel,
	})

	dir, defFn := test.Space(require.New(t))
	defer defFn()

	opts := TSDBOpts[*MockTSTable, any]{
		RootLease:       staticTestLease{},
		Location:        dir,
		SegmentInterval: IntervalRule{Unit: DAY, Num: 1},
		TTL:             IntervalRule{Unit: DAY, Num: 7},
		ShardNum:        1,
		TSTableCreator:  MockTSTableCreator,
	}

	ctx := context.Background()
	mc := timestamp.NewMockClock()
	ts, err := time.ParseInLocation("2006-01-02 15:04:05", "2024-05-01 00:00:00", time.Local)
	require.NoError(t, err)
	mc.Set(ts)
	ctx = timestamp.SetClock(ctx, mc)

	tsdb, err := OpenTSDB(ctx, opts, NewServiceCache(), group)
	require.NoError(t, err)
	defer tsdb.Close()

	db := tsdb.(*database[*MockTSTable, any])

	// Tick with a valid timestamp to set latestTickTime
	validTS := ts.UnixNano()
	tsdb.Tick(validTS)
	require.Equal(t, validTS, db.latestTickTime.Load(), "valid tick should update latestTickTime")

	// Tick with zero should be rejected and not update latestTickTime
	tsdb.Tick(0)
	require.Equal(t, validTS, db.latestTickTime.Load(), "Tick(0) should not update latestTickTime")

	// Tick with negative should also be rejected
	tsdb.Tick(-1)
	require.Equal(t, validTS, db.latestTickTime.Load(), "Tick(-1) should not update latestTickTime")
}

// The rotation scan must not reopen an idle-closed segment: it only needs the open ones, and reopening undid the idle
// reclaimer on every tick (lastAccessed stays stale) while holding the controller lock across the reopen I/O.
func TestRotationScanLeavesIdleClosedSegmentClosed(t *testing.T) {
	tsdb, c, segCtrl, dfFn := setUpDB(t)
	defer dfFn()
	segments, err := segCtrl.segments(context.Background(), false)
	require.NoError(t, err)
	require.Len(t, segments, 1)
	idle := segments[0]
	// setUpDB and the lookup above pin the segment; release every pin so it is dormant and reclaimable.
	for atomic.LoadInt32(&idle.refCount) > 0 {
		idle.DecRef()
	}
	idle.lastAccessed.Store(time.Now().Add(-time.Hour).UnixNano())
	require.Equal(t, 1, segCtrl.closeIdleSegments())
	idle.mu.RLock()
	require.Nil(t, idle.index, "precondition: the segment is idle-closed")
	idle.mu.RUnlock()

	// The tick creates the next segment, which proves the rotation scan ran.
	tsdb.Tick(c.Now().Add(23*time.Hour + time.Second).UnixNano())
	require.Eventually(t, func() bool {
		ss, _ := segCtrl.segments(context.Background(), false)
		return len(ss) == 2
	}, flags.EventuallyTimeout, time.Millisecond, "wait for the rotation scan to create the second segment")

	idle.mu.RLock()
	defer idle.mu.RUnlock()
	require.Nil(t, idle.index, "the rotation scan must not reopen a segment nobody uses")
}

// A write into an existing segment must not queue behind the controller's writer lock path: while a reader holds the
// shared lock (for example a query reopening an idle segment), CreateSegmentIfNotExist for a covered timestamp returns.
func TestCreateSegmentForExistingSegmentDoesNotBlockOnReaders(t *testing.T) {
	tsdb, c, segCtrl, dfFn := setUpDB(t)
	defer dfFn()

	segCtrl.RLock()
	done := make(chan error, 1)
	go func() {
		seg, err := tsdb.CreateSegmentIfNotExist(c.Now())
		if err == nil {
			seg.DecRef()
		}
		done <- err
	}()
	select {
	case err := <-done:
		segCtrl.RUnlock()
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		segCtrl.RUnlock()
		t.Fatal("CreateSegmentIfNotExist for an existing segment blocked behind a reader holding the controller lock")
	}
}
