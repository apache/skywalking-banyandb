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
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
	_ "time/tzdata" // The tests must not depend on the time zones installed on the host.

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

func mustLoadLocation(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	require.NoError(t, err)
	return loc
}

// inHalfOpenRange is the invariant of a segment: start <= ts < end. TimeRange.Contains is not used on purpose, because it
// reports that an empty range [s, s) contains s.
func inHalfOpenRange(start, end, ts time.Time) bool {
	return !ts.Before(start) && ts.Before(end)
}

// TestHourSegmentAlignmentSingapore checks one timestamp. Singapore was at UTC+07:30 on 1970-01-01, the
// origin of the grid, and has been at UTC+08:00 since 1982.
func TestHourSegmentAlignmentSingapore(t *testing.T) {
	loc := mustLoadLocation(t, "Asia/Singapore")
	rule := IntervalRule{Unit: HOUR, Num: 2}
	ts := time.Date(2026, 1, 1, 10, 30, 0, 0, loc)

	start := rule.Standard(ts)
	end := rule.NextTime(start)
	t.Logf("timestamp %s, segment [%s, %s)", ts.Format(time.RFC3339), start.Format(time.RFC3339), end.Format(time.RFC3339))
	assert.Truef(t, inHalfOpenRange(start, end, ts), "%s is not in [%s, %s)",
		ts.Format(time.RFC3339), start.Format(time.RFC3339), end.Format(time.RFC3339))
}

// TestIntervalRule_HourAlignment_ContainsTimestamp checks every full hour of a day, the nanosecond before it and the one
// after it, and the half hour. The full hours include every boundary of the tested intervals.
func TestIntervalRule_HourAlignment_ContainsTimestamp(t *testing.T) {
	for _, c := range []struct {
		zone string
		day  string // The first instant of the 24 hours to check.
	}{
		{"UTC", "2026-01-01T00:00:00Z"},
		{"Asia/Kolkata", "2026-01-01T00:00:00+05:30"},
		{"Etc/GMT-8", "2026-01-01T00:00:00+08:00"}, // The offset of Singapore, but also in 1970.
		{"Asia/Singapore", "2026-01-01T00:00:00+08:00"},
		{"America/New_York", "2026-01-15T00:00:00-05:00"}, // Winter: the offset of 1970-01-01.
		{"America/New_York", "2026-07-15T00:00:00-04:00"}, // Summer.
		{"America/New_York", "2026-03-08T00:00:00-05:00"}, // 02:00 to 03:00 is skipped.
		{"America/New_York", "2026-11-01T00:00:00-04:00"}, // 01:00 to 02:00 is repeated.
		{"Europe/London", "2026-01-15T00:00:00Z"},         // Winter. 1970-01-01 was at UTC+01:00.
		{"Europe/Berlin", "2026-10-25T00:00:00+02:00"},    // 02:00 to 03:00 is repeated.
	} {
		for _, num := range []int{1, 2, 3, 6, 12, 24} {
			t.Run(fmt.Sprintf("%s/%s/%dh", c.zone, c.day[:10], num), func(t *testing.T) {
				rule := IntervalRule{Unit: HOUR, Num: num}
				day, err := time.Parse(time.RFC3339, c.day)
				require.NoError(t, err)
				day = day.In(mustLoadLocation(t, c.zone))

				var checked, wrong int
				var first string
				for hour := range 24 {
					for _, offset := range []time.Duration{-time.Nanosecond, 0, time.Nanosecond, 30 * time.Minute} {
						ts := day.Add(time.Duration(hour)*time.Hour + offset)
						start := rule.Standard(ts)
						end := rule.NextTime(start)
						checked++
						if inHalfOpenRange(start, end, ts) {
							continue
						}
						wrong++
						if first == "" {
							first = fmt.Sprintf("%s got [%s, %s)", ts.Format(time.RFC3339Nano), start.Format(time.RFC3339), end.Format(time.RFC3339))
						}
					}
				}
				assert.Zerof(t, wrong, "%d of %d timestamps are outside of their segment, the first: %s", wrong, checked, first)
			})
		}
	}
}

// hourWrites are the arrival times used by the segment tests: a write every ten minutes over four hours.
func hourWrites(from time.Time) []time.Time {
	writes := make([]time.Time, 0, 24)
	for i := range 24 {
		writes = append(writes, from.Add(time.Duration(i)*10*time.Minute))
	}
	return writes
}

// TestCreateSegment_HourInterval_FirstWrite creates a single segment in an empty controller.
func TestCreateSegment_HourInterval_FirstWrite(t *testing.T) {
	for _, zone := range []string{"UTC", "Asia/Kolkata", "Etc/GMT-8", "Asia/Singapore"} {
		t.Run(zone, func(t *testing.T) {
			sc, _, cleanup := newAlignmentTestController(t, IntervalRule{Unit: HOUR, Num: 2})
			defer cleanup()
			defer sc.close()
			ts := time.Date(2026, 1, 1, 10, 30, 0, 0, mustLoadLocation(t, zone))

			seg, err := sc.createSegment(ts)
			require.NoError(t, err)
			defer seg.DecRef()
			t.Logf("timestamp %s, segment %s %s", ts.Format(time.RFC3339), seg.suffix, seg.GetTimeRange())
			assert.Truef(t, inHalfOpenRange(seg.Start, seg.End, ts), "%s is not in %s", ts.Format(time.RFC3339), seg.GetTimeRange())

			selected, err := sc.selectSegments(timestamp.NewInclusiveTimeRange(ts, ts), true)
			require.NoError(t, err)
			for _, s := range selected {
				defer s.DecRef()
			}
			assert.Lenf(t, selected, 1, "a query for %s must find the segment it was written to", ts.Format(time.RFC3339))
		})
	}
}

// TestCreateSegment_HourInterval_ContinuousWrites writes in time order to a controller without the rotation task, which
// TestTSDB_HourInterval_WritesWithRotation covers.
func TestCreateSegment_HourInterval_ContinuousWrites(t *testing.T) {
	for _, c := range []struct {
		zone string
		num  int
	}{
		{"UTC", 2},
		{"Asia/Kolkata", 2},
		{"Etc/GMT-8", 2},
		{"Asia/Singapore", 1},
		{"Asia/Singapore", 2},
	} {
		t.Run(fmt.Sprintf("%s/%dh", c.zone, c.num), func(t *testing.T) {
			sc, _, cleanup := newAlignmentTestController(t, IntervalRule{Unit: HOUR, Num: c.num})
			defer cleanup()
			defer sc.close()
			from := time.Date(2026, 1, 1, 9, 0, 0, 0, mustLoadLocation(t, c.zone))
			checkWrites(t, hourWrites(from), func(ts time.Time) (timestamp.TimeRange, func(), error) {
				seg, err := sc.createSegment(ts)
				if err != nil {
					return timestamp.TimeRange{}, nil, err
				}
				return seg.GetTimeRange(), seg.DecRef, nil
			})
		})
	}
}

// TestTSDB_HourInterval_WritesWithRotation writes through the public API with the rotation task running, as a hot node
// does. If next is set, the first write is in the last hour of its segment, and the task must create the one that follows.
func TestTSDB_HourInterval_WritesWithRotation(t *testing.T) {
	require.NoError(t, logger.Init(logger.Logging{Env: "test", Level: "info"}))
	for _, c := range []struct {
		zone, first, next string
	}{
		{"UTC", "2026-01-01 09:00", "10:00"},
		{"UTC", "2026-01-01 10:30", ""},
		{"Etc/GMT-8", "2026-01-01 10:30", ""},
		{"Asia/Singapore", "2026-01-01 09:00", "10:00"},
		{"Asia/Singapore", "2026-01-01 10:30", ""},
		{"America/New_York", "2026-03-08 01:30", "03:00"},
		{"Australia/Lord_Howe", "2026-10-04 01:45", "02:30"},
	} {
		t.Run(c.zone+"/"+c.first, func(t *testing.T) {
			loc := mustLoadLocation(t, c.zone)
			first, err := time.ParseInLocation("2006-01-02 15:04", c.first, loc)
			require.NoError(t, err)
			writes := hourWrites(first)
			// The rotation task converts event times to the local time zone.
			former := time.Local
			time.Local = writes[0].Location()
			defer func() { time.Local = former }()
			clock := timestamp.NewMockClock()
			clock.Set(writes[0])
			tsdb, err := OpenTSDB(timestamp.SetClock(context.Background(), clock), TSDBOpts[*MockTSTable, any]{
				RootLease:       staticTestLease{},
				Location:        t.TempDir(),
				SegmentInterval: IntervalRule{Unit: HOUR, Num: 2},
				TTL:             IntervalRule{Unit: DAY, Num: 3},
				ShardNum:        1,
				TSTableCreator:  MockTSTableCreator,
			}, NewServiceCache(), group)
			require.NoError(t, err)
			defer func() { assert.NoError(t, tsdb.Close()) }()
			db := tsdb.(*database[*MockTSTable, any])
			events := db.tsEventCh
			checkWrites(t, writes, func(ts time.Time) (timestamp.TimeRange, func(), error) {
				seg, createErr := tsdb.CreateSegmentIfNotExist(ts)
				if createErr != nil {
					return timestamp.TimeRange{}, nil, createErr
				}
				// Tick drops an event while the task is busy. Sending it twice instead waits until it was handled once.
				events <- ts.UnixNano()
				events <- ts.UnixNano()
				if ts.Equal(first) && c.next != "" {
					segments := db.segmentController.copySegments()
					if assert.Len(t, segments, 2) {
						assert.Equal(t, c.next, segments[1].Start.In(loc).Format("15:04"))
						assert.True(t, segments[1].Start.Equal(segments[0].End))
					}
				}
				return seg.GetTimeRange(), seg.DecRef, nil
			})
		})
	}
}

// TestParseSegmentTime_HourAlignment_RoundTrip reads back the name of every segment of 2026. A restart gets the start of a
// segment from the name of its directory.
func TestParseSegmentTime_HourAlignment_RoundTrip(t *testing.T) {
	former := time.Local
	defer func() { time.Local = former }()
	for _, zone := range []string{
		"UTC", "Asia/Singapore", "America/New_York", "America/Havana", "Europe/London", "Europe/Berlin",
		"Australia/Lord_Howe", // The clocks move by 30 minutes.
		"Antarctica/Troll",    // The clocks move by two hours.
	} {
		time.Local = mustLoadLocation(t, zone)
		for _, num := range []int{1, 2, 3, 5, 24} {
			rule := IntervalRule{Unit: HOUR, Num: num}
			start := rule.Standard(time.Date(2026, 1, 1, 0, 0, 0, 0, time.Local))
			for ; start.Year() < 2027; start = rule.NextTime(start) {
				got, err := parseSegmentTime(start.Format(hourFormat), HOUR)
				require.NoError(t, err)
				assert.Truef(t, got.Equal(start), "%s/%dh: the segment at %s is read back as %s", zone, num, start, got)
			}
		}
	}
}

// TestOpen_HourInterval_RepeatedHour restarts a node whose segment starts in an hour that the clocks repeat. The name of
// the directory stands for two instants, and the segment must keep its range.
func TestOpen_HourInterval_RepeatedHour(t *testing.T) {
	former := time.Local
	time.Local = mustLoadLocation(t, "Europe/Berlin")
	defer func() { time.Local = former }()
	sc, _, cleanup := newAlignmentTestController(t, IntervalRule{Unit: HOUR, Num: 2})
	defer cleanup()
	defer sc.close()
	first, err := time.Parse(time.RFC3339, "2026-10-25T02:30:00+02:00")
	require.NoError(t, err)
	created, err := sc.create(context.Background(), first.In(time.Local))
	require.NoError(t, err)
	want := created.GetTimeRange()
	require.Truef(t, inHalfOpenRange(want.Start, want.End, first), "%s is not in %s", first, want)

	sc.close()
	sc.closed = false
	require.NoError(t, sc.open(context.Background()))
	require.Len(t, sc.lst, 1)
	got := sc.lst[0].GetTimeRange()
	assert.Truef(t, got.Start.Equal(want.Start) && got.End.Equal(want.End), "%s was %s before the restart", got, want)
}

// checkWrites creates or looks up the segment of every timestamp, and stops at the first panic. A panic is reported with
// its stack trace instead of ending the test binary, so that the other cases still run.
func checkWrites(t *testing.T, writes []time.Time, segmentOf func(time.Time) (timestamp.TimeRange, func(), error)) {
	t.Helper()
	for _, ts := range writes {
		var tr timestamp.TimeRange
		var release func()
		var err error
		if !assert.NotPanicsf(t, func() { tr, release, err = segmentOf(ts) }, "creating the segment of %s", ts.Format(time.RFC3339)) {
			return
		}
		require.NoError(t, err)
		release()
		t.Logf("timestamp %s, segment %s", ts.Format(time.RFC3339), tr)
		assert.Truef(t, tr.Start.Before(tr.End), "segment %s is empty or inverted", tr)
		assert.Truef(t, inHalfOpenRange(tr.Start, tr.End, ts), "%s is not in %s", ts.Format(time.RFC3339), tr)
	}
}

// TestOpen_HourInterval_LegacyEmptySegment opens a segment [10:00, 10:00) that the former alignment left on disk. Queries
// still select it, writes to its hours fail without a panic, and the segments next to it are writable.
func TestOpen_HourInterval_LegacyEmptySegment(t *testing.T) {
	former := time.Local
	time.Local = mustLoadLocation(t, "Asia/Singapore")
	defer func() { time.Local = former }()
	require.NoError(t, logger.Init(logger.Logging{Env: "test", Level: "info"}))
	location := t.TempDir()
	open := func() TSDB[*MockTSTable, any] {
		tsdb, err := OpenTSDB(context.Background(), TSDBOpts[*MockTSTable, any]{
			RootLease:        staticTestLease{},
			Location:         location,
			SegmentInterval:  IntervalRule{Unit: HOUR, Num: 2},
			TTL:              IntervalRule{Unit: DAY, Num: 3},
			ShardNum:         1,
			TSTableCreator:   MockTSTableCreator,
			DisableRetention: true,
		}, NewServiceCache(), group)
		require.NoError(t, err)
		return tsdb
	}
	at := func(hour, minute int) time.Time { return time.Date(2026, 1, 1, hour, minute, 0, 0, time.Local) }
	legacy := at(10, 0)

	tsdb := open()
	for _, ts := range []time.Time{at(8, 0), legacy} {
		seg, err := tsdb.CreateSegmentIfNotExist(ts)
		require.NoError(t, err)
		seg.DecRef()
	}
	require.NoError(t, tsdb.Close())
	segPath := filepath.Join(location, "seg-2026010110")
	metaPath := filepath.Join(segPath, metadataFilename)
	data, err := json.Marshal(SegmentMetadata{Version: currentVersion, EndTime: legacy.Format(time.RFC3339Nano)})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(metaPath, data, FilePerm))
	dir, err := os.Stat(segPath)
	require.NoError(t, err)

	for _, pass := range []string{"first open", "reopen"} {
		tsdb = open()
		for _, c := range []struct {
			ts    time.Time
			start time.Time // Zero if the write must fail.
		}{
			{ts: legacy.Add(-time.Nanosecond), start: at(8, 0)},
			{ts: legacy},
			{ts: legacy.Add(time.Nanosecond)},
			{ts: at(10, 30)},
			{ts: at(12, 0).Add(-time.Nanosecond)},
			{ts: at(12, 0), start: at(12, 0)},
		} {
			name := pass + " " + c.ts.Format(time.RFC3339Nano)
			var seg Segment[*MockTSTable, any]
			var createErr error
			require.NotPanics(t, func() { seg, createErr = tsdb.CreateSegmentIfNotExist(c.ts) }, name)
			if createErr == nil {
				tr := seg.GetTimeRange()
				seg.DecRef()
				assert.Truef(t, inHalfOpenRange(tr.Start, tr.End, c.ts), "%s: written to %s", name, tr)
				assert.Truef(t, tr.Start.Equal(c.start), "%s: written to %s", name, tr)
				continue
			}
			assert.Truef(t, c.start.IsZero(), "%s: %v", name, createErr)
			assert.ErrorContains(t, createErr, "invalid range", name)
		}
		// Rows written at 10:00 are in the empty segment.
		segments, selectErr := tsdb.SelectSegments(timestamp.NewInclusiveTimeRange(at(9, 0), legacy), true)
		require.NoError(t, selectErr)
		assert.Len(t, segments, 2, pass)
		for _, seg := range segments {
			seg.DecRef()
		}
		require.NoError(t, tsdb.Close())

		got, readErr := os.ReadFile(metaPath)
		require.NoError(t, readErr)
		assert.Equal(t, string(data), string(got), pass)
		after, statErr := os.Stat(segPath)
		require.NoError(t, statErr)
		assert.True(t, os.SameFile(dir, after), pass)
	}
}

// TestCreateSegment_AfterIntervalChange creates a segment next to the ones of the former interval, whose ends can be off the
// new grid. The segment must contain its timestamp and stay in the gap, also after a restart.
func TestCreateSegment_AfterIntervalChange(t *testing.T) {
	former := time.Local
	time.Local = time.UTC
	defer func() { time.Local = former }()
	at := func(day, hour int) time.Time { return time.Date(2026, 1, day, hour, 0, 0, 0, time.UTC) }
	for _, c := range []struct {
		ts, start, end time.Time
		name           string
		stored         []time.Time
		unit           IntervalUnit
		from, to       int
	}{
		{name: "increase/before", unit: HOUR, from: 1, to: 3, stored: []time.Time{at(1, 10)}, ts: at(1, 10).Add(-time.Nanosecond), start: at(1, 9), end: at(1, 10)},
		{name: "increase/at the end", unit: HOUR, from: 1, to: 3, stored: []time.Time{at(1, 10)}, ts: at(1, 11), start: at(1, 11), end: at(1, 12)},
		{name: "increase/after", unit: HOUR, from: 1, to: 3, stored: []time.Time{at(1, 10)}, ts: at(1, 12).Add(-time.Nanosecond), start: at(1, 11), end: at(1, 12)},
		{name: "increase/next bucket", unit: HOUR, from: 1, to: 3, stored: []time.Time{at(1, 10)}, ts: at(1, 12), start: at(1, 12), end: at(1, 15)},
		{name: "increase/between", unit: HOUR, from: 1, to: 6, stored: []time.Time{at(1, 7), at(1, 10)}, ts: at(1, 8), start: at(1, 8), end: at(1, 10)},
		{name: "increase/after both", unit: HOUR, from: 1, to: 6, stored: []time.Time{at(1, 7), at(1, 10)}, ts: at(1, 11), start: at(1, 11), end: at(1, 12)},
		{name: "decrease/before", unit: HOUR, from: 3, to: 2, stored: []time.Time{at(1, 3)}, ts: at(1, 2), start: at(1, 2), end: at(1, 3)},
		{name: "decrease/at the end", unit: HOUR, from: 3, to: 2, stored: []time.Time{at(1, 0)}, ts: at(1, 3), start: at(1, 3), end: at(1, 4)},
		{name: "decrease/next bucket", unit: HOUR, from: 3, to: 2, stored: []time.Time{at(1, 0)}, ts: at(1, 4), start: at(1, 4), end: at(1, 6)},
		{name: "days/increase", unit: DAY, from: 1, to: 3, stored: []time.Time{at(2, 0)}, ts: at(3, 5), start: at(3, 0), end: at(4, 0)},
		{name: "days/decrease", unit: DAY, from: 3, to: 2, stored: []time.Time{at(1, 0)}, ts: at(4, 0), start: at(4, 0), end: at(5, 0)},
	} {
		t.Run(c.name, func(t *testing.T) {
			sc, _, cleanup := newAlignmentTestController(t, IntervalRule{Unit: c.unit, Num: c.from})
			defer cleanup()
			defer sc.close()
			for _, ts := range c.stored {
				_, err := sc.create(context.Background(), ts)
				require.NoError(t, err)
			}
			unit := commonv1.IntervalRule_UNIT_HOUR
			if c.unit == DAY {
				unit = commonv1.IntervalRule_UNIT_DAY
			}
			sc.updateOptions(&commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: &commonv1.IntervalRule{Unit: unit, Num: uint32(c.to)},
				Ttl:             &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 60},
			})

			seg, err := sc.create(context.Background(), c.ts)
			require.NoError(t, err)
			assert.Truef(t, inHalfOpenRange(seg.Start, seg.End, c.ts), "%s is not in %s", c.ts, seg.GetTimeRange())
			sc.close()
			sc.closed = false
			require.NoError(t, sc.open(context.Background()))
			require.Len(t, sc.lst, len(c.stored)+1)
			for i := 1; i < len(sc.lst); i++ {
				assert.Falsef(t, sc.lst[i-1].End.After(sc.lst[i].Start), "%s overlaps %s", sc.lst[i-1].GetTimeRange(), sc.lst[i].GetTimeRange())
			}
			seg = sc.findContaining(c.ts)
			require.NotNil(t, seg)
			assert.Truef(t, seg.Start.Equal(c.start) && seg.End.Equal(c.end), "%s is not [%s, %s)", seg.GetTimeRange(), c.start, c.end)
		})
	}
}

// TestTSDB_HourInterval_RotationAfterIntervalChange changes the interval of a running node. The rotation task must create the
// segment that follows the latest one, which ends off the new grid, and later writes must use it.
func TestTSDB_HourInterval_RotationAfterIntervalChange(t *testing.T) {
	former := time.Local
	time.Local = time.UTC
	defer func() { time.Local = former }()
	require.NoError(t, logger.Init(logger.Logging{Env: "test", Level: "info"}))
	at := func(hour, minute int) time.Time { return time.Date(2026, 1, 1, hour, minute, 0, 0, time.UTC) }
	for _, c := range []struct {
		event, write, start, end time.Time
		from                     int
		to                       uint32
	}{
		{from: 1, to: 3, event: at(10, 30), write: at(11, 30), start: at(11, 0), end: at(12, 0)},
		{from: 3, to: 2, event: at(2, 30), write: at(3, 30), start: at(3, 0), end: at(4, 0)},
	} {
		t.Run(fmt.Sprintf("%dh to %dh", c.from, c.to), func(t *testing.T) {
			clock := timestamp.NewMockClock()
			clock.Set(c.event)
			tsdb, err := OpenTSDB(timestamp.SetClock(context.Background(), clock), TSDBOpts[*MockTSTable, any]{
				RootLease:       staticTestLease{},
				Location:        t.TempDir(),
				SegmentInterval: IntervalRule{Unit: HOUR, Num: c.from},
				TTL:             IntervalRule{Unit: DAY, Num: 3},
				ShardNum:        1,
				TSTableCreator:  MockTSTableCreator,
			}, NewServiceCache(), group)
			require.NoError(t, err)
			defer func() { assert.NoError(t, tsdb.Close()) }()
			seg, err := tsdb.CreateSegmentIfNotExist(c.event)
			require.NoError(t, err)
			seg.DecRef()
			tsdb.UpdateOptions(&commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_HOUR, Num: c.to},
				Ttl:             &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 3},
			})

			db := tsdb.(*database[*MockTSTable, any])
			// The task has handled the first event when it takes the second one.
			db.tsEventCh <- c.event.UnixNano()
			db.tsEventCh <- c.event.UnixNano()
			segments := db.segmentController.copySegments()
			require.Len(t, segments, 2)
			got := segments[1].GetTimeRange()
			assert.Truef(t, got.Start.Equal(c.start) && got.End.Equal(c.end), "%s is not [%s, %s)", got, c.start, c.end)

			seg, err = tsdb.CreateSegmentIfNotExist(c.write)
			require.NoError(t, err)
			defer seg.DecRef()
			assert.Equal(t, got, seg.GetTimeRange())
		})
	}
}

// TestOpen_HourInterval_LegacyRepeatedHour opens a segment [01:00 EDT, 01:00 EST) that the former alignment left on disk. Both
// ends have the same directory name. The segment stays usable, and writes to the second 01:00 hour fail without a panic.
func TestOpen_HourInterval_LegacyRepeatedHour(t *testing.T) {
	former := time.Local
	time.Local = mustLoadLocation(t, "America/New_York")
	defer func() { time.Local = former }()
	require.NoError(t, logger.Init(logger.Logging{Env: "test", Level: "info"}))
	location := t.TempDir()
	open := func() TSDB[*MockTSTable, any] {
		tsdb, err := OpenTSDB(context.Background(), TSDBOpts[*MockTSTable, any]{
			RootLease:        staticTestLease{},
			Location:         location,
			SegmentInterval:  IntervalRule{Unit: HOUR, Num: 1},
			TTL:              IntervalRule{Unit: DAY, Num: 3},
			ShardNum:         1,
			TSTableCreator:   MockTSTableCreator,
			DisableRetention: true,
		}, NewServiceCache(), group)
		require.NoError(t, err)
		return tsdb
	}
	start := time.Date(2026, 11, 1, 0, 0, 0, 0, time.Local).Add(time.Hour)
	end := start.Add(time.Hour)
	require.Equal(t, start.Format(hourFormat), end.Format(hourFormat))

	tsdb := open()
	seg, err := tsdb.CreateSegmentIfNotExist(start)
	require.NoError(t, err)
	seg.DecRef()
	require.NoError(t, tsdb.Close())
	metaPath := filepath.Join(location, "seg-2026110101", metadataFilename)
	data, err := json.Marshal(SegmentMetadata{Version: currentVersion, EndTime: end.Format(time.RFC3339Nano)})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(metaPath, data, FilePerm))

	for _, pass := range []string{"first open", "reopen"} {
		tsdb = open()
		// The rotation task asks for the segment at the end of the latest one.
		if pass == "first open" {
			db := tsdb.(*database[*MockTSTable, any])
			db.tsEventCh <- end.Add(-time.Minute).UnixNano()
			db.tsEventCh <- end.Add(-time.Minute).UnixNano()
			require.Len(t, db.segmentController.copySegments(), 1)
		}
		for _, c := range []struct {
			ts    time.Time
			start time.Time // Zero if the write must fail.
		}{
			{ts: start.Add(-time.Nanosecond), start: start.Add(-time.Hour)},
			{ts: start, start: start},
			{ts: end.Add(-time.Nanosecond), start: start},
			{ts: end},
			{ts: end.Add(30 * time.Minute)},
			{ts: end.Add(time.Hour - time.Nanosecond)},
			{ts: end.Add(time.Hour), start: end.Add(time.Hour)},
		} {
			name := pass + " " + c.ts.Format(time.RFC3339Nano)
			var createErr error
			require.NotPanics(t, func() { seg, createErr = tsdb.CreateSegmentIfNotExist(c.ts) }, name)
			if c.start.IsZero() {
				assert.ErrorContains(t, createErr, "invalid range", name)
				continue
			}
			require.NoError(t, createErr, name)
			tr := seg.GetTimeRange()
			seg.DecRef()
			assert.Truef(t, inHalfOpenRange(tr.Start, tr.End, c.ts) && tr.Start.Equal(c.start), "%s: written to %s", name, tr)
		}
		segments, selectErr := tsdb.SelectSegments(timestamp.NewInclusiveTimeRange(start, end.Add(30*time.Minute)), true)
		require.NoError(t, selectErr)
		if assert.Len(t, segments, 1, pass) {
			tr := segments[0].GetTimeRange()
			assert.Truef(t, tr.Start.Equal(start) && tr.End.Equal(end), "%s: the range is %s", pass, tr)
		}
		for _, s := range segments {
			s.DecRef()
		}
		require.NoError(t, tsdb.Close())

		got, readErr := os.ReadFile(metaPath)
		require.NoError(t, readErr)
		assert.Equal(t, string(data), string(got), pass)
	}
}
