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

package timestamp

import (
	"testing"
	"time"
	_ "time/tzdata" // The tests must not depend on the time zones installed on the host.

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHourBucket(t *testing.T) {
	for _, c := range []struct {
		name, zone, ts, start, end string
		num                        int
	}{
		{"unchanged offset", "UTC", "2026-01-01T10:30:00Z", "2026-01-01T10:00:00Z", "2026-01-01T12:00:00Z", 2},
		{"half-hour change since 1970", "Asia/Singapore", "2026-01-01T10:30:00+08:00", "2026-01-01T10:00:00+08:00", "2026-01-01T12:00:00+08:00", 2},
		{"start is included", "Asia/Singapore", "2026-01-01T10:00:00+08:00", "2026-01-01T10:00:00+08:00", "2026-01-01T12:00:00+08:00", 2},
		{"end is excluded", "Asia/Singapore", "2026-01-01T12:00:00+08:00", "2026-01-01T12:00:00+08:00", "2026-01-01T14:00:00+08:00", 2},
		{"summer", "America/New_York", "2026-07-15T00:30:00-04:00", "2026-07-15T00:00:00-04:00", "2026-07-16T00:00:00-04:00", 24},
		{"winter", "Europe/London", "2026-01-15T05:30:00Z", "2026-01-15T03:00:00Z", "2026-01-15T06:00:00Z", 3},
		{"skipped boundary", "America/New_York", "2026-03-08T03:30:00-04:00", "2026-03-08T03:00:00-04:00", "2026-03-08T04:00:00-04:00", 2},
		{"repeated hour", "America/New_York", "2026-11-01T01:30:00-05:00", "2026-11-01T01:00:00-04:00", "2026-11-01T02:00:00-05:00", 1},
		{"repeated boundary", "Europe/Berlin", "2026-10-25T02:30:00+01:00", "2026-10-25T02:00:00+02:00", "2026-10-25T04:00:00+01:00", 2},
		{"before 1970", "UTC", "1969-12-31T23:30:00Z", "1969-12-31T18:00:00Z", "1970-01-01T00:00:00Z", 6},
	} {
		t.Run(c.name, func(t *testing.T) {
			loc, err := time.LoadLocation(c.zone)
			require.NoError(t, err)
			ts, err := time.Parse(time.RFC3339, c.ts)
			require.NoError(t, err)
			start, end := HourBucket(ts.In(loc), c.num)
			assert.Equal(t, c.start, start.Format(time.RFC3339))
			assert.Equal(t, c.end, end.Format(time.RFC3339))
			assert.Equal(t, end, NextHourBucket(start, c.num))
		})
	}
}

// TestHourBucket_PartitionsTheYear follows the buckets through 2026. Each one must start where the previous one ends, and
// contain its first, middle and last instant.
func TestHourBucket_PartitionsTheYear(t *testing.T) {
	for _, zone := range []string{
		"UTC", "Etc/GMT-8", "Asia/Singapore", "Asia/Kolkata", "Asia/Kathmandu", "America/New_York", "America/St_Johns",
		"America/Havana", "America/Santiago", "Europe/London", "Europe/Dublin", "Europe/Berlin", "Africa/Cairo",
		"Australia/Lord_Howe", "Antarctica/Troll", "Pacific/Apia", "Pacific/Chatham",
	} {
		t.Run(zone, func(t *testing.T) {
			loc, err := time.LoadLocation(zone)
			require.NoError(t, err)
			for _, num := range []int{1, 2, 3, 5, 6, 12, 24, 36} {
				start, end := HourBucket(time.Date(2026, 1, 1, 0, 0, 0, 0, loc), num)
				for start.Year() < 2027 {
					require.Truef(t, start.Before(end), "%dh: [%s, %s) is empty", num, start, end)
					for _, ts := range []time.Time{start, start.Add(end.Sub(start) / 2), end.Add(-time.Nanosecond)} {
						bucketStart, bucketEnd := HourBucket(ts, num)
						require.Truef(t, bucketStart.Equal(start) && bucketEnd.Equal(end), "%dh: %s is in [%s, %s), not in [%s, %s)",
							num, ts, bucketStart, bucketEnd, start, end)
					}
					next, nextEnd := HourBucket(end, num)
					require.Truef(t, next.Equal(end), "%dh: [%s, %s) follows %s", num, next, nextEnd, end)
					start, end = next, nextEnd
				}
			}
		})
	}
}

func TestParseFirstInLocation(t *testing.T) {
	for _, c := range []struct{ name, zone, value, want string }{
		{"plain", "Asia/Singapore", "2026010110", "2026-01-01T10:00:00+08:00"},
		{"repeated", "America/New_York", "2026110101", "2026-11-01T01:00:00-04:00"},
		{"repeated two hours", "Antarctica/Troll", "2026102501", "2026-10-25T01:00:00+02:00"},
		{"skipped", "America/New_York", "2026030802", "2026-03-08T03:00:00-04:00"},
		{"skipped half hour", "Australia/Lord_Howe", "2026100402", "2026-10-04T02:30:00+11:00"},
	} {
		t.Run(c.name, func(t *testing.T) {
			loc, err := time.LoadLocation(c.zone)
			require.NoError(t, err)
			got, err := ParseFirstInLocation("2006010215", c.value, loc)
			require.NoError(t, err)
			assert.Equal(t, c.want, got.Format(time.RFC3339))
		})
	}
	_, err := ParseFirstInLocation("2006010215", "20260101", time.UTC)
	assert.Error(t, err)
}

func TestNextHourBucket_OffBoundary(t *testing.T) {
	start := time.Date(2026, 1, 1, 9, 5, 0, 0, time.UTC)
	assert.Equal(t, start.Add(2*time.Hour), NextHourBucket(start, 2))
}
