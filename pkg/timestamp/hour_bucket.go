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

import "time"

const (
	hourSeconds = int64(time.Hour / time.Second)
	// maxClockShift is more than any time zone is away from UTC.
	maxClockShift = 26 * hourSeconds
)

// HourBucket returns the half-open range [start, end) of the num-hour bucket that contains t, in the location of t.
//
// Buckets are counted on the wall clock, from 1970-01-01 00:00. A 2-hour bucket therefore starts at an even local hour,
// whatever the UTC offset is now or was in 1970. If the clocks skip a boundary, it is the first instant after the skipped
// time. If they repeat one, it is its first occurrence, and the bucket is longer by the repeated time.
func HourBucket(t time.Time, num int) (start, end time.Time) {
	loc := t.Location()
	width := int64(num) * hourSeconds
	_, offset := t.Zone()
	seconds := t.Unix() + int64(offset)
	boundary := seconds - ((seconds%width)+width)%width
	// The clocks show boundary or later at t, so start is not after t.
	start = firstInstantAt(boundary, loc)
	for {
		boundary += width
		if end = firstInstantAt(boundary, loc); end.After(t) {
			return start, end
		}
		// The clocks had reached the next boundary already when they were set back.
		start = end
	}
}

// NextHourBucket returns the end of the num-hour bucket that starts at start. A start that is not a boundary, such as the
// one of a segment written with another interval, is followed by num hours.
func NextHourBucket(start time.Time, num int) time.Time {
	if bucketStart, end := HourBucket(start, num); bucketStart.Equal(start) {
		return end
	}
	return start.Add(time.Duration(num) * time.Hour)
}

// ParseFirstInLocation parses value like time.ParseInLocation. If the clocks of loc repeat the parsed time, it returns the
// first occurrence, and if they skip it, the first instant after the skipped time. It reads back the start of an HourBucket
// from its date and hour. The layout must not have a time zone.
func ParseFirstInLocation(layout, value string, loc *time.Location) (time.Time, error) {
	wall, err := time.Parse(layout, value)
	if err != nil {
		return time.Time{}, err
	}
	return firstInstantAt(wall.Unix(), loc), nil
}

// firstInstantAt returns the first instant at which the clocks of loc show wall or later. wall is in seconds since the
// clocks showed 1970-01-01 00:00.
func firstInstantAt(wall int64, loc *time.Location) time.Time {
	t := time.Unix(wall-maxClockShift, 0).In(loc)
	for {
		_, offset := t.Zone()
		at := max(wall-int64(offset), t.Unix())
		_, until := t.ZoneBounds()
		if until.IsZero() || at < until.Unix() {
			return time.Unix(at, 0).In(loc)
		}
		t = until
	}
}
