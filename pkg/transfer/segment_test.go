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

package transfer

import (
	"testing"
	"time"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
)

func TestParseSegmentSuffix(t *testing.T) {
	east := time.FixedZone("east", 9*3600)
	for _, tc := range []struct {
		want   time.Time
		loc    *time.Location
		name   string
		suffix string
		unit   commonv1.IntervalRule_Unit
		fails  bool
	}{
		{name: "a day", suffix: "20261221", unit: commonv1.IntervalRule_UNIT_DAY, loc: time.UTC, want: time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)},
		{name: "an hour", suffix: "2026122113", unit: commonv1.IntervalRule_UNIT_HOUR, loc: time.UTC, want: time.Date(2026, 12, 21, 13, 0, 0, 0, time.UTC)},
		{name: "a day of another zone", suffix: "20261221", unit: commonv1.IntervalRule_UNIT_DAY, loc: east, want: time.Date(2026, 12, 21, 0, 0, 0, 0, east)},
		{name: "a unit that is not set is a day", suffix: "20261221", loc: time.UTC, want: time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)},
		{name: "an hour suffix of a day unit", suffix: "2026122113", unit: commonv1.IntervalRule_UNIT_DAY, loc: time.UTC, fails: true},
		{name: "a day suffix of an hour unit", suffix: "20261221", unit: commonv1.IntervalRule_UNIT_HOUR, loc: time.UTC, fails: true},
		{name: "not a date", suffix: "seg-1", unit: commonv1.IntervalRule_UNIT_DAY, loc: time.UTC, fails: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseSegmentSuffix(tc.suffix, tc.unit, tc.loc)
			if tc.fails {
				if err == nil {
					t.Fatalf("want an error, got %s", got)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !got.Equal(tc.want) {
				t.Fatalf("want %s, got %s", tc.want, got)
			}
		})
	}
}

func TestLoadLocation(t *testing.T) {
	if LoadLocation("") != nil {
		t.Fatal("an empty name has no location")
	}
	utc := LoadLocation("UTC")
	if utc == nil || utc.String() != "UTC" {
		t.Fatalf("want UTC, got %v", utc)
	}
	if LoadLocation("UTC") != utc {
		t.Fatal("the second call must return the cached location")
	}
	// Twice: the second answer comes from the cache, which remembers the failure too.
	for i := 0; i < 2; i++ {
		if loc := LoadLocation("No/Such_Zone"); loc != nil {
			t.Fatalf("call %d: want no location, got %s", i, loc)
		}
	}
}
