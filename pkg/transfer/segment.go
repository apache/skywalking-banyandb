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
	"sync"
	"time"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// Segment suffix layouts, as the storage layer names segment directories
// (banyand/internal/storage/storage.go hourFormat and dayFormat).
const (
	segmentHourLayout = "2006010215"
	segmentDayLayout  = "20060102"
)

// ParseSegmentSuffix parses a segment suffix in loc: an hour layout for an hourly interval unit,
// a day layout otherwise.
func ParseSegmentSuffix(suffix string, unit commonv1.IntervalRule_Unit, loc *time.Location) (time.Time, error) {
	if unit == commonv1.IntervalRule_UNIT_HOUR {
		return timestamp.ParseFirstInLocation(segmentHourLayout, suffix, loc)
	}
	return time.ParseInLocation(segmentDayLayout, suffix, loc)
}

// locations caches time.LoadLocation by zone name, nil for a name that does not load: loading
// reads the zoneinfo database every time.
var locations sync.Map

// LoadLocation is the location of a zone name, nil for an empty name or one that does not load.
func LoadLocation(name string) *time.Location {
	if name == "" {
		return nil
	}
	if v, ok := locations.Load(name); ok {
		return v.(*time.Location)
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		loc = nil
	}
	locations.Store(name, loc)
	return loc
}
