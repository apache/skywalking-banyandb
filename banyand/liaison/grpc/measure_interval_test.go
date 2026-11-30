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

package grpc

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/pkg/partition"
)

func TestMeasureQueryIntervalCreationBoundary(t *testing.T) {
	day := time.Date(2026, time.November, 30, 0, 0, 0, 0, time.UTC)
	createdAt := day.Add(10*time.Hour + 5*time.Minute + 30*time.Second)
	for _, kind := range []string{"measure", "measure-batch"} {
		for _, source := range []string{"cache", "registry"} {
			for _, gated := range []bool{false, true} {
				for _, tc := range []struct {
					begin, end, wantBegin time.Time
					name, interval        string
					legacy, empty         bool
				}{
					{name: "day", interval: "1d", begin: day.Add(-24 * time.Hour), end: day.Add(12 * time.Hour), wantBegin: day},
					{name: "day in hours", interval: "24h", begin: day.Add(-24 * time.Hour), end: day.Add(12 * time.Hour), wantBegin: day},
					{name: "hour", interval: "1h", begin: day, end: day.Add(12 * time.Hour), wantBegin: day.Add(10 * time.Hour)},
					{name: "minute", interval: "1m", begin: day, end: day.Add(12 * time.Hour), wantBegin: day.Add(10*time.Hour + 5*time.Minute)},
					{name: "after creation", interval: "1d", begin: day.Add(11 * time.Hour), end: day.Add(12 * time.Hour), wantBegin: day},
					{name: "later day", interval: "1d", begin: day.Add(35 * time.Hour), end: day.Add(36 * time.Hour), wantBegin: day.Add(24 * time.Hour)},
					{name: "end before creation", interval: "1d", begin: day, end: day.Add(time.Hour), wantBegin: day},
					{name: "end at bucket start", interval: "1d", begin: day.Add(-time.Hour), end: day, wantBegin: day},
					{name: "before first bucket", interval: "1d", begin: day.Add(-48 * time.Hour), end: day.Add(-time.Hour), empty: true},
					{name: "legacy creation", interval: "1d", begin: day.Add(time.Hour), end: day.Add(2 * time.Hour), wantBegin: day, legacy: true},
					{name: "no interval", begin: day, end: day.Add(12 * time.Hour), wantBegin: createdAt},
					{name: "zero interval", interval: "0s", begin: day, end: day.Add(12 * time.Hour), wantBegin: createdAt},
					{name: "negative interval", interval: "-1h", begin: day, end: day.Add(12 * time.Hour), wantBegin: createdAt},
				} {
					t.Run(kind+"/"+source+"/"+tc.name+"/gated="+fmt.Sprint(gated), func(t *testing.T) {
						er := newEmptyEntityRepo()
						creation := timestamppb.New(createdAt)
						if tc.legacy {
							creation = nil
						}
						group := "g"
						var repositories []metadata.Repo
						if source == "registry" {
							group = "missing"
							repositories = append(repositories, creationTimeRegistry(t, kind, creation, nil, false, tc.interval))
							er.entitiesMap[identity{group: group, name: "entity"}] = partition.Locator{ModRevision: seededLocatorRepoRev}
						} else {
							seedCreationTimeEntity(er, group, creation)
							er.measureMap[identity{group: group, name: "entity"}].Interval = tc.interval
						}
						var revisions map[string]int64
						if gated {
							revisions = map[string]int64{group: seededLocatorRepoRev}
						}
						broadcaster := &clampBroadcaster{}
						requested := &modelv1.TimeRange{Begin: timestamppb.New(tc.begin), End: timestamppb.New(tc.end)}
						effective, statuses, rows := runCreationTimeQuery(t, kind, er, broadcaster, []string{group}, requested, revisions, repositories...)
						if gated {
							require.Equal(t, modelv1.Status_STATUS_SUCCEED, statuses[group])
						} else {
							require.Empty(t, statuses)
						}
						if tc.empty {
							require.Zero(t, rows)
							require.Zero(t, broadcaster.calls)
						} else {
							require.Equal(t, tc.wantBegin, effective.Begin.AsTime())
							require.Equal(t, 1, rows)
							require.Equal(t, 1, broadcaster.calls)
						}
						require.Equal(t, tc.end, effective.End.AsTime())
					})
				}
			}
		}
	}
}

func TestMeasureQueryIntervalInvalidSchema(t *testing.T) {
	er := newEmptyEntityRepo()
	seedCreationTimeEntity(er, "g", timestamppb.New(base.Add(time.Hour)))
	er.measureMap[identity{group: "g", name: "entity"}].Interval = "1d"
	seedCreationTimeEntity(er, "invalid", timestamppb.New(base.Add(2*time.Hour)))
	er.measureMap[identity{group: "invalid", name: "entity"}].Interval = "invalid"
	requested := &modelv1.TimeRange{Begin: timestamppb.New(base.Add(-time.Hour)), End: timestamppb.New(base.Add(3 * time.Hour))}
	original := proto.Clone(requested)
	broadcaster := &clampBroadcaster{}
	err := creationTimeQueryError(t, "measure", er, broadcaster, []string{"g", "invalid"}, requested, nil)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Zero(t, broadcaster.calls)
	require.True(t, proto.Equal(original, requested))
}

func TestMeasureQueryIntervalMultipleGroups(t *testing.T) {
	for _, tc := range []struct {
		wantBegin            time.Time
		name, secondInterval string
	}{
		{name: "same interval", secondInterval: "1d", wantBegin: base.Add(24 * time.Hour)},
		{name: "different intervals", secondInterval: "1h", wantBegin: base.Add(34 * time.Hour)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			er := newEmptyEntityRepo()
			seedCreationTimeEntity(er, "g", timestamppb.New(base.Add(10*time.Hour)))
			seedCreationTimeEntity(er, "g2", timestamppb.New(base.Add(34*time.Hour+5*time.Minute)))
			er.measureMap[identity{group: "g", name: "entity"}].Interval = "1d"
			er.measureMap[identity{group: "g2", name: "entity"}].Interval = tc.secondInterval
			for _, groups := range [][]string{{"g", "g2"}, {"g2", "g"}} {
				broadcaster := &clampBroadcaster{}
				requested := &modelv1.TimeRange{Begin: timestamppb.New(base), End: timestamppb.New(base.Add(48 * time.Hour))}
				effective, _, rows := runCreationTimeQuery(t, "measure", er, broadcaster, groups, requested, nil)
				require.Equal(t, tc.wantBegin, effective.Begin.AsTime())
				require.Equal(t, 1, rows)
			}
		})
	}
}

func TestTruncateMeasureQueryBeginEpochOrigin(t *testing.T) {
	for _, interval := range []time.Duration{500 * time.Millisecond, time.Minute, 7 * time.Hour, 48 * time.Hour} {
		for _, begin := range []time.Time{base.Add(10*time.Hour + 5*time.Minute), time.Unix(-1, 500000000).UTC()} {
			width := int64(interval)
			remainder := begin.UnixNano() % width
			if remainder < 0 {
				remainder += width
			}
			want := time.Unix(0, begin.UnixNano()-remainder).UTC()
			require.Equal(t, want, truncateMeasureQueryBegin(begin, interval))
		}
	}
}
