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
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/partition"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// clampBroadcaster records whether a query reaches execution, returning a row so
// a pre-creation query must short-circuit to produce an empty response.
type clampBroadcaster struct {
	queue.Client
	calls int
}

func (b *clampBroadcaster) Publish(_ context.Context, topic bus.Topic, _ ...bus.Message) (bus.Future, error) {
	b.calls++
	var response any
	switch topic {
	case data.TopicStreamQuery:
		response = &streamv1.QueryResponse{Elements: []*streamv1.Element{{}}}
	case data.TopicTraceQuery:
		response = &tracev1.InternalQueryResponse{InternalTraces: []*tracev1.InternalTrace{{}}}
	default:
		response = &measurev1.QueryResponse{DataPoints: []*measurev1.DataPoint{{}}}
	}
	return topNFuture{msg: bus.NewMessage(1, response)}, nil
}

func seedCreationTimeEntity(er *entityRepo, group string, createdAt *timestamppb.Timestamp) {
	id := identity{group: group, name: "entity"}
	metadata := &commonv1.Metadata{Group: group, Name: id.name}
	updatedAt := timestamppb.New(base.Add(4 * time.Hour))
	er.entitiesMap[id] = partition.Locator{ModRevision: seededLocatorRepoRev}
	er.streamMap[id] = &databasev1.Stream{Metadata: metadata, CreatedAt: createdAt, UpdatedAt: updatedAt}
	er.traceMap[id] = &databasev1.Trace{Metadata: metadata, CreatedAt: createdAt, UpdatedAt: updatedAt}
	er.measureMap[id] = &databasev1.Measure{Metadata: metadata, CreatedAt: createdAt, UpdatedAt: updatedAt}
}

func runCreationTimeQuery(t *testing.T, kind string, er *entityRepo, broadcaster queue.Client,
	groups []string, timeRange *modelv1.TimeRange, revisions map[string]int64,
) (*modelv1.TimeRange, map[string]modelv1.Status, int) {
	t.Helper()
	ds := &discoveryService{entityRepo: er, groupRepo: &groupRepo{inflight: make(map[string]*groupInflight)}}
	switch kind {
	case "stream":
		svc := &streamService{discoveryService: ds, broadcaster: broadcaster, metrics: newBypassMetrics(), l: logger.GetLogger("test")}
		req := &streamv1.QueryRequest{Groups: groups, Name: "entity", TimeRange: timeRange, GroupModRevisions: revisions}
		response, err := svc.Query(t.Context(), req)
		require.NoError(t, err)
		require.NotNil(t, response)
		return req.TimeRange, response.GroupStatuses, len(response.Elements)
	case "trace":
		svc := &traceService{discoveryService: ds, broadcaster: broadcaster, metrics: newBypassMetrics(), l: logger.GetLogger("test")}
		req := &tracev1.QueryRequest{Groups: groups, Name: "entity", TimeRange: timeRange, GroupModRevisions: revisions}
		response, err := svc.Query(t.Context(), req)
		require.NoError(t, err)
		require.NotNil(t, response)
		return req.TimeRange, response.GroupStatuses, len(response.Traces)
	default:
		svc := &measureService{discoveryService: ds, broadcaster: broadcaster, metrics: newBypassMetrics(), l: logger.GetLogger("test")}
		req := &measurev1.QueryRequest{Groups: groups, Name: "entity", TimeRange: timeRange, GroupModRevisions: revisions}
		response, err := svc.query(t.Context(), req, kind == "measure-batch")
		require.NoError(t, err)
		require.NotNil(t, response)
		return req.TimeRange, response.GroupStatuses, len(response.DataPoints)
	}
}

func TestQueryCreationTimeIndependentOfRevisions(t *testing.T) {
	createdAt := base.Add(time.Hour)
	cases := []struct {
		createdAt                 *timestamppb.Timestamp
		begin, end, wantBegin     time.Time
		name                      string
		multipleGroups, wantEmpty bool
	}{
		{name: "crossing creation", begin: base, end: base.Add(3 * time.Hour), wantBegin: createdAt, createdAt: timestamppb.New(createdAt)},
		{name: "before creation", begin: base, end: base.Add(30 * time.Minute), createdAt: timestamppb.New(createdAt), wantEmpty: true},
		{name: "after creation", begin: base.Add(2 * time.Hour), end: base.Add(3 * time.Hour), wantBegin: base.Add(2 * time.Hour), createdAt: timestamppb.New(createdAt)},
		{name: "at creation", begin: createdAt, end: base.Add(3 * time.Hour), wantBegin: createdAt, createdAt: timestamppb.New(createdAt)},
		{name: "end at creation", begin: base, end: createdAt, wantBegin: createdAt, createdAt: timestamppb.New(createdAt)},
		{
			name: "bucket timestamp before creation", begin: base, end: base.Add(time.Hour),
			wantBegin: base.Add(30 * time.Second), createdAt: timestamppb.New(base.Add(30 * time.Second)),
		},
		{name: "missing creation", begin: base, end: base.Add(3 * time.Hour), wantBegin: base},
		{name: "multiple groups", begin: base, end: base.Add(3 * time.Hour), wantBegin: base.Add(2 * time.Hour), createdAt: timestamppb.New(createdAt), multipleGroups: true},
	}
	revisions := []struct {
		values map[string]int64
		name   string
	}{
		{name: "absent"},
		{name: "empty", values: map[string]int64{}},
		{name: "zero", values: map[string]int64{"g": 0}},
		{name: "current", values: map[string]int64{"g": seededLocatorRepoRev}},
	}
	for _, kind := range []string{"stream", "trace", "measure", "measure-batch"} {
		t.Run(kind, func(t *testing.T) {
			for _, revision := range revisions {
				t.Run(revision.name, func(t *testing.T) {
					for _, tc := range cases {
						t.Run(tc.name, func(t *testing.T) {
							er := newEmptyEntityRepo()
							seedCreationTimeEntity(er, "g", tc.createdAt)
							groups := []string{"g"}
							if tc.multipleGroups {
								seedCreationTimeEntity(er, "g2", timestamppb.New(base.Add(2*time.Hour)))
								groups = append(groups, "g2")
							}
							broadcaster := &clampBroadcaster{}
							requested := &modelv1.TimeRange{Begin: timestamppb.New(tc.begin), End: timestamppb.New(tc.end)}
							effective, statuses, rows := runCreationTimeQuery(t, kind, er, broadcaster, groups, requested, revision.values)
							if revision.name == "current" {
								require.Equal(t, modelv1.Status_STATUS_SUCCEED, statuses["g"])
							} else {
								require.Empty(t, statuses)
							}
							if tc.wantEmpty {
								require.Zero(t, rows)
								require.Zero(t, broadcaster.calls, "pre-creation queries must not reach execution")
							} else {
								require.Equal(t, tc.wantBegin, effective.Begin.AsTime())
								require.Equal(t, tc.end, effective.End.AsTime())
								require.Equal(t, 1, broadcaster.calls)
								require.Equal(t, 1, rows)
							}
						})
					}
				})
			}
		})
	}
}

// snapshotDefaultTimeRange copies the shared default so a test can detect any
// mutation of it, and returns a restore function that puts the original Begin
// and End pointers back even if a buggy build rewrote them in place.
func snapshotDefaultTimeRange() (func() *modelv1.TimeRange, func()) {
	before := proto.Clone(timestamp.DefaultTimeRange).(*modelv1.TimeRange)
	restore := func() {
		timestamp.DefaultTimeRange.Begin = before.Begin
		timestamp.DefaultTimeRange.End = before.End
	}
	return func() *modelv1.TimeRange { return before }, restore
}

func TestQueryDefaultCreationTimeIsolation(t *testing.T) {
	snapshot, restore := snapshotDefaultTimeRange()
	t.Cleanup(restore)
	// Alternate services and clients in one process, moving from a newer entity
	// to an older one. Neither the global default nor earlier requests may change.
	er := newEmptyEntityRepo()
	newer := base.Add(2 * time.Hour)
	older := base.Add(time.Hour)
	seedCreationTimeEntity(er, "newer", timestamppb.New(newer))
	seedCreationTimeEntity(er, "older", timestamppb.New(older))
	var ranges []*modelv1.TimeRange
	for _, kind := range []string{"trace", "stream"} {
		for _, revisions := range []map[string]int64{nil, {"newer": seededLocatorRepoRev, "older": seededLocatorRepoRev}} {
			for _, group := range []string{"newer", "older"} {
				broadcaster := &clampBroadcaster{}
				effective, _, rows := runCreationTimeQuery(t, kind, er, broadcaster, []string{group}, nil, revisions)
				wantBegin := newer
				if group == "older" {
					wantBegin = older
				}
				require.Equal(t, wantBegin, effective.Begin.AsTime())
				require.Equal(t, snapshot().End.AsTime(), effective.End.AsTime())
				require.Equal(t, 1, rows)
				require.NotSame(t, timestamp.DefaultTimeRange, effective)
				require.True(t, proto.Equal(snapshot(), timestamp.DefaultTimeRange))
				for _, previous := range ranges {
					require.NotSame(t, previous, effective)
				}
				ranges = append(ranges, effective)
			}
		}
	}
	for i, effective := range ranges {
		wantBegin := newer
		if i%2 == 1 {
			wantBegin = older
		}
		require.Equal(t, wantBegin, effective.Begin.AsTime())
	}
}
