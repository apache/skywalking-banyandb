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
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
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
	repositories ...metadata.Repo,
) (*modelv1.TimeRange, map[string]modelv1.Status, int) {
	t.Helper()
	ds := &discoveryService{entityRepo: er, groupRepo: &groupRepo{inflight: make(map[string]*groupInflight)}}
	if len(repositories) > 0 {
		ds.metadataRepo = repositories[0]
	}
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

func creationTimeQueryError(t *testing.T, kind string, er *entityRepo, broadcaster queue.Client,
	groups []string, timeRange *modelv1.TimeRange, revisions map[string]int64,
	repositories ...metadata.Repo,
) error {
	t.Helper()
	ds := &discoveryService{entityRepo: er, groupRepo: &groupRepo{inflight: make(map[string]*groupInflight)}}
	if len(repositories) > 0 {
		ds.metadataRepo = repositories[0]
	}
	switch kind {
	case "stream":
		svc := &streamService{discoveryService: ds, broadcaster: broadcaster, metrics: newBypassMetrics(), l: logger.GetLogger("test")}
		_, err := svc.Query(t.Context(), &streamv1.QueryRequest{Groups: groups, Name: "entity", TimeRange: timeRange, GroupModRevisions: revisions})
		return err
	case "trace":
		svc := &traceService{discoveryService: ds, broadcaster: broadcaster, metrics: newBypassMetrics(), l: logger.GetLogger("test")}
		_, err := svc.Query(t.Context(), &tracev1.QueryRequest{Groups: groups, Name: "entity", TimeRange: timeRange, GroupModRevisions: revisions})
		return err
	default:
		svc := &measureService{discoveryService: ds, broadcaster: broadcaster, metrics: newBypassMetrics(), l: logger.GetLogger("test")}
		_, err := svc.query(t.Context(), &measurev1.QueryRequest{Groups: groups, Name: "entity", TimeRange: timeRange, GroupModRevisions: revisions}, kind == "measure-batch")
		return err
	}
}

func creationTimeRegistry(t *testing.T, kind string, createdAt *timestamppb.Timestamp, readErr error, missing bool, intervals ...string) metadata.Repo {
	t.Helper()
	controller := gomock.NewController(t)
	repo := metadata.NewMockRepo(controller)
	checkRead := func(ctx context.Context, md *commonv1.Metadata) {
		require.NotNil(t, ctx.Done())
		require.Equal(t, t.Context().Done(), ctx.Done(), "registry reads must inherit the request context")
		require.Equal(t, "missing", md.GetGroup())
		require.Equal(t, "entity", md.GetName())
	}
	switch kind {
	case "stream":
		var entity *databasev1.Stream
		if !missing {
			entity = &databasev1.Stream{CreatedAt: createdAt}
		}
		registry := schema.NewMockStream(controller)
		registry.EXPECT().GetStream(gomock.Any(), gomock.Any()).Do(checkRead).Return(entity, readErr)
		repo.EXPECT().StreamRegistry().Return(registry)
	case "trace":
		var entity *databasev1.Trace
		if !missing {
			entity = &databasev1.Trace{CreatedAt: createdAt}
		}
		registry := schema.NewMockTrace(controller)
		registry.EXPECT().GetTrace(gomock.Any(), gomock.Any()).Do(checkRead).Return(entity, readErr)
		repo.EXPECT().TraceRegistry().Return(registry)
	default:
		var entity *databasev1.Measure
		if !missing {
			entity = &databasev1.Measure{CreatedAt: createdAt}
			if len(intervals) > 0 {
				entity.Interval = intervals[0]
			}
		}
		registry := schema.NewMockMeasure(controller)
		registry.EXPECT().GetMeasure(gomock.Any(), gomock.Any()).Do(checkRead).Return(entity, readErr)
		repo.EXPECT().MeasureRegistry().Return(registry)
	}
	return repo
}

func TestQueryCreationTimeRegistryFallback(t *testing.T) {
	for _, kind := range []string{"stream", "trace", "measure", "measure-batch"} {
		t.Run(kind, func(t *testing.T) {
			for _, tc := range []struct {
				createdAt *timestamppb.Timestamp
				name      string
				before    bool
			}{
				{name: "creation boundary", createdAt: timestamppb.New(base.Add(2 * time.Hour))},
				{name: "before creation", createdAt: timestamppb.New(base.Add(2 * time.Hour)), before: true},
				{name: "legacy schema without creation"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					er := newEmptyEntityRepo()
					seedCreationTimeEntity(er, "g", timestamppb.New(base.Add(time.Hour)))
					er.entitiesMap[identity{group: "missing", name: "entity"}] = partition.Locator{ModRevision: seededLocatorRepoRev}
					repo := creationTimeRegistry(t, kind, tc.createdAt, nil, false)
					requested := &modelv1.TimeRange{Begin: timestamppb.New(base), End: timestamppb.New(base.Add(3 * time.Hour))}
					if tc.before {
						requested.End = timestamppb.New(base.Add(30 * time.Minute))
					}
					broadcaster := &clampBroadcaster{}
					effective, _, rows := runCreationTimeQuery(t, kind, er, broadcaster, []string{"g", "missing"}, requested, nil, repo)
					if tc.before {
						require.Zero(t, rows)
						require.Zero(t, broadcaster.calls)
					} else {
						wantBegin := base.Add(time.Hour)
						if tc.createdAt != nil {
							wantBegin = tc.createdAt.AsTime()
						}
						require.Equal(t, wantBegin, effective.Begin.AsTime())
						require.Equal(t, 1, rows)
						require.Equal(t, 1, broadcaster.calls)
					}
				})
			}
		})
	}
}

func TestQueryCreationTimeRegistryUnavailable(t *testing.T) {
	for _, kind := range []string{"stream", "trace", "measure", "measure-batch"} {
		t.Run(kind, func(t *testing.T) {
			for _, tc := range []struct {
				readErr         error
				name            string
				missingRegistry bool
			}{
				{name: "missing registry schema"},
				{name: "registry unavailable", readErr: status.Error(codes.Unavailable, "no schema server")},
				{name: "missing registry", missingRegistry: true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					er := newEmptyEntityRepo()
					seedCreationTimeEntity(er, "g", timestamppb.New(base.Add(time.Hour)))
					var repo metadata.Repo
					if tc.missingRegistry {
						mock := metadata.NewMockRepo(gomock.NewController(t))
						switch kind {
						case "stream":
							mock.EXPECT().StreamRegistry().Return(nil)
						case "trace":
							mock.EXPECT().TraceRegistry().Return(nil)
						default:
							mock.EXPECT().MeasureRegistry().Return(nil)
						}
						repo = mock
					} else {
						repo = creationTimeRegistry(t, kind, nil, tc.readErr, true)
					}
					requested := &modelv1.TimeRange{Begin: timestamppb.New(base), End: timestamppb.New(base.Add(3 * time.Hour))}
					original := proto.Clone(requested)
					broadcaster := &clampBroadcaster{}
					err := creationTimeQueryError(t, kind, er, broadcaster, []string{"g", "missing"}, requested, nil, repo)
					require.Equal(t, codes.Unavailable, status.Code(err))
					require.Zero(t, broadcaster.calls)
					require.True(t, proto.Equal(original, requested))
				})
			}
		})
	}
}

func TestQueryCreationTimeWarmCacheDoesNotReadRegistry(t *testing.T) {
	for _, kind := range []string{"stream", "trace", "measure", "measure-batch"} {
		t.Run(kind, func(t *testing.T) {
			er := newEmptyEntityRepo()
			seedCreationTimeEntity(er, "g", nil)
			repo := metadata.NewMockRepo(gomock.NewController(t))
			requested := &modelv1.TimeRange{Begin: timestamppb.New(base), End: timestamppb.New(base.Add(3 * time.Hour))}
			broadcaster := &clampBroadcaster{}
			effective, _, rows := runCreationTimeQuery(t, kind, er, broadcaster, []string{"g"}, requested, nil, repo)
			require.Equal(t, base, effective.Begin.AsTime())
			require.Equal(t, 1, rows)
			require.Equal(t, 1, broadcaster.calls)
		})
	}
}

func TestQueryCreationTimeRequiresLoadedSchema(t *testing.T) {
	cases := []struct {
		name        string
		groups      []string
		locatorOnly bool
		before      bool
	}{
		{name: "missing schema", groups: []string{"missing"}},
		{name: "locator without schema", groups: []string{"missing"}, locatorOnly: true},
		{name: "missing second group", groups: []string{"g", "missing"}},
		{name: "missing first group", groups: []string{"missing", "g"}},
		{name: "before known group creation", groups: []string{"g", "missing"}, before: true},
		{name: "legacy sibling", groups: []string{"legacy", "missing"}},
	}
	for _, kind := range []string{"stream", "trace", "measure", "measure-batch"} {
		t.Run(kind, func(t *testing.T) {
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					er := newEmptyEntityRepo()
					seedCreationTimeEntity(er, "g", timestamppb.New(base.Add(time.Hour)))
					seedCreationTimeEntity(er, "legacy", nil)
					var revisions map[string]int64
					if tc.locatorOnly {
						er.entitiesMap[identity{group: "missing", name: "entity"}] = partition.Locator{ModRevision: seededLocatorRepoRev}
						revisions = map[string]int64{"missing": seededLocatorRepoRev}
					}
					requested := &modelv1.TimeRange{Begin: timestamppb.New(base), End: timestamppb.New(base.Add(3 * time.Hour))}
					if tc.before {
						requested.End = timestamppb.New(base.Add(30 * time.Minute))
					}
					original := proto.Clone(requested)
					broadcaster := &clampBroadcaster{}
					err := creationTimeQueryError(t, kind, er, broadcaster, tc.groups, requested, revisions)
					require.Equal(t, codes.Unavailable, status.Code(err), "an unknown lifetime must never reach execution")
					require.ErrorContains(t, err, "missing")
					require.Zero(t, broadcaster.calls)
					require.True(t, proto.Equal(original, requested), "a rejected query must retain its requested range")

					seedCreationTimeEntity(er, "missing", timestamppb.New(base.Add(2*time.Hour)))
					effective, _, rows := runCreationTimeQuery(t, kind, er, broadcaster, tc.groups, requested, revisions)
					if tc.before {
						require.Zero(t, rows)
						require.Zero(t, broadcaster.calls)
					} else {
						require.Equal(t, base.Add(2*time.Hour), effective.Begin.AsTime())
						require.Equal(t, 1, rows)
						require.Equal(t, 1, broadcaster.calls)
					}
				})
			}
		})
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
