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
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

package grpc

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// eofBroadcaster stands in for the queue client a query is published through:
// every Publish reports io.EOF, which the query entry points treat as "no
// subscribers" and answer with an empty response. Embedding queue.Client
// supplies the rest of the interface; only Publish is reached on the query path.
type eofBroadcaster struct {
	queue.Client
}

func (eofBroadcaster) Publish(context.Context, bus.Topic, ...bus.Message) (bus.Future, error) {
	return nil, io.EOF
}

// defaultTimeRangeHarness holds the smallest stream and trace query services
// that reach the CreatedAt clamp of a query: a seeded entity repo (each entity
// carries a CreatedAt), a live group repo, bypass metrics and a broadcaster
// that ends the query with io.EOF right after the clamp has run.
type defaultTimeRangeHarness struct {
	streamSvc *streamService
	traceSvc  *traceService
}

func newDefaultTimeRangeHarness(trace *databasev1.Trace, stream *databasev1.Stream) *defaultTimeRangeHarness {
	er := newEmptyEntityRepo()
	if trace != nil {
		id := identity{group: trace.GetMetadata().GetGroup(), name: trace.GetMetadata().GetName()}
		er.traceMap[id] = trace
	}
	if stream != nil {
		id := identity{group: stream.GetMetadata().GetGroup(), name: stream.GetMetadata().GetName()}
		er.streamMap[id] = stream
	}
	ds := &discoveryService{
		entityRepo: er,
		groupRepo:  &groupRepo{inflight: make(map[string]*groupInflight)},
	}
	return &defaultTimeRangeHarness{
		streamSvc: &streamService{
			discoveryService: ds,
			broadcaster:      eofBroadcaster{},
			l:                logger.GetLogger("test"),
			metrics:          newBypassMetrics(),
		},
		traceSvc: &traceService{
			discoveryService: ds,
			broadcaster:      eofBroadcaster{},
			l:                logger.GetLogger("test"),
			metrics:          newBypassMetrics(),
		},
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

// TestTraceQueryWithDefaultTimeRangeDoesNotMutateSharedDefault drives a trace
// query that omits its time range. The service installs timestamp's shared
// DefaultTimeRange on the request, and the schema-aware CreatedAt clamp (the
// request carries GroupModRevisions) then rewrites Begin in place. The clamp
// must only ever touch the request's own time range: the shared default is
// read by every later query that omits its range, from every client, so one
// clamped query silently shifted the window of all of them.
func TestTraceQueryWithDefaultTimeRangeDoesNotMutateSharedDefault(t *testing.T) {
	snapshot, restore := snapshotDefaultTimeRange()
	t.Cleanup(restore)

	createdAt := base.Add(time.Hour)
	h := newDefaultTimeRangeHarness(&databasev1.Trace{
		Metadata:  &commonv1.Metadata{Group: "g", Name: "t"},
		CreatedAt: timestamppb.New(createdAt),
	}, nil)

	req := &tracev1.QueryRequest{
		Groups:            []string{"g"},
		Name:              "t",
		GroupModRevisions: map[string]int64{"g": 0},
	}
	resp, err := h.traceSvc.Query(context.Background(), req)
	require.NoError(t, err)
	require.NotNil(t, resp)

	assert.True(t, proto.Equal(snapshot(), timestamp.DefaultTimeRange),
		"the shared DefaultTimeRange must stay untouched; got Begin=%s", timestamp.DefaultTimeRange.Begin)
	assert.True(t, createdAt.Equal(req.TimeRange.GetBegin().AsTime()),
		"the request's own time range must still be clamped to the entity's CreatedAt")
}

// TestStreamQueryWithDefaultTimeRangeDoesNotMutateSharedDefault is the stream
// twin of the trace test: a stream query with an omitted time range and
// GroupModRevisions must clamp its own copy of the default range, never the
// shared one.
func TestStreamQueryWithDefaultTimeRangeDoesNotMutateSharedDefault(t *testing.T) {
	snapshot, restore := snapshotDefaultTimeRange()
	t.Cleanup(restore)

	createdAt := base.Add(2 * time.Hour)
	h := newDefaultTimeRangeHarness(nil, &databasev1.Stream{
		Metadata:  &commonv1.Metadata{Group: "g", Name: "s"},
		CreatedAt: timestamppb.New(createdAt),
	})

	req := &streamv1.QueryRequest{
		Groups:            []string{"g"},
		Name:              "s",
		GroupModRevisions: map[string]int64{"g": 0},
	}
	resp, err := h.streamSvc.Query(context.Background(), req)
	require.NoError(t, err)
	require.NotNil(t, resp)

	assert.True(t, proto.Equal(snapshot(), timestamp.DefaultTimeRange),
		"the shared DefaultTimeRange must stay untouched; got Begin=%s", timestamp.DefaultTimeRange.Begin)
	assert.True(t, createdAt.Equal(req.TimeRange.GetBegin().AsTime()),
		"the request's own time range must still be clamped to the entity's CreatedAt")
}
