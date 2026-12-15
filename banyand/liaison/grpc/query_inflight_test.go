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

	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	propertyv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/property/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

func TestStreamQueryReleasePartialGroupAcquisition(t *testing.T) {
	testReleasePartialGroupAcquisition(t, codes.OK, func(ctx context.Context, discovery *discoveryService, groups []string) error {
		svc := &streamService{
			discoveryService: discovery,
			metrics:          newBypassMetrics(),
			broadcaster:      topNBroadcaster{resp: bus.NewMessage(1, &streamv1.QueryResponse{})},
		}
		_, err := svc.query(ctx, &streamv1.QueryRequest{Groups: groups})
		return err
	})
}

func TestTraceQueryReleasePartialGroupAcquisition(t *testing.T) {
	testReleasePartialGroupAcquisition(t, codes.OK, func(ctx context.Context, discovery *discoveryService, groups []string) error {
		svc := &traceService{
			discoveryService: discovery,
			metrics:          newBypassMetrics(),
			broadcaster:      topNBroadcaster{resp: bus.NewMessage(1, &tracev1.InternalQueryResponse{})},
		}
		_, err := svc.Query(ctx, &tracev1.QueryRequest{Groups: groups})
		return err
	})
}

func TestPropertyQueryReleasePartialGroupAcquisition(t *testing.T) {
	testReleasePartialGroupAcquisition(t, codes.OK, func(ctx context.Context, discovery *discoveryService, groups []string) error {
		// The mocks are built per call from the groups the helper passes, so they do not
		// depend on the helper's group names or on how many scenarios it runs.
		ctrl := gomock.NewController(t)
		groupRegistry := schema.NewMockGroup(ctrl)
		for _, group := range groups {
			groupRegistry.EXPECT().GetGroup(gomock.Any(), group).
				Return(&commonv1.Group{Catalog: commonv1.Catalog_CATALOG_PROPERTY}, nil).AnyTimes()
		}
		schemaRegistry := metadata.NewMockRepo(ctrl)
		schemaRegistry.EXPECT().GroupRegistry().Return(groupRegistry).AnyTimes()
		pipeline := queue.NewMockClient(ctrl)
		pipeline.EXPECT().Broadcast(defaultQueryTimeout, data.TopicPropertyQuery, gomock.Any()).Return(nil, nil).AnyTimes()
		svc := &propertyServer{
			discoveryService: discovery,
			metrics:          newBypassMetrics(),
			schemaRegistry:   schemaRegistry,
			pipeline:         pipeline,
		}
		_, err := svc.Query(ctx, &propertyv1.QueryRequest{Groups: groups})
		return err
	})
}

func TestMeasureQueryReleasePartialGroupAcquisition(t *testing.T) {
	for _, batches := range []bool{false, true} {
		t.Run(map[bool]string{false: "native", true: "ql"}[batches], func(t *testing.T) {
			// The request carries no time range, so once its groups are acquired the query
			// exits on the time-range check: release must also run on that later error exit.
			testReleasePartialGroupAcquisition(t, codes.InvalidArgument, func(ctx context.Context, discovery *discoveryService, groups []string) error {
				svc := &measureService{discoveryService: discovery, metrics: newBypassMetrics()}
				_, err := svc.query(ctx, &measurev1.QueryRequest{Groups: groups}, batches)
				return err
			})
		})
	}
}

func TestMeasureTopNReleasePartialGroupAcquisition(t *testing.T) {
	testReleasePartialGroupAcquisition(t, codes.OK, func(ctx context.Context, discovery *discoveryService, groups []string) error {
		svc := &measureService{
			discoveryService: discovery,
			metrics:          newBypassMetrics(),
			broadcaster:      topNBroadcaster{resp: bus.NewMessage(1, &measurev1.TopNResponse{})},
		}
		_, err := svc.TopN(ctx, &measurev1.TopNRequest{Groups: groups, TimeRange: timestamp.DefaultTimeRange})
		return err
	})
}

// testReleasePartialGroupAcquisition checks a multi-group handler's inflight accounting.
// A request naming a group pending deletion is rejected without leaving any earlier
// group counted. A request whose groups are all available ends with acquiredCode (OK,
// or the error the handler returns after acquisition) and leaves every group released.
func testReleasePartialGroupAcquisition(t *testing.T, acquiredCode codes.Code,
	query func(context.Context, *discoveryService, []string) error,
) {
	t.Helper()
	repo := &groupRepo{inflight: make(map[string]*groupInflight)}
	repo.waitInflightRequests("deleting")
	err := query(t.Context(), &discoveryService{groupRepo: repo}, []string{"first", "deleting"})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Equal(t, "group deleting is pending deletion", status.Convert(err).Message())
	requireGroupRequestsDrained(t, repo, "first")

	availableRepo := &groupRepo{inflight: make(map[string]*groupInflight)}
	groups := []string{"first", "second"}
	err = query(t.Context(), &discoveryService{groupRepo: availableRepo}, groups)
	require.Equal(t, acquiredCode, status.Code(err), "unexpected result after acquisition: %v", err)
	for _, group := range groups {
		require.Contains(t, availableRepo.inflight, group)
		requireGroupRequestsDrained(t, availableRepo, group)
	}
}

func requireGroupRequestsDrained(t *testing.T, repo *groupRepo, group string) {
	t.Helper()
	select {
	case <-repo.waitInflightRequests(group):
	case <-time.After(time.Second):
		t.Fatalf("inflight requests for group %q were not released", group)
	}
}
