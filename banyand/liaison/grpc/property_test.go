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
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	propertyv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/property/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

func TestPropertyQueryTagProjectionDoesNotCorruptAsyncRepair(t *testing.T) {
	const (
		groupName = "test-group"
		propName  = "test-prop"
		propCount = 16
	)

	ctrl := gomock.NewController(t)
	groupRegistry := schema.NewMockGroup(ctrl)
	groupRegistry.EXPECT().GetGroup(gomock.Any(), groupName).Return(&commonv1.Group{
		Metadata: &commonv1.Metadata{Name: groupName},
		Catalog:  commonv1.Catalog_CATALOG_PROPERTY,
		ResourceOpts: &commonv1.ResourceOpts{
			ShardNum: 1,
			Replicas: 1,
		},
	}, nil).AnyTimes()
	schemaRegistry := metadata.NewMockRepo(ctrl)
	schemaRegistry.EXPECT().GroupRegistry().Return(groupRegistry).AnyTimes()

	updatedAt := timestamppb.New(time.Unix(1700000000, 0).UTC())
	sources := make([][]byte, 0, propCount)
	for i := range propCount {
		prop := &propertyv1.Property{
			Metadata: &commonv1.Metadata{
				Group:       groupName,
				Name:        propName,
				ModRevision: int64(i + 1),
			},
			Id: fmt.Sprintf("id-%d", i),
			Tags: []*modelv1.Tag{
				{Key: "projected", Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "v1"}}}},
				{Key: "unprojected", Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "v2"}}}},
			},
			UpdatedAt: updatedAt,
		}
		raw, err := protojson.Marshal(prop)
		require.NoError(t, err)
		sources = append(sources, raw)
	}

	repairedCh := make(chan *propertyv1.InternalRepairRequest, propCount)
	pipeline := queue.NewMockClient(ctrl)
	pipeline.EXPECT().Broadcast(defaultQueryTimeout, data.TopicPropertyQuery, gomock.Any()).Return([]bus.Future{
		stubBusFuture{
			msg: bus.NewMessageWithNode(1, "node-1", &propertyv1.InternalQueryResponse{
				Sources: sources,
			}),
		},
	}, nil)
	pipeline.EXPECT().Publish(gomock.Any(), data.TopicPropertyRepair, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ bus.Topic, msgs ...bus.Message) (bus.Future, error) {
			for _, msg := range msgs {
				req, ok := msg.Data().(*propertyv1.InternalRepairRequest)
				require.True(t, ok)
				require.Equal(t, "node-2", msg.Node())
				// Marshal mirrors pub.Publish reading req.Property concurrently with Query.
				wire, marshalErr := proto.Marshal(req)
				require.NoError(t, marshalErr)
				var decoded propertyv1.InternalRepairRequest
				require.NoError(t, proto.Unmarshal(wire, &decoded))
				repairedCh <- &decoded
			}
			return stubBusFuture{msg: bus.NewMessage(1, &propertyv1.InternalRepairResponse{})}, nil
		},
	).Times(propCount)

	ps := &propertyServer{
		discoveryService: &discoveryService{
			groupRepo: &groupRepo{
				resourceOpts: map[string]*commonv1.ResourceOpts{
					groupName: {ShardNum: 1, Replicas: 1},
				},
				inflight: make(map[string]*groupInflight),
			},
			log: logger.GetLogger("test-property-repair"),
		},
		nodeRegistry:     fakePropertyNodes{nodes: []string{"node-1", "node-2"}},
		metrics:          newBypassMetrics(),
		schemaRegistry:   schemaRegistry,
		pipeline:         pipeline,
		repairQueueCount: propCount,
	}
	stopCh := make(chan struct{})
	ps.startRepairQueue(stopCh)
	defer close(stopCh)

	resp, err := ps.Query(t.Context(), &propertyv1.QueryRequest{
		Groups:        []string{groupName},
		Name:          propName,
		TagProjection: []string{"projected"},
	})
	require.NoError(t, err)
	require.Len(t, resp.Properties, propCount)
	for _, prop := range resp.Properties {
		require.Len(t, prop.Tags, 1)
		require.Equal(t, "projected", prop.Tags[0].Key)
		require.Equal(t, updatedAt.AsTime(), prop.UpdatedAt.AsTime())
	}

	repaired := make([]*propertyv1.InternalRepairRequest, 0, propCount)
	for range propCount {
		select {
		case repairReq := <-repairedCh:
			repaired = append(repaired, repairReq)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for async property repair request")
		}
	}
	for _, repairReq := range repaired {
		require.NotNil(t, repairReq.Property)
		require.Len(t, repairReq.Property.Tags, 2, "read-repair must keep unprojected tags")
		require.Equal(t, "projected", repairReq.Property.Tags[0].Key)
		require.Equal(t, "unprojected", repairReq.Property.Tags[1].Key)
	}
}

func TestPropertyDeleteStopsPaging(t *testing.T) {
	const groupName, propName = "test-group", "test-prop"
	sources := make([][]byte, 0, defaultPropertyQueryLimit)
	for i := range defaultPropertyQueryLimit {
		raw, err := protojson.Marshal(&propertyv1.Property{
			Metadata: &commonv1.Metadata{Group: groupName, Name: propName, ModRevision: int64(i + 1)},
			Id:       fmt.Sprintf("id-%d", i),
		})
		require.NoError(t, err)
		sources = append(sources, raw)
	}
	tests := []struct {
		name           string
		wantErr        string
		queries        int
		cancelOnDelete bool
	}{
		{
			name:    "properties stay after their deletion",
			queries: 2,
			wantErr: "100 properties of test-prop are still present after their deletion",
		},
		{
			name:           "request is canceled between two pages",
			queries:        1,
			cancelOnDelete: true,
			wantErr:        context.Canceled.Error(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ctrl := gomock.NewController(t)
			groupRegistry := schema.NewMockGroup(ctrl)
			groupRegistry.EXPECT().GetGroup(gomock.Any(), groupName).Return(&commonv1.Group{
				Metadata: &commonv1.Metadata{Name: groupName},
				Catalog:  commonv1.Catalog_CATALOG_PROPERTY,
			}, nil).AnyTimes()
			schemaRegistry := metadata.NewMockRepo(ctrl)
			schemaRegistry.EXPECT().GroupRegistry().Return(groupRegistry).AnyTimes()
			pipeline := queue.NewMockClient(ctrl)
			// The node answers every query with the same full page, whatever was deleted.
			pipeline.EXPECT().Broadcast(defaultQueryTimeout, data.TopicPropertyQuery, gomock.Any()).Return([]bus.Future{
				stubBusFuture{msg: bus.NewMessageWithNode(1, "node-1", &propertyv1.InternalQueryResponse{Sources: sources})},
			}, nil).Times(tt.queries)
			pipeline.EXPECT().Broadcast(defaultQueryTimeout, data.TopicPropertyDelete, gomock.Any()).DoAndReturn(
				func(time.Duration, bus.Topic, bus.Message) ([]bus.Future, error) {
					if tt.cancelOnDelete {
						cancel()
					}
					return []bus.Future{
						stubBusFuture{msg: bus.NewMessageWithNode(1, "node-1", &propertyv1.DeleteResponse{Deleted: true})},
					}, nil
				}).Times(1)
			ps := &propertyServer{
				discoveryService: &discoveryService{groupRepo: &groupRepo{inflight: make(map[string]*groupInflight)}},
				metrics:          newBypassMetrics(),
				schemaRegistry:   schemaRegistry,
				pipeline:         pipeline,
			}

			_, err := ps.Delete(ctx, &propertyv1.DeleteRequest{Group: groupName, Name: propName})
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestPropertyApplyKeepsPreviousRevisionWhenLocalWriteFails(t *testing.T) {
	const groupName, propName = "test-group", "test-prop"
	ctrl := gomock.NewController(t)
	groupRegistry := schema.NewMockGroup(ctrl)
	groupRegistry.EXPECT().GetGroup(gomock.Any(), groupName).Return(&commonv1.Group{
		Metadata:     &commonv1.Metadata{Name: groupName},
		Catalog:      commonv1.Catalog_CATALOG_PROPERTY,
		ResourceOpts: &commonv1.ResourceOpts{ShardNum: 1},
	}, nil).AnyTimes()
	propertyRegistry := schema.NewMockProperty(ctrl)
	propertyRegistry.EXPECT().GetProperty(gomock.Any(), gomock.Any()).Return(&databasev1.Property{
		Metadata: &commonv1.Metadata{Group: groupName, Name: propName},
		Tags:     []*databasev1.TagSpec{{Name: "t1", Type: databasev1.TagType_TAG_TYPE_STRING}},
	}, nil)
	schemaRegistry := metadata.NewMockRepo(ctrl)
	schemaRegistry.EXPECT().GroupRegistry().Return(groupRegistry).AnyTimes()
	schemaRegistry.EXPECT().PropertyRegistry().Return(propertyRegistry)

	property := func(value string) *propertyv1.Property {
		return &propertyv1.Property{
			Metadata: &commonv1.Metadata{Group: groupName, Name: propName, ModRevision: 1},
			Id:       "1",
			Tags:     []*modelv1.Tag{{Key: "t1", Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: value}}}}},
		}
	}
	previous, err := protojson.Marshal(property("old"))
	require.NoError(t, err)
	pipeline := queue.NewMockClient(ctrl)
	pipeline.EXPECT().Broadcast(defaultQueryTimeout, data.TopicPropertyQuery, gomock.Any()).Return([]bus.Future{
		stubBusFuture{msg: bus.NewMessage(1, &propertyv1.InternalQueryResponse{Sources: [][]byte{previous}})},
	}, nil)
	// The local pipeline delivers a listener's error as the data of the reply, not from Get.
	pipeline.EXPECT().Publish(gomock.Any(), data.TopicPropertyUpdate, gomock.Any()).Return(
		stubBusFuture{msg: bus.NewMessage(1, common.NewError("fail to update property: disk error"))}, nil)
	pipeline.EXPECT().Broadcast(defaultQueryTimeout, data.TopicPropertyDelete, gomock.Any()).Return(nil, nil).Times(0)
	ps := &propertyServer{
		discoveryService: &discoveryService{groupRepo: &groupRepo{
			resourceOpts: map[string]*commonv1.ResourceOpts{groupName: {ShardNum: 1}},
			inflight:     make(map[string]*groupInflight),
		}},
		nodeRegistry:   fakePropertyNodes{nodes: []string{"local"}},
		metrics:        newBypassMetrics(),
		schemaRegistry: schemaRegistry,
		pipeline:       pipeline,
	}

	_, err = ps.Apply(t.Context(), &propertyv1.ApplyRequest{Property: property("new")})
	require.ErrorContains(t, err, "disk error")
}
