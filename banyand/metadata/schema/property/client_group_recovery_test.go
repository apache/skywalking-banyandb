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

package property_test

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema/property"
	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	resourceSchema "github.com/apache/skywalking-banyandb/pkg/schema"
	testflags "github.com/apache/skywalking-banyandb/pkg/test/flags"
)

func TestGroupRecreationRestoresCachedStream(t *testing.T) {
	ctx := t.Context()
	srv, addr, _ := startTestSchemaServerFull(t)
	reg := newTestRegistry(t, addr)
	repo := metadata.NewMockRepo(gomock.NewController(t))
	repo.EXPECT().GroupRegistry().Return(reg).AnyTimes()
	downstream := resourceSchema.NewPortableRepository(repo, logger.GetLogger("group-recovery-test"), groupRecoverySupplier{},
		resourceSchema.NewMetrics(observability.BypassRegistry.With(observability.SystemScope)))
	downstream.Watcher()
	t.Cleanup(downstream.Close)
	handler := &groupRecoveryHandler{downstream: downstream}
	reg.RegisterHandler("group-recovery-test", schema.KindGroup|schema.KindStream, handler)
	require.NoError(t, reg.Start(ctx))
	waitForServerWatcher(t, srv)

	group := testGroup()
	_, createGroupErr := reg.CreateGroup(ctx, group)
	require.NoError(t, createGroupErr)
	stream := testStream()
	_, createStreamErr := reg.CreateStream(ctx, stream)
	require.NoError(t, createStreamErr)
	require.Eventually(t, func() bool {
		_, hasGroup := downstream.LoadGroup(group.Metadata.Name)
		_, hasStream := downstream.LoadResource(stream.Metadata)
		return hasGroup && hasStream
	}, testflags.EventuallyTimeout, 10*time.Millisecond, "initial schemas must reach the downstream repository")

	// Native logging can recreate its stream after the last child deletion
	// sweep, while the parent group still exists.
	_, _, deleteStreamErr := reg.DeleteStream(ctx, stream.Metadata)
	require.NoError(t, deleteStreamErr)
	require.Eventually(t, func() bool {
		_, hasStream := downstream.LoadResource(stream.Metadata)
		return !hasStream
	}, testflags.EventuallyTimeout, 10*time.Millisecond)
	stream = testStream()
	_, recreateStreamErr := reg.CreateStream(ctx, stream)
	require.NoError(t, recreateStreamErr)
	persistedStream, getStreamErr := reg.GetStream(ctx, stream.Metadata)
	require.NoError(t, getStreamErr)
	streamRevision := persistedStream.GetMetadata().GetModRevision()
	require.Eventually(t, func() bool {
		cached, present := downstream.LoadResource(stream.Metadata)
		return present && cached.Schema().GetMetadata().GetModRevision() == streamRevision
	}, testflags.EventuallyTimeout, 10*time.Millisecond)

	// Complete only the parent deletion, leaving the concurrently recreated
	// stream persisted. This deterministically produces the overlap's final
	// state without depending on the collector's retry interval.
	groupID := property.BuildPropertyID(schema.KindGroup, group.Metadata)
	deleteSchemaProperty(t, rawMgmtClient(t, addr), schema.KindGroup.String(), groupID)
	require.Eventually(t, func() bool {
		_, hasGroup := downstream.LoadGroup(group.Metadata.Name)
		_, hasStream := downstream.LoadResource(stream.Metadata)
		return !hasGroup && !hasStream
	}, testflags.EventuallyTimeout, 10*time.Millisecond, "the group deletion must purge the downstream stream")
	persistedStream, getStreamErr = reg.GetStream(ctx, stream.Metadata)
	require.NoError(t, getStreamErr)
	require.Equal(t, streamRevision, persistedStream.GetMetadata().GetModRevision())
	streamID := property.BuildPropertyID(schema.KindStream, stream.Metadata)
	cachedRevision, present := reg.GetKeyModRevision(streamID)
	require.True(t, present, "the property client still has the concurrently recreated stream")
	require.Equal(t, streamRevision, cachedRevision)

	groupRevision, recreateGroupErr := reg.CreateGroup(ctx, testGroup())
	require.NoError(t, recreateGroupErr)
	require.Eventually(t, func() bool {
		_, hasGroup := downstream.LoadGroup(group.Metadata.Name)
		cached, hasStream := downstream.LoadResource(stream.Metadata)
		observedRevision, notified := reg.GetKeyModRevision(groupID)
		return hasGroup && hasStream && cached.Schema().GetMetadata().GetModRevision() == streamRevision &&
			notified && observedRevision == groupRevision
	}, testflags.EventuallyTimeout, 10*time.Millisecond,
		"recreating the group must restore its unchanged cached stream to the query repository")
	persistedStream, getStreamErr = reg.GetStream(ctx, stream.Metadata)
	require.NoError(t, getStreamErr)
	require.Equal(t, streamRevision, persistedStream.GetMetadata().GetModRevision(), "recovery must not rewrite the persisted stream")

	streamUpdates := handler.streamUpdates.Load()
	updatedGroup := testGroup()
	updatedGroup.ResourceOpts.Ttl.Num++
	updatedRevision, updateGroupErr := reg.UpdateGroup(ctx, updatedGroup)
	require.NoError(t, updateGroupErr)
	require.Eventually(t, func() bool {
		observedRevision, notified := reg.GetKeyModRevision(groupID)
		return notified && observedRevision == updatedRevision
	}, testflags.EventuallyTimeout, 10*time.Millisecond, "the ordinary group update must finish notifying handlers")
	require.Equal(t, streamUpdates, handler.streamUpdates.Load(), "an ordinary group update must not replay existing stream events")
}

type groupRecoveryHandler struct {
	schema.UnimplementedOnInitHandler
	downstream    resourceSchema.Repository
	streamUpdates atomic.Int64
}

func (h *groupRecoveryHandler) OnAddOrUpdate(md schema.Metadata) {
	h.send(md, resourceSchema.EventAddOrUpdate)
	if md.Kind == schema.KindStream {
		h.streamUpdates.Add(1)
	}
}

func (h *groupRecoveryHandler) OnDelete(md schema.Metadata) {
	h.send(md, resourceSchema.EventDelete)
}

func (h *groupRecoveryHandler) send(md schema.Metadata, typ resourceSchema.EventType) {
	evt := resourceSchema.MetadataEvent{Typ: typ}
	switch md.Kind {
	case schema.KindGroup:
		evt.Kind = resourceSchema.EventKindGroup
		evt.Metadata = md.Spec.(*commonv1.Group)
	case schema.KindStream:
		evt.Kind = resourceSchema.EventKindResource
		evt.Metadata = md.Spec.(*databasev1.Stream)
		if typ == resourceSchema.EventDelete {
			evt.DeleteRevision = evt.Metadata.GetMetadata().GetModRevision()
		}
	default:
		return
	}
	h.downstream.SendMetadataEvent(evt)
}

type groupRecoverySupplier struct{}

func (groupRecoverySupplier) ResourceSchema(_ *commonv1.Metadata) (resourceSchema.ResourceSchema, error) {
	return nil, nil
}

func (groupRecoverySupplier) OpenResource(_ resourceSchema.Resource) (resourceSchema.IndexListener, error) {
	return groupRecoveryIndexListener{}, nil
}

type groupRecoveryIndexListener struct{}

func (groupRecoveryIndexListener) OnIndexUpdate(_ []*databasev1.IndexRule) {}
