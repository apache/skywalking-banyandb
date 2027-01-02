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
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	propertyv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/property/v1"
	schemav1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/schema/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema/property"
	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	resourceSchema "github.com/apache/skywalking-banyandb/pkg/schema"
	testflags "github.com/apache/skywalking-banyandb/pkg/test/flags"
)

// repairRaceSetup is two schema servers and a data node that watches only server B,
// as when server A is not discovered yet.
type repairRaceSetup struct {
	downstream resourceSchema.Repository
	mgmtA      schemav1.SchemaManagementServiceClient
	mgmtB      schemav1.SchemaManagementServiceClient
	addrA      string
	addrB      string
}

func newRepairRaceSetup(t *testing.T) *repairRaceSetup {
	t.Helper()
	_, addrA, _ := startTestSchemaServerFull(t)
	srvB, addrB, _ := startTestSchemaServerFull(t)
	// The full reconcile is disabled: only watch events and incremental sync deliver changes.
	node := newTestRegistryWithConfig(t, &property.ClientConfig{
		SyncInterval:       200 * time.Millisecond,
		FullReconcileEvery: 1 << 30,
	}, addrB)
	repo := metadata.NewMockRepo(gomock.NewController(t))
	repo.EXPECT().GroupRegistry().Return(node).AnyTimes()
	downstream := resourceSchema.NewPortableRepository(repo, logger.GetLogger("repair-race"), groupRecoverySupplier{},
		resourceSchema.NewMetrics(observability.BypassRegistry.With(observability.SystemScope)))
	downstream.Watcher()
	t.Cleanup(downstream.Close)
	node.RegisterHandler("repair-race", schema.KindGroup|schema.KindStream, &groupRecoveryHandler{downstream: downstream})
	require.NoError(t, node.Start(context.Background()))
	waitForServerWatcher(t, srvB)
	return &repairRaceSetup{
		downstream: downstream,
		mgmtA:      rawMgmtClient(t, addrA),
		mgmtB:      rawMgmtClient(t, addrB),
		addrA:      addrA,
		addrB:      addrB,
	}
}

// readRepair reads the group through both servers, which repairs the one that is behind.
func (s *repairRaceSetup) readRepair(t *testing.T, group string) {
	t.Helper()
	reader := newTestRegistry(t, s.addrA, s.addrB)
	// A deleted group is reported as not found after the repair.
	if _, getErr := reader.GetGroup(context.Background(), group); getErr != nil {
		require.ErrorIs(t, getErr, schema.ErrGRPCResourceNotFound)
	}
}

func (s *repairRaceSetup) waitForGroup(t *testing.T, name string, present bool, msg string) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, ok := s.downstream.LoadGroup(name)
		return ok == present
	}, testflags.EventuallyTimeout, 10*time.Millisecond, msg)
}

func repairRaceGroup(t *testing.T, name string, at time.Time) *propertyv1.Property {
	t.Helper()
	group := testGroup()
	group.Metadata.Name = name
	group.Metadata.ModRevision = at.UnixNano()
	group.UpdatedAt = timestamppb.New(at)
	prop, convErr := property.SchemaToProperty(schema.KindGroup, group)
	require.NoError(t, convErr)
	return prop
}

// A read-repair that overtakes an in-flight broadcast insert must not hide the
// group from the watchers of the repaired schema server.
func TestRepairBeforeInsertStillReachesWatchers(t *testing.T) {
	ctx := context.Background()
	s := newRepairRaceSetup(t)
	base := time.Now()

	// Move the node's revision watermark past the group under test.
	insertSchemaProperty(t, s.mgmtB, repairRaceGroup(t, "later-group", base.Add(time.Second)))
	s.waitForGroup(t, "later-group", true, "the node must be watching server B")

	// The first half of the broadcast insert reaches server A, then a read repairs server B.
	group := repairRaceGroup(t, "test-group", base)
	insertSchemaProperty(t, s.mgmtA, group)
	s.readRepair(t, "test-group")

	// The second half reaches server B, which already stores the group and stays silent.
	_, insertErr := s.mgmtB.InsertSchema(ctx, &schemav1.InsertSchemaRequest{Property: group})
	require.Equal(t, codes.AlreadyExists, status.Code(insertErr), "insert at B: %v", insertErr)

	s.waitForGroup(t, "test-group", true, "the node must learn about the group the repair added")
}

// A read-repair that overtakes an in-flight broadcast delete must not hide the
// deletion from the watchers of the repaired schema server.
func TestRepairedTombstoneReachesWatchers(t *testing.T) {
	ctx := context.Background()
	s := newRepairRaceSetup(t)
	base := time.Now()

	// Server B missed the last update of the group, so the tombstone on server A is newer.
	insertSchemaProperty(t, s.mgmtB, repairRaceGroup(t, "test-group", base))
	s.waitForGroup(t, "test-group", true, "the node must be watching server B")
	updated := repairRaceGroup(t, "test-group", base.Add(time.Second))
	insertSchemaProperty(t, s.mgmtA, updated)
	// Move the node's revision watermark past that update, so incremental sync skips it.
	insertSchemaProperty(t, s.mgmtB, repairRaceGroup(t, "later-group", base.Add(3*time.Second)))
	s.waitForGroup(t, "later-group", true, "the node must be watching server B")

	deleteReq := &schemav1.DeleteSchemaRequest{
		Delete:   &propertyv1.DeleteRequest{Group: schema.SchemaGroup, Name: schema.KindGroup.String(), Id: updated.GetId()},
		UpdateAt: timestamppb.New(base.Add(2 * time.Second)),
	}
	respA, deleteErrA := s.mgmtA.DeleteSchema(ctx, deleteReq)
	require.NoError(t, deleteErrA)
	require.True(t, respA.GetFound())
	s.readRepair(t, "test-group")

	// The delete reaches server B, which already stores the tombstone and stays silent.
	respB, deleteErrB := s.mgmtB.DeleteSchema(ctx, deleteReq)
	require.NoError(t, deleteErrB)
	require.False(t, respB.GetFound())

	s.waitForGroup(t, "test-group", false, "the node must learn about the deletion the repair stored")
}
