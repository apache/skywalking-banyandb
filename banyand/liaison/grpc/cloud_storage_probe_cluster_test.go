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

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/banyand/queue/pub"
	"github.com/apache/skywalking-banyandb/banyand/queue/sub"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/helpers"
)

// A data node's canary probe failure (a *common.Error reply from ProbeService) must surface as
// FailedPrecondition when it travels over the real cluster transport (sub server -> pub client),
// as the PR states; Unavailable is reserved for no healthy node or dispatch failure.
func TestCloudStorageProbeClusterFailureIsFailedPrecondition(t *testing.T) {
	ports, err := test.AllocateFreePorts(2)
	require.NoError(t, err)
	grpcPort, httpPort := uint32(ports[0]), uint32(ports[1])

	server := sub.NewServerWithPorts(observability.BypassRegistry, "probe-node", grpcPort, httpPort)
	require.NoError(t, server.Subscribe(data.TopicCloudStorageProbe, &localProbeStubListener{
		onProbe: func(_ *commonv1.CloudStorage) bus.Message {
			return bus.NewMessage(bus.MessageID(1), common.NewError("cloud storage probe failed at s3:PutObject (AccessDenied: Access Denied)"))
		},
	}))
	group := run.NewGroup("probe-node")
	closer, deferFn := run.NewTester("probe-node-closer")
	group.Register(closer, server)
	cmd := &cobra.Command{
		Use:                "probe-node",
		FParseErrWhitelist: cobra.FParseErrWhitelist{UnknownFlags: true},
		Run: func(_ *cobra.Command, _ []string) {
			_ = group.Run(context.Background())
		},
	}
	cmd.Flags().AddFlagSet(group.RegisterFlags().FlagSet)
	cmd.SetArgs([]string{})
	go func() { _ = cmd.Execute() }()
	t.Cleanup(deferFn)

	addr := fmt.Sprintf("localhost:%d", grpcPort)
	require.Eventually(t, func() bool {
		return helpers.HealthCheck(addr, 10*time.Second, 10*time.Second, grpclib.WithTransportCredentials(insecure.NewCredentials()))() == nil
	}, 30*time.Second, 100*time.Millisecond)

	client := pub.NewWithoutMetadata(nil)
	t.Cleanup(client.GracefulStop)
	client.OnAddOrUpdate(schema.Metadata{
		TypeMeta: schema.TypeMeta{Name: "data-cold-1", Kind: schema.KindNode},
		Spec: &databasev1.Node{
			Metadata:    &commonv1.Metadata{Name: "data-cold-1"},
			Roles:       []databasev1.Role{databasev1.Role_ROLE_DATA},
			GrpcAddress: addr,
			Labels:      map[string]string{"type": "cold"},
		},
	})
	require.Eventually(t, func() bool { return len(client.HealthyNodes()) > 0 }, 30*time.Second, 100*time.Millisecond)

	cs := &commonv1.CloudStorage{Provider: "s3", Target: "banyandb-cold", Identity: "role-a", VerifyOnSave: true}
	g := sampleCloudGroup("team_a", sampleStage("cold", "type=cold", cs))
	groups := &stubGroupRegistry{stored: map[string]*commonv1.Group{}}
	srv := &groupRegistryServer{schemaRegistry: &stubMetadataRepo{groups: groups}, dataClient: client, metrics: newBypassMetrics()}

	_, createErr := srv.Create(context.Background(), &databasev1.GroupRegistryServiceCreateRequest{Group: g})
	require.Error(t, createErr)
	require.Zero(t, groups.createCalls)
	require.Equal(t, codes.FailedPrecondition, status.Code(createErr), "probe failure returned by the data node must map to FailedPrecondition, got: %v", createErr)
}
