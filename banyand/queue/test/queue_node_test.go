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

package test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/banyand/queue/pub"
	"github.com/apache/skywalking-banyandb/banyand/queue/sub"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/helpers"
)

// startQueueNode starts a subscribed data-node queue server and a connected publisher.
// The returned stop function is safe to call before the registered test cleanup.
func startQueueNode(t *testing.T, name string, subscribe func(queue.Server) error) (queue.Client, string, func()) {
	t.Helper()
	ports, err := test.AllocateFreePorts(2)
	require.NoError(t, err)
	grpcPort, httpPort := uint32(ports[0]), uint32(ports[1])

	server := sub.NewServerWithPorts(observability.BypassRegistry, name, grpcPort, httpPort)
	require.NoError(t, subscribe(server))
	group := run.NewGroup(name)
	closer, deferFn := run.NewTester(name + "-closer")
	group.Register(closer, server)
	cmd := &cobra.Command{
		Use:                name,
		FParseErrWhitelist: cobra.FParseErrWhitelist{UnknownFlags: true},
		Run: func(_ *cobra.Command, _ []string) {
			if runErr := group.Run(context.Background()); runErr != nil {
				t.Logf("server group failed: %v", runErr)
			}
		},
	}
	cmd.Flags().AddFlagSet(group.RegisterFlags().FlagSet)
	cmd.SetArgs([]string{})
	run.GoOrDie(context.Background(), name, nil, func(context.Context) { _ = cmd.Execute() })
	var stopOnce atomic.Bool
	stop := func() {
		if stopOnce.CompareAndSwap(false, true) {
			deferFn()
		}
	}
	t.Cleanup(stop)

	addr := fmt.Sprintf("localhost:%d", grpcPort)
	require.Eventually(t, func() bool {
		return helpers.HealthCheck(addr, 10*time.Second, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))() == nil
	}, flags.EventuallyTimeout, 100*time.Millisecond)

	client := pub.NewWithoutMetadata(nil)
	t.Cleanup(client.GracefulStop)
	nodeName := name + "-node"
	client.OnAddOrUpdate(schema.Metadata{
		TypeMeta: schema.TypeMeta{Name: nodeName, Kind: schema.KindNode},
		Spec: &databasev1.Node{
			Metadata:    &commonv1.Metadata{Name: nodeName},
			Roles:       []databasev1.Role{databasev1.Role_ROLE_DATA},
			GrpcAddress: addr,
		},
	})
	return client, nodeName, stop
}
