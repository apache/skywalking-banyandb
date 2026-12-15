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

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/banyand/queue/pub"
	"github.com/apache/skywalking-banyandb/banyand/queue/sub"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/test/helpers"
)

type batchHealthListener struct {
	health     atomic.Pointer[common.Error]
	revCalls   atomic.Int64
	rowsStored atomic.Int64
}

func (l *batchHealthListener) CheckHealth() *common.Error {
	return l.health.Load()
}

func (l *batchHealthListener) Rev(_ context.Context, msg bus.Message) bus.Message {
	l.revCalls.Add(1)
	if batch, ok := msg.Data().([]any); ok {
		l.rowsStored.Add(int64(len(batch)))
	}
	return bus.NewMessage(msg.ID(), nil)
}

func startBatchNode(t *testing.T, name string, listener bus.MessageListener) (queue.Client, string) {
	t.Helper()
	ports, err := test.AllocateFreePorts(2)
	require.NoError(t, err)
	grpcPort, httpPort := uint32(ports[0]), uint32(ports[1])

	server := sub.NewServerWithPorts(observability.BypassRegistry, name, grpcPort, httpPort)
	require.NoError(t, server.Subscribe(data.TopicStreamWrite, listener))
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
	go func() { _ = cmd.Execute() }()
	var stopOnce atomic.Bool
	t.Cleanup(func() {
		if stopOnce.CompareAndSwap(false, true) {
			deferFn()
		}
	})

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
	return client, nodeName
}

func publishStreamBatch(t *testing.T, client queue.Client, nodeName string, rows int, beforeClose func()) (map[string]*common.Error, error) {
	t.Helper()
	bp := client.NewBatchPublisher(10 * time.Second)
	ctx := context.Background()
	for i := range rows {
		_, err := bp.Publish(ctx, data.TopicStreamWrite, bus.NewBatchMessageWithNode(bus.MessageID(i), nodeName, &streamv1.InternalWriteRequest{}))
		require.NoError(t, err)
	}
	if beforeClose != nil {
		beforeClose()
	}
	return bp.Close()
}

func TestBatchPublisherCloseReportsCheckHealthErrorOnEOF(t *testing.T) {
	listener := &batchHealthListener{}
	client, nodeName := startBatchNode(t, "batch-health", listener)

	// Control: healthy throughout Publish and Close.
	failedNodes, closeErr := publishStreamBatch(t, client, nodeName, 5, nil)
	require.NoError(t, closeErr)
	require.Empty(t, failedNodes)
	require.Equal(t, int64(1), listener.revCalls.Load())
	require.Equal(t, int64(5), listener.rowsStored.Load())

	// Unhealthy at EOF: Publish passes initial health check, then CheckHealth fails before Close.
	cases := []struct {
		name   string
		status modelv1.Status
		msg    string
	}{
		{
			name:   "server busy",
			status: modelv1.Status_STATUS_SERVER_BUSY,
			msg:    "memory pressure is high, the batch is not written",
		},
		{
			name:   "disk full",
			status: modelv1.Status_STATUS_DISK_FULL,
			msg:    "disk is full, the batch is not written",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			listener.health.Store(nil)
			listener.revCalls.Store(0)
			listener.rowsStored.Store(0)

			expectedErr := common.NewErrorWithStatus(tc.status, tc.msg)
			failed, err := publishStreamBatch(t, client, nodeName, 5, func() {
				listener.health.Store(expectedErr)
			})
			require.NoError(t, err)
			require.Contains(t, failed, nodeName)
			require.Equal(t, tc.status, failed[nodeName].Status())
			require.Contains(t, failed[nodeName].Error(), tc.msg)
			require.Zero(t, listener.revCalls.Load())
			require.Zero(t, listener.rowsStored.Load())
		})
	}
}
