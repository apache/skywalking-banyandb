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

package pub

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/apache/skywalking-banyandb/api/data"
	clusterv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/cluster/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/bus"
)

const healthCheckNode = "health-check-liaison"

func TestCanceledHealthCheckPreservesLiaisonRouting(t *testing.T) {
	entered := make(chan struct{})
	var blockFirst atomic.Bool
	blockFirst.Store(true)
	p, routing := newHealthCheckPublisher(t, func(ctx context.Context) error {
		if blockFirst.CompareAndSwap(true, false) {
			close(entered)
			<-ctx.Done()
			return status.FromContextError(ctx.Err()).Err()
		}
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	batch := p.NewBatchPublisher(time.Second)
	result := make(chan error, 1)
	//panicdiag:allow-rawgo test publisher whose cancellation is controlled below
	go func() {
		_, publishErr := batch.Publish(ctx, data.TopicMeasureWrite,
			bus.NewBatchMessageWithNode(1, healthCheckNode, &measurev1.InternalWriteRequest{}))
		result <- publishErr
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the publisher did not enter the destination's health check")
	}
	// The destination is healthy; only the caller of the in-flight health RPC stops.
	cancel()
	select {
	case publishErr := <-result:
		require.Error(t, publishErr)
		assert.Contains(t, publishErr.Error(), "context canceled")
	case <-time.After(5 * time.Second):
		t.Fatal("the canceled publisher did not return")
	}
	failures, closeErr := batch.Close()
	assert.NoError(t, closeErr)
	assert.Empty(t, failures)
	assert.Zero(t, routing.deletions.Load(), "a caller cancellation must not remove a healthy liaison from routing")
	assert.True(t, routing.active.Load(), "the liaison must remain available to the next writer")

	next := p.NewBatchPublisher(time.Second)
	_, publishErr := next.Publish(context.Background(), data.TopicMeasureWrite,
		bus.NewBatchMessageWithNode(2, healthCheckNode, &measurev1.InternalWriteRequest{}))
	assert.NoError(t, publishErr)
	failures, closeErr = next.Close()
	assert.NoError(t, closeErr)
	assert.Empty(t, failures)
	assert.Zero(t, routing.deletions.Load())
	assert.True(t, routing.active.Load())
}

func TestFailedHealthCheckWithLiveCallerRemovesLiaisonRouting(t *testing.T) {
	p, routing := newHealthCheckPublisher(t, func(context.Context) error {
		return status.Error(codes.Internal, "destination health check failed")
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	batch := p.NewBatchPublisher(time.Second)
	_, publishErr := batch.Publish(ctx, data.TopicMeasureWrite,
		bus.NewBatchMessageWithNode(1, healthCheckNode, &measurev1.InternalWriteRequest{}))
	require.Error(t, publishErr)
	assert.Contains(t, publishErr.Error(), "destination health check failed")
	assert.NoError(t, ctx.Err(), "the server must fail while its caller is still live")
	assert.Equal(t, int32(1), routing.deletions.Load())
	assert.False(t, routing.active.Load(), "an actual server failure must still remove the destination from routing")
	failures, closeErr := batch.Close()
	assert.NoError(t, closeErr)
	assert.Empty(t, failures)
}

type controlledHealthServer struct {
	check func(context.Context) error
	mockServer
}

func (s *controlledHealthServer) HealthCheck(ctx context.Context, req *clusterv1.HealthCheckRequest) (*clusterv1.HealthCheckResponse, error) {
	if checkErr := s.check(ctx); checkErr != nil {
		return nil, checkErr
	}
	return s.mockServer.HealthCheck(ctx, req)
}

type healthRoutingRecorder struct {
	deletions atomic.Int32
	active    atomic.Bool
}

func (*healthRoutingRecorder) OnInit([]schema.Kind) (bool, []int64) { return false, nil }

func (r *healthRoutingRecorder) OnAddOrUpdate(schema.Metadata) { r.active.Store(true) }

func (r *healthRoutingRecorder) OnDelete(schema.Metadata) {
	r.deletions.Add(1)
	r.active.Store(false)
}

func newHealthCheckPublisher(t *testing.T, check func(context.Context) error) (*pub, *healthRoutingRecorder) {
	t.Helper()
	server := grpc.NewServer()
	healthServer := health.NewServer()
	clusterv1.RegisterServiceServer(server, &controlledHealthServer{
		mockServer: mockServer{code: codes.OK, statusCode: modelv1.Status_STATUS_SUCCEED, healthServer: healthServer},
		check:      check,
	})
	grpc_health_v1.RegisterHealthServer(server, healthServer)
	listener, listenErr := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, listenErr)
	t.Cleanup(server.Stop)
	//panicdiag:allow-rawgo test gRPC server stopped by test cleanup
	go func() { _ = server.Serve(listener) }()

	p := newPub(databasev1.Role_ROLE_LIAISON)
	t.Cleanup(p.GracefulStop)
	routing := &healthRoutingRecorder{}
	p.Register(data.TopicMeasureWrite, routing)
	node := getDataNode(healthCheckNode, listener.Addr().String())
	node.Spec.(*databasev1.Node).Roles = []databasev1.Role{databasev1.Role_ROLE_LIAISON}
	p.OnAddOrUpdate(node)
	require.True(t, routing.active.Load(), "the healthy liaison must be registered before the request")
	require.Zero(t, routing.deletions.Load())
	return p, routing
}
