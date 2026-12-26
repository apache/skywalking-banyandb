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
	"reflect"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/apache/skywalking-banyandb/api/data"
	clusterv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/cluster/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	"github.com/apache/skywalking-banyandb/pkg/bus"
)

// expireBreakerCooldown moves the node's breaker open time past the reset timeout, as if the cooldown had elapsed.
func expireBreakerCooldown(t *testing.T, p *pub, node string) {
	t.Helper()
	states := reflect.ValueOf(p.connMgr).Elem().FieldByName("cbStates")
	cb := states.MapIndex(reflect.ValueOf(node))
	require.True(t, cb.IsValid(), "the node must have a circuit breaker state")
	openTime := cb.Elem().FieldByName("openTime")
	openTime = reflect.NewAt(openTime.Type(), unsafe.Pointer(openTime.UnsafeAddr())).Elem() //nolint:gosec // a test rewinds the breaker clock
	openTime.Set(reflect.ValueOf(time.Now().Add(-2 * time.Minute)))
}

// TestHalfOpenProbeEndingWithoutOutcomeIsReleased covers the batch publisher's paths that end an allowed request without
// recording a success or a failure. The node is registered and SERVING; its breaker opened during a brief overload and
// its cooldown has elapsed, so the first allowed request holds the single half-open probe. If such a path kept the probe,
// every later write to the healthy node would be rejected as "circuit breaker open" until the process restarts.
func TestHalfOpenProbeEndingWithoutOutcomeIsReleased(t *testing.T) {
	const node = "busy-liaison"
	tests := []struct {
		// wrap replaces the node's client for the probe; nil keeps the real one.
		wrap func(clusterv1.ServiceClient, context.CancelFunc) clusterv1.ServiceClient
		name string
		// canceledBefore cancels the probe's context before it is published, as a write session's Finish does
		// for its open batches once the client has canceled its stream.
		canceledBefore bool
	}{
		{
			name:           "caller canceled before the stream is opened",
			canceledBefore: true,
		},
		{
			name: "stream cannot be opened",
			wrap: func(serviceClient clusterv1.ServiceClient, _ context.CancelFunc) clusterv1.ServiceClient {
				return &failingStreamClient{ServiceClient: serviceClient}
			},
		},
		{
			name: "caller canceled once the stream is opened",
			wrap: func(serviceClient clusterv1.ServiceClient, cancel context.CancelFunc) clusterv1.ServiceClient {
				return &cancelOnOpenClient{ServiceClient: serviceClient, cancel: cancel}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			address := getAddress()
			stopServer := setup(address, codes.OK, 0)
			defer stopServer()
			p := newPub(databasev1.Role_ROLE_LIAISON)
			defer p.GracefulStop()
			n := getDataNode(node, address)
			n.Spec.(*databasev1.Node).Roles = []databasev1.Role{databasev1.Role_ROLE_LIAISON}
			p.OnAddOrUpdate(n)
			require.Equal(t, 1, p.connMgr.ActiveCount())
			nodeClient, ok := p.connMgr.GetClient(node)
			require.True(t, ok)
			realClient := nodeClient.client

			for i := 0; i < 5; i++ {
				p.connMgr.RecordFailure(node, status.Error(codes.ResourceExhausted, "overloaded"))
			}
			require.False(t, p.connMgr.IsRequestAllowed(node), "the breaker must be open during its cooldown")
			expireBreakerCooldown(t, p, node)

			probeCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tt.canceledBefore {
				cancel()
			}
			if tt.wrap != nil {
				nodeClient.client = tt.wrap(realClient, cancel)
			}
			probe := p.NewBatchPublisher(time.Second)
			_, _ = probe.Publish(probeCtx, data.TopicMeasureWrite,
				bus.NewBatchMessageWithNode(1, node, &measurev1.InternalWriteRequest{}))
			_, _ = probe.Close()
			nodeClient.client = realClient

			// The periodic health check finds the node healthy, so it neither evicts nor reconnects it.
			p.connMgr.FailoverNode(node)
			require.Equal(t, 1, p.connMgr.ActiveCount())

			next := p.NewBatchPublisher(time.Second)
			_, publishErr := next.Publish(context.Background(), data.TopicMeasureWrite,
				bus.NewBatchMessageWithNode(2, node, &measurev1.InternalWriteRequest{}))
			assert.NoError(t, publishErr, "a probe that ended without an outcome must not keep rejecting a healthy node")
			failures, closeErr := next.Close()
			assert.NoError(t, closeErr)
			assert.Empty(t, failures)
			assert.True(t, p.connMgr.IsRequestAllowed(node), "the breaker must close once a live probe succeeds")
		})
	}
}

type failingStreamClient struct {
	clusterv1.ServiceClient
}

func (c *failingStreamClient) Send(context.Context, ...grpc.CallOption) (clusterv1.Service_SendClient, error) {
	return nil, status.Error(codes.Unavailable, "transport is closing")
}

// cancelOnOpenClient opens the stream and then cancels the caller, as a client that goes away mid-publish does.
type cancelOnOpenClient struct {
	clusterv1.ServiceClient
	cancel context.CancelFunc
}

func (c *cancelOnOpenClient) Send(ctx context.Context, options ...grpc.CallOption) (clusterv1.Service_SendClient, error) {
	stream, err := c.ServiceClient.Send(ctx, options...)
	c.cancel()
	return stream, err
}
