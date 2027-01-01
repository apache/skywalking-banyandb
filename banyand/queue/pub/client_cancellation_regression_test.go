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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	clusterv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/cluster/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/bus"
)

func TestCanceledBatchesDoNotBlockHealthyLiaison(t *testing.T) {
	const batchCount = 32
	address := getAddress()
	stopServer := setup(address, codes.OK, 0)
	defer stopServer()
	p := newPub(databasev1.Role_ROLE_LIAISON)
	defer p.GracefulStop()
	node := getDataNode("healthy-liaison", address)
	node.Spec.(*databasev1.Node).Roles = []databasev1.Role{databasev1.Role_ROLE_LIAISON}
	p.OnAddOrUpdate(node)
	require.Equal(t, 1, p.connMgr.ActiveCount())
	nodeClient, ok := p.connMgr.GetClient("healthy-liaison")
	require.True(t, ok)
	enteredRecv := make(chan struct{}, batchCount)
	nodeClient.client = &cancellationObservedClient{ServiceClient: nodeClient.client, enteredRecv: enteredRecv}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	batches := make([]*batchPublisher, 0, batchCount)
	for i := 0; i < batchCount; i++ {
		batch := p.NewBatchPublisher(time.Second).(*batchPublisher)
		_, publishErr := batch.Publish(ctx, data.TopicMeasureWrite,
			bus.NewBatchMessageWithNode(bus.MessageID(i), "healthy-liaison", &measurev1.InternalWriteRequest{}))
		require.NoError(t, publishErr)
		batches = append(batches, batch)
	}
	// Every listener has entered the real gRPC Recv before the caller stops.
	// No failed server, synthetic status, or circuit-breaker injection is involved.
	for i := 0; i < batchCount; i++ {
		select {
		case <-enteredRecv:
		case <-time.After(5 * time.Second):
			t.Fatal("a batch did not start waiting for its acknowledgement")
		}
	}
	cancel()
	for _, batch := range batches {
		failures, closeErr := batch.Close()
		assert.ErrorIs(t, closeErr, context.Canceled, "the caller must see that admission was canceled")
		assert.Empty(t, failures, "caller cancellation must not be reported as a destination failure")
	}
	assert.Never(t, func() bool { return !p.connMgr.IsRequestAllowed("healthy-liaison") },
		200*time.Millisecond, time.Millisecond, "caller cancellations must not poison a healthy liaison's circuit breaker")
	assert.Equal(t, 1, p.connMgr.ActiveCount(), "a canceled writer must not evict the healthy destination")

	// A fresh writer must still be able to write immediately after the old writer stopped.
	nextBatch := p.NewBatchPublisher(time.Second)
	_, publishErr := nextBatch.Publish(context.Background(), data.TopicMeasureWrite,
		bus.NewBatchMessageWithNode(100, "healthy-liaison", &measurev1.InternalWriteRequest{}))
	assert.NoError(t, publishErr, "the next writer must not be rejected because its predecessor was canceled")
	failures, closeErr := nextBatch.Close()
	assert.NoError(t, closeErr)
	assert.Empty(t, failures)
}

func TestCanceledBatchBeforeResponseListenerStarts(t *testing.T) {
	p := newPub()
	defer p.GracefulStop()
	batch := p.NewBatchPublisher(time.Second).(*batchPublisher)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stream := NewMockSendClient(ctx)
	stream.SetRecvFunc(func() (*clusterv1.SendResponse, error) {
		t.Fatal("an already canceled listener must not wait for an acknowledgement")
		return nil, nil
	})
	events := make(chan batchEvent, 1)
	batch.f.events = append(batch.f.events, events)
	batch.listenBatchResponse(ctx, stream, func() {}, events, "healthy-liaison", time.Now(), "", nil)

	failures, closeErr := batch.Close()
	assert.ErrorIs(t, closeErr, context.Canceled)
	assert.Empty(t, failures)
}

// The end-to-end race depends on when gRPC resets a canceled stream, so this checks the decision that
// causes it: Close must half-close a live stream and must not half-close one whose caller has canceled.
func TestCloseHalfClosesOnlyLiveStreams(t *testing.T) {
	const nodeName = "healthy-liaison"
	for _, tc := range []struct {
		wantErr        error
		name           string
		wantHalfCloses int
		cancelCaller   bool
	}{
		{name: "live_caller", wantHalfCloses: 1},
		{name: "canceled_caller", cancelCaller: true, wantErr: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newPub()
			defer p.GracefulStop()
			batch := p.NewBatchPublisher(time.Second).(*batchPublisher)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			streamCtx, streamCancel := context.WithCancel(ctx)
			defer streamCancel()

			// Like a server, the stream acknowledges the batch once it is half-closed.
			halfClosed := make(chan struct{})
			halfCloses := 0
			stream := NewMockSendClient(streamCtx)
			stream.SetCloseSendFunc(func() error {
				halfCloses++
				close(halfClosed)
				return nil
			})
			stream.SetRecvFunc(func() (*clusterv1.SendResponse, error) {
				<-halfClosed
				return &clusterv1.SendResponse{Status: modelv1.Status_STATUS_SUCCEED}, nil
			})
			events := batch.startStream(nodeName, writeStream{
				client:     stream,
				ctxDoneCh:  streamCtx.Done(),
				cancel:     streamCancel,
				batchStart: time.Now(),
				timing:     &batchTiming{},
			})
			if tc.cancelCaller {
				cancel()
			}
			go batch.listenBatchResponse(ctx, stream, streamCancel, events, nodeName, time.Now(), "", nil)

			failures, closeErr := batch.Close()
			assert.ErrorIs(t, closeErr, tc.wantErr)
			assert.Empty(t, failures)
			assert.Equal(t, tc.wantHalfCloses, halfCloses)
			assert.Error(t, streamCtx.Err(), "the stream context must be released")
		})
	}
}

func TestCallerDeadlineDoesNotBecomeDestinationFailure(t *testing.T) {
	address := getAddress()
	stopServer := setup(address, codes.OK, 0)
	defer stopServer()
	p := newPub(databasev1.Role_ROLE_LIAISON)
	defer p.GracefulStop()
	node := getDataNode("healthy-liaison", address)
	node.Spec.(*databasev1.Node).Roles = []databasev1.Role{databasev1.Role_ROLE_LIAISON}
	p.OnAddOrUpdate(node)
	require.Equal(t, 1, p.connMgr.ActiveCount())
	nodeClient, ok := p.connMgr.GetClient("healthy-liaison")
	require.True(t, ok)
	enteredRecv := make(chan struct{}, 1)
	nodeClient.client = &cancellationObservedClient{ServiceClient: nodeClient.client, enteredRecv: enteredRecv}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	batch := p.NewBatchPublisher(5 * time.Second)
	_, publishErr := batch.Publish(ctx, data.TopicMeasureWrite,
		bus.NewBatchMessageWithNode(1, "healthy-liaison", &measurev1.InternalWriteRequest{}))
	require.NoError(t, publishErr)
	select {
	case <-enteredRecv:
	case <-ctx.Done():
		t.Fatal("the batch did not start waiting for its acknowledgement before the caller deadline")
	}
	// The stream remains unsealed, so the healthy server is waiting for more
	// frames when the caller deadline expires. Close's admission timer is not running.
	<-ctx.Done()
	failures, closeErr := batch.Close()
	assert.ErrorIs(t, closeErr, context.DeadlineExceeded)
	assert.Empty(t, failures)
	assert.True(t, p.connMgr.IsRequestAllowed("healthy-liaison"))
	assert.Equal(t, 1, p.connMgr.ActiveCount())
}

func TestAcknowledgedBatchStaysSuccessfulAfterCallerCancellation(t *testing.T) {
	address := getAddress()
	stopServer := setup(address, codes.OK, 0)
	defer stopServer()
	p := newPub(databasev1.Role_ROLE_LIAISON)
	defer p.GracefulStop()
	node := getDataNode("healthy-liaison", address)
	node.Spec.(*databasev1.Node).Roles = []databasev1.Role{databasev1.Role_ROLE_LIAISON}
	p.OnAddOrUpdate(node)
	require.Equal(t, 1, p.connMgr.ActiveCount())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	batch := p.NewBatchPublisher(time.Second).(*batchPublisher)
	_, publishErr := batch.Publish(ctx, data.TopicMeasureWrite,
		bus.NewBatchMessageWithNode(1, "healthy-liaison", &measurev1.InternalWriteRequest{}))
	require.NoError(t, publishErr)

	// Seal the real stream and wait for its listener to finish before the caller
	// cancels. Close must preserve the acknowledgement already received.
	stream := batch.streams["healthy-liaison"]
	require.NoError(t, stream.client.CloseSend())
	select {
	case <-stream.ctxDoneCh:
	case <-time.After(5 * time.Second):
		t.Fatal("the healthy server did not acknowledge the sealed batch")
	}
	require.NoError(t, ctx.Err())
	cancel()
	failures, closeErr := batch.Close()
	assert.NoError(t, closeErr)
	assert.Empty(t, failures)
}

func TestBatchClosePreservesCancellationAndFailureForSameNode(t *testing.T) {
	const nodeName = "reopened-liaison"
	remoteErr := common.NewError("destination rejected the batch")
	canceled := batchEvent{n: nodeName, contextErr: context.Canceled}
	rejected := batchEvent{n: nodeName, e: remoteErr}
	for _, tc := range []struct {
		name   string
		first  batchEvent
		second batchEvent
	}{
		{name: "canceled_then_rejected", first: canceled, second: rejected},
		{name: "rejected_then_canceled", first: rejected, second: canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newPub()
			defer p.GracefulStop()
			batch := p.NewBatchPublisher(time.Second).(*batchPublisher)
			// A replacement stream may finish after the previous stream's result
			// has been collected. Preserve both outcomes whichever arrives first.
			batch.f.errors[nodeName] = tc.first
			events := make(chan batchEvent, 1)
			events <- tc.second
			close(events)
			batch.f.events = append(batch.f.events, events)
			failures, closeErr := batch.Close()
			assert.ErrorIs(t, closeErr, context.Canceled)
			require.Contains(t, failures, nodeName)
			assert.Same(t, remoteErr, failures[nodeName])
		})
	}
}

func TestClosedConnectionStillFailsOverWithLiveCaller(t *testing.T) {
	address := getAddress()
	received := make(chan struct{}, 1)
	lis, err := net.Listen("tcp", address)
	require.NoError(t, err)
	server := grpc.NewServer()
	healthServer := health.NewServer()
	clusterv1.RegisterServiceServer(server, &receiveObservedServer{
		mockServer: &mockServer{code: codes.OK, statusCode: modelv1.Status_STATUS_SUCCEED, healthServer: healthServer},
		received:   received,
	})
	grpc_health_v1.RegisterHealthServer(server, healthServer)
	go func() { _ = server.Serve(lis) }()
	defer server.GracefulStop()
	p := newPub(databasev1.Role_ROLE_LIAISON)
	defer p.GracefulStop()
	node := getDataNode("closed-liaison", address)
	node.Spec.(*databasev1.Node).Roles = []databasev1.Role{databasev1.Role_ROLE_LIAISON}
	p.OnAddOrUpdate(node)
	require.Equal(t, 1, p.connMgr.ActiveCount())
	nodeClient, ok := p.connMgr.GetClient("closed-liaison")
	require.True(t, ok)
	enteredRecv := make(chan struct{}, 1)
	nodeClient.client = &cancellationObservedClient{ServiceClient: nodeClient.client, enteredRecv: enteredRecv}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	batch := p.NewBatchPublisher(time.Second)
	_, publishErr := batch.Publish(ctx, data.TopicMeasureWrite,
		bus.NewBatchMessageWithNode(1, "closed-liaison", &measurev1.InternalWriteRequest{}))
	require.NoError(t, publishErr)
	select {
	case <-enteredRecv:
	case <-time.After(5 * time.Second):
		t.Fatal("the batch did not start waiting for its acknowledgement")
	}
	// The frame must reach the server first. While the stream headers are still queued in the client,
	// closing the connection fails the stream with Unavailable instead of Canceled.
	select {
	case <-received:
	case <-time.After(5 * time.Second):
		t.Fatal("the server did not receive the batch")
	}
	// Closing the actual connection yields gRPC Canceled as well, but here the
	// caller is still live and the connection must be removed from routing.
	require.NoError(t, nodeClient.conn.Close())
	failures, _ := batch.Close()
	require.Contains(t, failures, "closed-liaison")
	assert.Contains(t, failures["closed-liaison"].Error(), "code = Canceled")
	assert.Contains(t, failures["closed-liaison"].Error(), "client connection is closing")
	assert.NoError(t, ctx.Err())
	assert.Eventually(t, func() bool { return p.connMgr.ActiveCount() == 0 },
		time.Second, time.Millisecond, "a closed connection must still fail over when the caller remains live")
}

type receiveObservedServer struct {
	*mockServer
	received chan<- struct{}
}

func (s *receiveObservedServer) Send(stream clusterv1.Service_SendServer) error {
	return s.mockServer.Send(&receiveObservedServerStream{Service_SendServer: stream, received: s.received})
}

type receiveObservedServerStream struct {
	clusterv1.Service_SendServer
	received chan<- struct{}
}

func (s *receiveObservedServerStream) Recv() (*clusterv1.SendRequest, error) {
	req, err := s.Service_SendServer.Recv()
	if err == nil {
		s.received <- struct{}{}
	}
	return req, err
}

type cancellationObservedClient struct {
	clusterv1.ServiceClient
	enteredRecv chan<- struct{}
}

func (c *cancellationObservedClient) Send(ctx context.Context, options ...grpc.CallOption) (clusterv1.Service_SendClient, error) {
	stream, err := c.ServiceClient.Send(ctx, options...)
	if err != nil {
		return nil, err
	}
	return &cancellationObservedStream{Service_SendClient: stream, enteredRecv: c.enteredRecv}, nil
}

type cancellationObservedStream struct {
	clusterv1.Service_SendClient
	enteredRecv chan<- struct{}
}

func (s *cancellationObservedStream) Recv() (*clusterv1.SendResponse, error) {
	s.enteredRecv <- struct{}{}
	return s.Service_SendClient.Recv()
}
