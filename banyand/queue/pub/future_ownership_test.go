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
	"errors"
	"io"
	"net"
	"sync"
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
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
)

type futureSendResponder func(call int, stream clusterv1.Service_SendServer) error

type futureSendServer struct {
	clusterv1.UnimplementedServiceServer
	mu       sync.Mutex
	calls    int
	respond  futureSendResponder
	releaseQ chan chan struct{}
	received chan int
}

func (s *futureSendServer) Send(stream clusterv1.Service_SendServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	s.mu.Lock()
	s.calls++
	call := s.calls
	s.mu.Unlock()
	select {
	case s.received <- call:
	default:
	}
	var release chan struct{}
	select {
	case release = <-s.releaseQ:
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	select {
	case <-release:
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	if s.respond != nil {
		return s.respond(call, stream)
	}
	return stream.Send(&clusterv1.SendResponse{MessageId: 1})
}

func newFutureSendServer(t *testing.T, respond futureSendResponder) (*futureSendServer, string) {
	t.Helper()
	server := &futureSendServer{
		respond:  respond,
		releaseQ: make(chan chan struct{}, 64),
		received: make(chan int, 64),
	}
	srv := grpc.NewServer()
	clusterv1.RegisterServiceServer(srv, server)
	hs := health.NewServer()
	hs.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(srv, hs)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = srv.Serve(lis) }()
	var once sync.Once
	t.Cleanup(func() { once.Do(srv.Stop) })
	return server, lis.Addr().String()
}

func newFutureTestPub(t *testing.T, node, addr string) *pub {
	t.Helper()
	p := newPubWithNoRetry()
	var once sync.Once
	t.Cleanup(func() { once.Do(p.GracefulStop) })
	p.OnAddOrUpdate(getDataNode(node, addr))
	require.Equal(t, 1, p.connMgr.ActiveCount())
	return p
}

const futureTestNode = "node-a"

func streamQueryMessage(id bus.MessageID) bus.Message {
	return bus.NewMessageWithNodeAndGroup(id, futureTestNode, "", &streamv1.QueryRequest{})
}

func waitForNextServerCall(t *testing.T, server *futureSendServer) {
	t.Helper()
	select {
	case <-server.received:
	case <-time.After(5 * time.Second):
		t.Fatal("server did not receive the request")
	}
}

func holdCall(server *futureSendServer) func() {
	release := make(chan struct{})
	server.releaseQ <- release
	var once sync.Once
	return func() { once.Do(func() { close(release) }) }
}

func readyCall(server *futureSendServer) {
	release := make(chan struct{})
	close(release)
	server.releaseQ <- release
}

func publishHeld(t *testing.T, p *pub, server *futureSendServer, id bus.MessageID, timeout time.Duration) (bus.Future, func()) {
	t.Helper()
	release := holdCall(server)
	f, err := p.publish(timeout, data.TopicStreamQuery, streamQueryMessage(id))
	require.NoError(t, err)
	waitForNextServerCall(t, server)
	return f, release
}

func publishAndSettle(t *testing.T, p *pub, server *futureSendServer, id bus.MessageID, timeout time.Duration) error {
	t.Helper()
	f, release := publishHeld(t, p, server, id, timeout)
	release()
	_, err := f.Get()
	return err
}

func publishReady(t *testing.T, p *pub, server *futureSendServer, id bus.MessageID, timeout time.Duration) bus.Future {
	t.Helper()
	readyCall(server)
	f, err := p.publish(timeout, data.TopicStreamQuery, streamQueryMessage(id))
	require.NoError(t, err)
	waitForNextServerCall(t, server)
	return f
}

func openBreakerWithTerminalFailures(t *testing.T, p *pub, server *futureSendServer, count int) {
	t.Helper()
	for i := 1; i <= count; i++ {
		err := publishAndSettle(t, p, server, bus.MessageID(i), 15*time.Second)
		require.Error(t, err, "failure %d must surface", i)
	}
}

func failFirstCallsResponder(failures int) futureSendResponder {
	return func(call int, stream clusterv1.Service_SendServer) error {
		if call <= failures {
			return status.Error(codes.Unavailable, "unavailable")
		}
		return stream.Send(&clusterv1.SendResponse{MessageId: 1})
	}
}

func TestFutureTerminalSettlement(t *testing.T) {
	t.Run("ReceiveUnavailableOpensBreaker", func(t *testing.T) {
		server, addr := newFutureSendServer(t, func(_ int, _ clusterv1.Service_SendServer) error {
			return status.Error(codes.Unavailable, "node unavailable")
		})
		p := newFutureTestPub(t, "node-a", addr)
		openBreakerWithTerminalFailures(t, p, server, 5)
		_, err := p.publish(5*time.Second, data.TopicStreamQuery, streamQueryMessage(99))
		require.Error(t, err)
		require.ErrorIs(t, err, grpchelper.ErrCircuitBreakerOpen, "five terminal failures must open the breaker")
	})

	t.Run("InternalCountsAndSuccessResets", func(t *testing.T) {
		server, addr := newFutureSendServer(t, func(call int, stream clusterv1.Service_SendServer) error {
			if call == 5 || call == 10 {
				return stream.Send(&clusterv1.SendResponse{MessageId: 1})
			}
			return status.Error(codes.Internal, "node internal error")
		})
		p := newFutureTestPub(t, "node-a", addr)
		for i := 1; i <= 4; i++ {
			err := publishAndSettle(t, p, server, bus.MessageID(i), 15*time.Second)
			require.Error(t, err)
			require.Equal(t, codes.Internal, status.Code(err))
		}
		require.NoError(t, publishAndSettle(t, p, server, bus.MessageID(5), 15*time.Second), "terminal success must reset the streak")
		for i := 6; i <= 9; i++ {
			err := publishAndSettle(t, p, server, bus.MessageID(i), 15*time.Second)
			require.Error(t, err)
			require.Equal(t, codes.Internal, status.Code(err))
		}
		f := publishReady(t, p, server, 10, 5*time.Second)
		_, err := f.Get()
		require.NoError(t, err, "four failures after a success must not open the breaker")
	})

	t.Run("RemoteRejectionAndDecodeClassification", func(t *testing.T) {
		t.Run("disk_full_counts_failure", func(t *testing.T) {
			server, addr := newFutureSendServer(t, func(_ int, stream clusterv1.Service_SendServer) error {
				return stream.Send(&clusterv1.SendResponse{
					MessageId: 1, Status: modelv1.Status_STATUS_DISK_FULL, Error: "disk full",
				})
			})
			p := newFutureTestPub(t, "node-a", addr)
			for i := 1; i <= 5; i++ {
				err := publishAndSettle(t, p, server, bus.MessageID(i), 15*time.Second)
				require.Error(t, err)
				var remoteErr *RemoteResponseError
				require.True(t, errors.As(err, &remoteErr), "expected RemoteResponseError, got %T: %v", err, err)
				require.EqualError(t, err, "disk full")
			}
			_, err := p.publish(5*time.Second, data.TopicStreamQuery, streamQueryMessage(99))
			require.ErrorIs(t, err, grpchelper.ErrCircuitBreakerOpen)
		})
		t.Run("invalid_argument_is_neutral", func(t *testing.T) {
			server, addr := newFutureSendServer(t, func(_ int, stream clusterv1.Service_SendServer) error {
				return stream.Send(&clusterv1.SendResponse{
					MessageId: 1, Status: modelv1.Status_STATUS_NOT_FOUND, Error: "not found",
				})
			})
			p := newFutureTestPub(t, "node-a", addr)
			for i := 1; i <= 6; i++ {
				err := publishAndSettle(t, p, server, bus.MessageID(i), 15*time.Second)
				require.Error(t, err)
				var remoteErr *RemoteResponseError
				require.True(t, errors.As(err, &remoteErr))
			}
			f := publishReady(t, p, server, 99, 5*time.Second)
			_, getErr := f.Get()
			require.Error(t, getErr)
			require.NotErrorIs(t, getErr, grpchelper.ErrCircuitBreakerOpen, "application rejections must not open the breaker")
		})
	})
}

func TestFutureHalfOpenProbeOwnership(t *testing.T) {
	server, addr := newFutureSendServer(t, failFirstCallsResponder(5))
	p := newFutureTestPub(t, "node-a", addr)
	openBreakerWithTerminalFailures(t, p, server, 5)
	expireBreakerCooldown(t, p, "node-a")

	probeFuture, probeRelease := publishHeld(t, p, server, 6, 15*time.Second)
	second, err := p.publish(5*time.Second, data.TopicStreamQuery, streamQueryMessage(7))
	assert.Empty(t, second.(*future).clients)
	require.ErrorIs(t, err, grpchelper.ErrCircuitBreakerOpen, "the unread future must keep owning the half-open probe")

	probeRelease()
	_, getErr := probeFuture.Get()
	require.NoError(t, getErr, "the held probe response must complete successfully")
	f := publishReady(t, p, server, 8, 5*time.Second)
	_, err = f.Get()
	require.NoError(t, err, "terminal success must close the breaker")
}

func TestFutureCloseSettlesNeutral(t *testing.T) {
	t.Run("CloseBeforeGetReleasesProbe", func(t *testing.T) {
		server, addr := newFutureSendServer(t, failFirstCallsResponder(5))
		p := newFutureTestPub(t, "node-a", addr)
		openBreakerWithTerminalFailures(t, p, server, 5)
		expireBreakerCooldown(t, p, "node-a")
		f, release := publishHeld(t, p, server, 6, 15*time.Second)
		closer, ok := f.(interface{ Close() error })
		require.True(t, ok)
		require.NoError(t, closer.Close())
		require.NoError(t, closer.Close(), "Close must be idempotent")
		release()

		next := publishReady(t, p, server, 7, 5*time.Second)
		_, err := next.Get()
		require.NoError(t, err, "closing an unread half-open future must release the probe")

		_, err = f.Get()
		require.ErrorIs(t, err, io.EOF)
	})

	t.Run("CloseRacingBlockedRecv", func(t *testing.T) {
		server, addr := newFutureSendServer(t, func(_ int, stream clusterv1.Service_SendServer) error {
			return stream.Send(&clusterv1.SendResponse{MessageId: 1})
		})
		p := newFutureTestPub(t, "node-a", addr)
		f, release := publishHeld(t, p, server, 1, 15*time.Second)
		defer release()

		done := make(chan error, 1)
		go func() {
			_, getErr := f.Get()
			done <- getErr
		}()
		closer, ok := f.(interface{ Close() error })
		require.True(t, ok)
		require.NoError(t, closer.Close())
		select {
		case getErr := <-done:
			require.Error(t, getErr)
		case <-time.After(5 * time.Second):
			t.Fatal("Close must unblock an in-flight Get")
		}
	})
}

func TestFutureCallerCancellationIsNeutral(t *testing.T) {
	t.Run("cancel_during_held_response", func(t *testing.T) {
		server, addr := newFutureSendServer(t, func(_ int, stream clusterv1.Service_SendServer) error {
			return stream.Send(&clusterv1.SendResponse{MessageId: 1})
		})
		p := newFutureTestPub(t, "node-a", addr)
		ctx, cancel := context.WithCancel(context.Background())
		release := holdCall(server)
		defer release()
		f, err := p.publishContext(ctx, time.Hour, data.TopicStreamQuery, streamQueryMessage(1))
		require.NoError(t, err)
		waitForNextServerCall(t, server)
		cancel()
		_, getErr := f.Get()
		require.Error(t, getErr)
		release()
		f2 := publishReady(t, p, server, 2, 5*time.Second)
		_, err = f2.Get()
		require.NoError(t, err, "caller cancellation must not count as a destination failure")
	})

	t.Run("pre_canceled_parent_is_neutral", func(t *testing.T) {
		server, addr := newFutureSendServer(t, func(_ int, stream clusterv1.Service_SendServer) error {
			return stream.Send(&clusterv1.SendResponse{MessageId: 1})
		})
		p := newFutureTestPub(t, "node-a", addr)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		f, err := p.publishContext(ctx, time.Second, data.TopicStreamQuery, streamQueryMessage(1))
		if err == nil {
			_, _ = f.Get()
		}
		f2 := publishReady(t, p, server, 2, 5*time.Second)
		_, err = f2.Get()
		require.NoError(t, err, "a pre-canceled caller must not open or occupy the breaker")
	})

	t.Run("live_server_failure_still_counts", func(t *testing.T) {
		server, addr := newFutureSendServer(t, func(_ int, _ clusterv1.Service_SendServer) error {
			return status.Error(codes.Unavailable, "unavailable")
		})
		p := newFutureTestPub(t, "node-a", addr)
		openBreakerWithTerminalFailures(t, p, server, 5)
		_, err := p.publish(5*time.Second, data.TopicStreamQuery, streamQueryMessage(99))
		require.ErrorIs(t, err, grpchelper.ErrCircuitBreakerOpen)
	})
}

func TestFutureStaleEpochSettlement(t *testing.T) {
	server, addr := newFutureSendServer(t, func(call int, stream clusterv1.Service_SendServer) error {
		if call == 1 {
			return stream.Send(&clusterv1.SendResponse{MessageId: 1})
		}
		return status.Error(codes.Unavailable, "unavailable")
	})
	p := newFutureTestPub(t, "node-a", addr)

	first, firstRelease := publishHeld(t, p, server, 1, 15*time.Second)
	for i := 2; i <= 6; i++ {
		err := publishAndSettle(t, p, server, bus.MessageID(i), 15*time.Second)
		require.Error(t, err)
		require.Equal(t, codes.Unavailable, status.Code(err))
	}
	require.False(t, p.connMgr.IsRequestAllowed("node-a"), "five failures must open the breaker")

	firstRelease()
	_, getErr := first.Get()
	require.NoError(t, getErr, "the stale future still returns its own successful response")
	require.False(t, p.connMgr.IsRequestAllowed("node-a"), "a stale success must not close the reopened breaker")
}

func TestFutureSetupFailureUnwinds(t *testing.T) {
	t.Run("setup_failures_open_breaker", func(t *testing.T) {
		_, addr := newFutureSendServer(t, func(_ int, stream clusterv1.Service_SendServer) error {
			return stream.Send(&clusterv1.SendResponse{MessageId: 1})
		})
		p := newFutureTestPub(t, "node-a", addr)
		nodeClient, ok := p.connMgr.GetClient("node-a")
		require.True(t, ok)
		nodeClient.client = &failingSendClient{ServiceClient: nodeClient.client, err: status.Error(codes.Unavailable, "send unavailable")}
		for i := 1; i <= 5; i++ {
			_, err := p.publish(5*time.Second, data.TopicStreamQuery, streamQueryMessage(bus.MessageID(i)))
			require.Error(t, err)
			require.ErrorContains(t, err, "send unavailable")
		}
		_, err := p.publish(5*time.Second, data.TopicStreamQuery, streamQueryMessage(99))
		require.ErrorIs(t, err, grpchelper.ErrCircuitBreakerOpen)
	})

	t.Run("partial_broadcast_keeps_healthy_future", func(t *testing.T) {
		healthyServer, healthyAddr := newFutureSendServer(t, func(_ int, stream clusterv1.Service_SendServer) error {
			return stream.Send(&clusterv1.SendResponse{MessageId: 1})
		})
		_, failingAddr := newFutureSendServer(t, func(_ int, stream clusterv1.Service_SendServer) error {
			return stream.Send(&clusterv1.SendResponse{MessageId: 1})
		})
		p := newFutureTestPub(t, "node-a", healthyAddr)
		p.OnAddOrUpdate(getDataNode("node-b", failingAddr))
		require.Equal(t, 2, p.connMgr.ActiveCount())
		failingClient, ok := p.connMgr.GetClient("node-b")
		require.True(t, ok)
		failingClient.client = &failingSendClient{ServiceClient: failingClient.client, err: status.Error(codes.Unavailable, "send unavailable")}

		release := holdCall(healthyServer)
		futures, err := p.BroadcastContext(context.Background(), 5*time.Second, data.TopicStreamQuery, streamQueryMessage(1))
		require.Error(t, err)
		require.Len(t, futures, 1, "the healthy node's future must still be returned")
		release()
		_, getErr := futures[0].Get()
		require.NoError(t, getErr)
	})

	t.Run("neutral_setup_failure_releases_probe", func(t *testing.T) {
		server, addr := newFutureSendServer(t, failFirstCallsResponder(5))
		p := newFutureTestPub(t, "node-a", addr)
		openBreakerWithTerminalFailures(t, p, server, 5)
		expireBreakerCooldown(t, p, "node-a")

		nodeClient, ok := p.connMgr.GetClient("node-a")
		require.True(t, ok)
		original := nodeClient.client
		nodeClient.client = &failingSendClient{ServiceClient: original, err: status.Error(codes.InvalidArgument, "bad request")}
		_, err := p.publish(5*time.Second, data.TopicStreamQuery, streamQueryMessage(6))
		require.Error(t, err)
		require.ErrorContains(t, err, "bad request")
		nodeClient.client = original

		f := publishReady(t, p, server, 7, 5*time.Second)
		_, err = f.Get()
		require.NoError(t, err, "neutral setup failure must release the owned probe")
	})
}

func TestFutureMultipleMessagesAndGetAll(t *testing.T) {
	server, addr := newFutureSendServer(t, func(_ int, stream clusterv1.Service_SendServer) error {
		return stream.Send(&clusterv1.SendResponse{MessageId: 1})
	})
	p := newFutureTestPub(t, "node-a", addr)
	nodeClient, ok := p.connMgr.GetClient("node-a")
	require.True(t, ok)
	original := nodeClient.client
	nodeClient.client = &failingFirstSendClient{ServiceClient: original, failCall: 1}
	release2 := holdCall(server)
	release3 := holdCall(server)
	defer func() {
		release2()
		release3()
	}()
	f, err := p.publishContext(context.Background(), 5*time.Second, data.TopicStreamQuery,
		streamQueryMessage(1), streamQueryMessage(2), streamQueryMessage(3))
	require.Error(t, err)
	require.NotNil(t, f)
	require.Len(t, f.(*future).clients, 2, "only the two successful setups belong to the future")
	require.Len(t, f.(*future).cancelFn, 2, "cancel functions must stay aligned with successful streams")
	release2()
	release3()
	msgs, getErr := f.GetAll()
	require.NoError(t, getErr)
	require.Len(t, msgs, 2)
	nodeClient.client = original
}

func TestFutureUnreadExpirySettlesNeutral(t *testing.T) {
	server, addr := newFutureSendServer(t, failFirstCallsResponder(5))
	p := newFutureTestPub(t, "node-a", addr)
	openBreakerWithTerminalFailures(t, p, server, 5)
	expireBreakerCooldown(t, p, "node-a")

	probeFuture, probeRelease := publishHeld(t, p, server, 6, 150*time.Millisecond)
	defer probeRelease()
	// Wait for the own timeout to release the probe neutrally; the next admission proves it.
	deadline := time.Now().Add(5 * time.Second)
	for {
		readyCall(server)
		next, err := p.publish(5*time.Second, data.TopicStreamQuery, streamQueryMessage(7))
		if err == nil {
			waitForNextServerCall(t, server)
			_, _ = next.Get()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("unread expiry did not release the half-open probe: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	_, getErr := probeFuture.Get()
	require.Error(t, getErr)
	require.Equal(t, codes.DeadlineExceeded, status.Code(getErr))
}

type failingSendClient struct {
	clusterv1.ServiceClient
	err error
}

func (c *failingSendClient) Send(context.Context, ...grpc.CallOption) (clusterv1.Service_SendClient, error) {
	return nil, c.err
}

type failingFirstSendClient struct {
	clusterv1.ServiceClient
	mu       sync.Mutex
	calls    int
	failCall int
}

func (c *failingFirstSendClient) Send(ctx context.Context, opts ...grpc.CallOption) (clusterv1.Service_SendClient, error) {
	c.mu.Lock()
	c.calls++
	call := c.calls
	c.mu.Unlock()
	if call == c.failCall {
		return nil, status.Error(codes.Unavailable, "first send failed")
	}
	return c.ServiceClient.Send(ctx, opts...)
}
