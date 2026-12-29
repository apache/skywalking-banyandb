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
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	schemav1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/schema/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema/property"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
)

type scriptedAttemptSchemaServer struct {
	schemav1.UnimplementedSchemaManagementServiceServer
	schemav1.UnimplementedSchemaUpdateServiceServer
	list    func(call int64, stream grpc.ServerStreamingServer[schemav1.ListSchemasResponse]) error
	entries atomic.Int64
}

func (s *scriptedAttemptSchemaServer) ListSchemas(_ *schemav1.ListSchemasRequest, stream grpc.ServerStreamingServer[schemav1.ListSchemasResponse]) error {
	call := s.entries.Add(1)
	return s.list(call, stream)
}

func startAttemptSchemaServer(t *testing.T,
	list func(call int64, stream grpc.ServerStreamingServer[schemav1.ListSchemasResponse]) error,
) (*scriptedAttemptSchemaServer, string) {
	t.Helper()
	lis, listenErr := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, listenErr)
	srv := grpc.NewServer()
	healthSrv := health.NewServer()
	healthSrv.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(srv, healthSrv)
	scripted := &scriptedAttemptSchemaServer{list: list}
	schemav1.RegisterSchemaManagementServiceServer(srv, scripted)
	schemav1.RegisterSchemaUpdateServiceServer(srv, scripted)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return scripted, lis.Addr().String()
}

func newAttemptSchemaRegistry(t *testing.T, addr string) *property.SchemaRegistry {
	t.Helper()
	reg, regErr := property.NewSchemaRegistryClient(&property.ClientConfig{
		GRPCTimeout:         10 * time.Second,
		HealthCheckInterval: -1,
		NodeRegistry:        &testNodeRegistry{nodes: buildTestNodes("attempt-node", addr)},
	})
	require.NoError(t, regErr)
	t.Cleanup(func() { _ = reg.Close() })
	return reg
}

func requireGRPCStatus(t *testing.T, want codes.Code, err error) {
	t.Helper()
	require.Error(t, err)
	var provider interface{ GRPCStatus() *status.Status }
	require.ErrorAs(t, err, &provider, "expected a wrapped gRPC status in %v", err)
	require.Equal(t, want, provider.GRPCStatus().Code(), "wrapped gRPC status code mismatch for %v", err)
}

func TestSchemaAttemptTerminal(t *testing.T) {
	t.Run("unavailable_terminals_open_breaker", func(t *testing.T) {
		fifthEntered := make(chan struct{})
		releaseFifth := make(chan struct{})
		var releaseOnce sync.Once
		releaseFifthFn := func() { releaseOnce.Do(func() { close(releaseFifth) }) }
		t.Cleanup(releaseFifthFn)

		scripted, addr := startAttemptSchemaServer(t, func(call int64, stream grpc.ServerStreamingServer[schemav1.ListSchemasResponse]) error {
			if sendErr := stream.Send(&schemav1.ListSchemasResponse{}); sendErr != nil {
				return sendErr
			}
			switch {
			case call <= 4:
				return status.Error(codes.Unavailable, "terminal unavailable")
			case call == 5:
				close(fifthEntered)
				select {
				case <-stream.Context().Done():
					return status.FromContextError(stream.Context().Err()).Err()
				case <-releaseFifth:
					return status.Error(codes.Unavailable, "fifth terminal unavailable")
				}
			default:
				return nil
			}
		})
		reg := newAttemptSchemaRegistry(t, addr)

		for i := 1; i <= 4; i++ {
			groups, listErr := reg.ListGroup(context.Background())
			requireGRPCStatus(t, codes.Unavailable, listErr)
			require.Empty(t, groups)
			require.Equal(t, int64(i), scripted.entries.Load())
		}

		fifthResult := make(chan error, 1)
		go func() {
			_, err := reg.ListGroup(context.Background())
			fifthResult <- err
		}()
		select {
		case <-fifthEntered:
		case fifthErr := <-fifthResult:
			t.Fatalf("fifth ListGroup returned before the server entered receive: %v", fifthErr)
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for the fifth ListGroup to enter the server")
		}
		require.Equal(t, int64(5), scripted.entries.Load())
		select {
		case fifthErr := <-fifthResult:
			t.Fatalf("fifth ListGroup returned before terminal release: %v", fifthErr)
		case <-time.After(50 * time.Millisecond):
		}

		releaseFifthFn()
		var fifthErr error
		select {
		case fifthErr = <-fifthResult:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for fifth ListGroup terminal result")
		}
		requireGRPCStatus(t, codes.Unavailable, fifthErr)
		require.Equal(t, int64(5), scripted.entries.Load())

		_, sixthErr := reg.ListGroup(context.Background())
		require.ErrorIs(t, sixthErr, grpchelper.ErrCircuitBreakerOpen)
		require.Equal(t, int64(5), scripted.entries.Load(), "rejected sixth call must not reach the server")
	})

	t.Run("eof_on_fifth_allows_sixth", func(t *testing.T) {
		scripted, addr := startAttemptSchemaServer(t, func(call int64, stream grpc.ServerStreamingServer[schemav1.ListSchemasResponse]) error {
			if sendErr := stream.Send(&schemav1.ListSchemasResponse{}); sendErr != nil {
				return sendErr
			}
			if call <= 4 {
				return status.Error(codes.Unavailable, "terminal unavailable")
			}
			return nil
		})
		reg := newAttemptSchemaRegistry(t, addr)

		for i := 1; i <= 4; i++ {
			groups, listErr := reg.ListGroup(context.Background())
			requireGRPCStatus(t, codes.Unavailable, listErr)
			require.Empty(t, groups)
			require.Equal(t, int64(i), scripted.entries.Load())
		}
		groups, fifthErr := reg.ListGroup(context.Background())
		require.NoError(t, fifthErr)
		require.Empty(t, groups)
		require.Equal(t, int64(5), scripted.entries.Load())

		groups, sixthErr := reg.ListGroup(context.Background())
		require.NoError(t, sixthErr)
		require.Empty(t, groups)
		require.Equal(t, int64(6), scripted.entries.Load())
	})
}

func TestSchemaAttemptDeadline(t *testing.T) {
	t.Run("caller_deadline_during_receive_is_neutral", func(t *testing.T) {
		fifthEntered := make(chan struct{})
		callerExpired := make(chan struct{})
		serverCanceled := make(chan struct{})
		scripted, addr := startAttemptSchemaServer(t, func(call int64, stream grpc.ServerStreamingServer[schemav1.ListSchemasResponse]) error {
			if sendErr := stream.Send(&schemav1.ListSchemasResponse{}); sendErr != nil {
				return sendErr
			}
			switch {
			case call <= 4:
				return status.Error(codes.Unavailable, "terminal unavailable")
			case call == 5:
				close(fifthEntered)
				<-stream.Context().Done()
				<-callerExpired
				close(serverCanceled)
				return status.FromContextError(stream.Context().Err()).Err()
			default:
				return nil
			}
		})
		reg := newAttemptSchemaRegistry(t, addr)

		for i := 1; i <= 4; i++ {
			groups, listErr := reg.ListGroup(context.Background())
			requireGRPCStatus(t, codes.Unavailable, listErr)
			require.Empty(t, groups)
			require.Equal(t, int64(i), scripted.entries.Load())
		}

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		go func() {
			<-ctx.Done()
			close(callerExpired)
		}()
		fifthResult := make(chan error, 1)
		go func() {
			_, err := reg.ListGroup(ctx)
			fifthResult <- err
		}()
		select {
		case <-fifthEntered:
		case fifthErr := <-fifthResult:
			t.Fatalf("fixture timing: fifth ListGroup returned before the server entered receive: %v (ctx err: %v)", fifthErr, ctx.Err())
		case <-time.After(10 * time.Second):
			t.Fatal("fixture timing: timed out waiting for the fifth ListGroup to enter the server")
		}
		var fifthErr error
		select {
		case fifthErr = <-fifthResult:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for the fifth ListGroup caller deadline")
		}
		select {
		case <-serverCanceled:
		case <-time.After(10 * time.Second):
			t.Fatal("fixture timing: server did not observe caller cancellation")
		}

		require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
		requireGRPCStatus(t, codes.DeadlineExceeded, fifthErr)
		require.Equal(t, int64(5), scripted.entries.Load())

		groups, sixthErr := reg.ListGroup(context.Background())
		require.NoError(t, sixthErr, "caller deadline must be neutral and allow the sixth call")
		require.Empty(t, groups)
		require.Equal(t, int64(6), scripted.entries.Load(), "sixth call must enter the handler")
	})

	t.Run("live_server_deadline_exceeded_opens_breaker", func(t *testing.T) {
		scripted, addr := startAttemptSchemaServer(t, func(call int64, stream grpc.ServerStreamingServer[schemav1.ListSchemasResponse]) error {
			if sendErr := stream.Send(&schemav1.ListSchemasResponse{}); sendErr != nil {
				return sendErr
			}
			switch {
			case call <= 4:
				return status.Error(codes.Unavailable, "terminal unavailable")
			case call == 5:
				return status.Error(codes.DeadlineExceeded, "server deadline exceeded")
			default:
				return nil
			}
		})
		reg := newAttemptSchemaRegistry(t, addr)
		ctx := context.Background()

		for i := 1; i <= 4; i++ {
			groups, listErr := reg.ListGroup(ctx)
			requireGRPCStatus(t, codes.Unavailable, listErr)
			require.Empty(t, groups)
			require.NoError(t, ctx.Err())
			require.Equal(t, int64(i), scripted.entries.Load())
		}
		groups, fifthErr := reg.ListGroup(ctx)
		requireGRPCStatus(t, codes.DeadlineExceeded, fifthErr)
		require.Empty(t, groups)
		require.NoError(t, ctx.Err(), "caller must remain live for server DeadlineExceeded")
		require.Equal(t, int64(5), scripted.entries.Load())

		_, sixthErr := reg.ListGroup(ctx)
		require.ErrorIs(t, sixthErr, grpchelper.ErrCircuitBreakerOpen, "live server DeadlineExceeded must count as a failure")
		require.Equal(t, int64(5), scripted.entries.Load(), "rejected sixth call must not reach the server")
	})
}
