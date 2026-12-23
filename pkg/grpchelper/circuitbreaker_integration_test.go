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

package grpchelper

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

type scriptedHealthServer struct {
	grpc_health_v1.UnimplementedHealthServer
	mu    sync.Mutex
	calls int
	next  func(ctx context.Context, call int) error
}

func (s *scriptedHealthServer) Check(ctx context.Context, req *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	if req.GetService() == "" {
		return &grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_SERVING}, nil
	}
	s.mu.Lock()
	s.calls++
	call := s.calls
	fn := s.next
	s.mu.Unlock()
	if err := fn(ctx, call); err != nil {
		return nil, err
	}
	return &grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_SERVING}, nil
}

func (s *scriptedHealthServer) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

type grpcHealthClient struct {
	client grpc_health_v1.HealthClient
}

func (c *grpcHealthClient) Close() error {
	return nil
}

type grpcHealthHandler struct{}

func (h *grpcHealthHandler) AddressOf(node *databasev1.Node) string {
	return node.GetGrpcAddress()
}

func (h *grpcHealthHandler) GetDialOptions() ([]grpc.DialOption, error) {
	return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, nil
}

func (h *grpcHealthHandler) NewClient(conn *grpc.ClientConn, _ *databasev1.Node) (*grpcHealthClient, error) {
	return &grpcHealthClient{client: grpc_health_v1.NewHealthClient(conn)}, nil
}

func (h *grpcHealthHandler) OnActive(string, *grpcHealthClient)   {}
func (h *grpcHealthHandler) OnInactive(string, *grpcHealthClient) {}

func startScriptedGRPCServer(t *testing.T, next func(ctx context.Context, call int) error) (string, *scriptedHealthServer) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	healthSrv := &scriptedHealthServer{next: next}
	srv := grpc.NewServer()
	grpc_health_v1.RegisterHealthServer(srv, healthSrv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String(), healthSrv
}

func TestCircuitBreakerHalfOpenProbeRelease_Integration(t *testing.T) {
	cases := []struct {
		name         string
		probeCode    codes.Code
		clientCancel bool
	}{
		{name: "invalid_argument", probeCode: codes.InvalidArgument},
		{name: "client_canceled", probeCode: codes.Canceled, clientCancel: true},
		{name: "already_exists", probeCode: codes.AlreadyExists},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			probeStarted := make(chan struct{})
			releaseProbe := make(chan struct{})
			retryStarted := make(chan struct{})
			releaseRetry := make(chan struct{})

			addr, srv := startScriptedGRPCServer(t, func(ctx context.Context, call int) error {
				switch call {
				case defaultCBThreshold + 1:
					close(probeStarted)
					select {
					case <-ctx.Done():
						return status.FromContextError(ctx.Err()).Err()
					case <-releaseProbe:
						return status.Error(tc.probeCode, "non-transient rpc error")
					}
				case defaultCBThreshold + 2:
					close(retryStarted)
					select {
					case <-ctx.Done():
						return status.FromContextError(ctx.Err()).Err()
					case <-releaseRetry:
						return nil
					}
				default:
					if call <= defaultCBThreshold {
						return status.Error(codes.Unavailable, "transient overload")
					}
					return nil
				}
			})

			mgr := NewConnManager(ConnManagerConfig[*grpcHealthClient]{
				Handler:             &grpcHealthHandler{},
				Logger:              logger.GetLogger("test-cb-integration"),
				HealthCheckInterval: 0,
				HealthCheckTimeout:  time.Second,
			})
			t.Cleanup(mgr.GracefulStop)

			node := "cb-node-" + tc.name
			mgr.OnAddOrUpdate(buildNode(node, addr))
			require.Equal(t, 1, mgr.ActiveCount())

			callRPC := func(ctx context.Context) error {
				return mgr.Execute(node, func(c *grpcHealthClient) error {
					_, err := c.client.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: "rpc"})
					return err
				})
			}

			// 1. Trip breaker to StateOpen with real gRPC Unavailable responses.
			for range defaultCBThreshold {
				err := callRPC(context.Background())
				require.Equal(t, codes.Unavailable, status.Code(err))
			}
			err := callRPC(context.Background())
			require.ErrorIs(t, err, ErrCircuitBreakerOpen)
			require.Equal(t, defaultCBThreshold, srv.callCount())

			// 2. Expire the 60s cooldown so the next request becomes the single half-open probe.
			mgr.cbMu.Lock()
			cb := mgr.cbStates[node]
			require.Equal(t, StateOpen, cb.state)
			cb.openTime = time.Now().Add(-defaultCBResetTimeout - time.Second)
			mgr.cbMu.Unlock()

			// 3. Start probe #1 and verify a concurrent request is rejected while it is in flight.
			probeCtx, cancelProbe := context.WithCancel(context.Background())
			defer cancelProbe()
			probeErrCh := make(chan error, 1)
			go func() {
				probeErrCh <- callRPC(probeCtx)
			}()
			select {
			case <-probeStarted:
			case probeErr := <-probeErrCh:
				t.Fatalf("half-open probe returned before reaching server: %v", probeErr)
			case <-time.After(10 * time.Second):
				t.Fatal("timed out waiting for half-open probe to reach server")
			}

			require.ErrorIs(t, callRPC(context.Background()), ErrCircuitBreakerOpen)
			require.Equal(t, defaultCBThreshold+1, srv.callCount())

			if tc.clientCancel {
				cancelProbe()
			} else {
				close(releaseProbe)
			}
			require.Equal(t, tc.probeCode, status.Code(<-probeErrCh))

			mgr.cbMu.Lock()
			assert.Equal(t, StateHalfOpen, cb.state, "non-transient probe failure must keep breaker in half-open")
			assert.False(t, cb.halfOpenProbeInFlight, "non-transient probe failure must release probe flag")
			assert.Equal(t, defaultCBThreshold, cb.consecutiveFailures, "non-transient probe failure must not increment failure count")
			mgr.cbMu.Unlock()

			// 4. Next real gRPC request runs as the sole probe, rejects concurrent traffic, and closes the breaker.
			retryErrCh := make(chan error, 1)
			go func() {
				retryErrCh <- callRPC(context.Background())
			}()
			select {
			case <-retryStarted:
			case retryErr := <-retryErrCh:
				require.NoError(t, retryErr, "next request after non-transient probe failure must execute")
				t.Fatal("retry probe returned before reaching server")
			}

			require.ErrorIs(t, callRPC(context.Background()), ErrCircuitBreakerOpen)
			require.Equal(t, defaultCBThreshold+2, srv.callCount())

			close(releaseRetry)
			require.NoError(t, <-retryErrCh)

			mgr.cbMu.Lock()
			assert.Equal(t, StateClosed, cb.state)
			assert.False(t, cb.halfOpenProbeInFlight)
			assert.Equal(t, 0, cb.consecutiveFailures)
			mgr.cbMu.Unlock()
		})
	}

	t.Run("execute_missing_client_releases_probe", func(t *testing.T) {
		mgr := NewConnManager(ConnManagerConfig[*grpcHealthClient]{
			Handler:             &grpcHealthHandler{},
			Logger:              logger.GetLogger("test-cb-missing"),
			HealthCheckInterval: 0,
			HealthCheckTimeout:  time.Second,
		})
		t.Cleanup(mgr.GracefulStop)

		node := "cb-missing-client"
		for i := 0; i < defaultCBThreshold; i++ {
			mgr.RecordFailure(node, status.Error(codes.Unavailable, "down"))
		}

		mgr.cbMu.Lock()
		cb := mgr.cbStates[node]
		cb.openTime = time.Now().Add(-defaultCBResetTimeout - time.Second)
		mgr.cbMu.Unlock()

		// First Execute consumes the probe token and fails on missing client lookup.
		err := mgr.Execute(node, func(*grpcHealthClient) error {
			t.Fatal("callback must not run when client is missing")
			return nil
		})
		require.ErrorIs(t, err, ErrClientNotFound)

		mgr.cbMu.Lock()
		assert.Equal(t, StateHalfOpen, cb.state)
		assert.False(t, cb.halfOpenProbeInFlight)
		mgr.cbMu.Unlock()

		// Subsequent probe request must be allowed immediately.
		assert.True(t, mgr.IsRequestAllowed(node))
	})
}
