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
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/apache/skywalking-banyandb/pkg/logger"
)

type attemptBreakerSnapshot struct {
	lastFailureTime       time.Time
	openTime              time.Time
	state                 CircuitState
	consecutiveFailures   int
	halfOpenProbeInFlight bool
}

func snapshotBreaker(t *testing.T, mgr *ConnManager[*grpc.ClientConn], node string) attemptBreakerSnapshot {
	t.Helper()
	mgr.cbMu.RLock()
	defer mgr.cbMu.RUnlock()
	cb := mgr.cbStates[node]
	require.NotNil(t, cb, "breaker state for %s must exist", node)
	return attemptBreakerSnapshot{
		lastFailureTime:       cb.lastFailureTime,
		openTime:              cb.openTime,
		state:                 cb.state,
		consecutiveFailures:   cb.consecutiveFailures,
		halfOpenProbeInFlight: cb.halfOpenProbeInFlight,
	}
}

func TestOwnedAttemptStaleCompletion(t *testing.T) {
	aCases := []struct {
		name string
		msg  string
		code codes.Code
	}{
		{name: "success", code: codes.OK},
		{name: "invalid_argument", code: codes.InvalidArgument, msg: "stale invalid argument"},
		{name: "unavailable", code: codes.Unavailable, msg: "stale unavailable"},
	}
	bCases := []struct {
		name string
		msg  string
		code codes.Code
	}{
		{name: "success", code: codes.OK},
		{name: "neutral", code: codes.InvalidArgument, msg: "probe neutral"},
		{name: "failure", code: codes.Unavailable, msg: "probe unavailable"},
	}
	for _, aCase := range aCases {
		for _, bCase := range bCases {
			t.Run(aCase.name+"_"+bCase.name, func(t *testing.T) {
				aEntered := make(chan struct{})
				releaseA := make(chan struct{})
				var releaseAOnce sync.Once
				releaseAFn := func() { releaseAOnce.Do(func() { close(releaseA) }) }
				t.Cleanup(releaseAFn)

				bEntered := make(chan struct{})
				releaseB := make(chan struct{})
				var releaseBOnce sync.Once
				releaseBFn := func() { releaseBOnce.Do(func() { close(releaseB) }) }
				t.Cleanup(releaseBFn)

				srv := &scriptedHealthServer{}
				srv.next = func(ctx context.Context, call int) error {
					switch {
					case call == 1:
						close(aEntered)
						select {
						case <-ctx.Done():
							return status.FromContextError(ctx.Err()).Err()
						case <-releaseA:
						}
						if aCase.code == codes.OK {
							return nil
						}
						return status.Error(aCase.code, aCase.msg)
					case call >= 2 && call <= defaultCBThreshold+1:
						return status.Error(codes.Unavailable, "transient overload")
					case call == defaultCBThreshold+2:
						close(bEntered)
						select {
						case <-ctx.Done():
							return status.FromContextError(ctx.Err()).Err()
						case <-releaseB:
						}
						if bCase.code == codes.OK {
							return nil
						}
						return status.Error(bCase.code, bCase.msg)
					default:
						return nil
					}
				}
				addr := serveBlockedHealth(t, srv)

				mgr := NewConnManager(ConnManagerConfig[*grpc.ClientConn]{
					Handler:             &healthConnectionHandler{},
					Logger:              logger.GetLogger("test-owned-attempt-integration"),
					HealthCheckInterval: 0,
					HealthCheckTimeout:  time.Second,
				})
				t.Cleanup(mgr.GracefulStop)
				clock := installFakeBreakerClock(t, mgr)

				node := "owned-attempt-" + aCase.name + "-" + bCase.name
				mgr.OnAddOrUpdate(buildNode(node, addr))
				require.Equal(t, 1, mgr.ActiveCount())

				callRPC := func(ctx context.Context) error {
					return mgr.Execute(node, func(conn *grpc.ClientConn) error {
						_, requestErr := grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: "rpc"})
						return requestErr
					})
				}

				aResultCh := make(chan error, 1)
				go func() { aResultCh <- callRPC(context.Background()) }()
				select {
				case <-aEntered:
				case aErr := <-aResultCh:
					t.Fatalf("stale call A returned before reaching the server: %v", aErr)
				case <-time.After(10 * time.Second):
					t.Fatal("timed out waiting for stale call A to reach the server")
				}

				for range defaultCBThreshold {
					failureErr := callRPC(context.Background())
					require.Equal(t, codes.Unavailable, status.Code(failureErr))
				}
				require.Equal(t, defaultCBThreshold+1, srv.callCount())
				require.ErrorIs(t, callRPC(context.Background()), ErrCircuitBreakerOpen)
				require.Equal(t, defaultCBThreshold+1, srv.callCount())

				require.Equal(t, StateOpen, snapshotBreaker(t, mgr, node).state)
				clock.Advance(defaultCBResetTimeout)

				bResultCh := make(chan error, 1)
				go func() { bResultCh <- callRPC(context.Background()) }()
				select {
				case <-bEntered:
				case bErr := <-bResultCh:
					t.Fatalf("probe call B returned before reaching the server: %v", bErr)
				case <-time.After(10 * time.Second):
					t.Fatal("timed out waiting for probe call B to reach the server")
				}

				before := snapshotBreaker(t, mgr, node)
				require.Equal(t, StateHalfOpen, before.state)
				require.True(t, before.halfOpenProbeInFlight)
				require.ErrorIs(t, callRPC(context.Background()), ErrCircuitBreakerOpen)
				require.Equal(t, defaultCBThreshold+2, srv.callCount(), "rejected call C must not reach the server")

				releaseAFn()
				aResult := awaitResult(t, aResultCh, "stale call A result")
				if aCase.code == codes.OK {
					require.NoError(t, aResult)
				} else {
					require.Equal(t, aCase.code, status.Code(aResult))
					require.Contains(t, aResult.Error(), aCase.msg)
				}

				assert.Equal(t, before, snapshotBreaker(t, mgr, node), "stale call A completion must not change probe B state")
				require.ErrorIs(t, callRPC(context.Background()), ErrCircuitBreakerOpen)
				require.Equal(t, defaultCBThreshold+2, srv.callCount(), "call C after stale A must still be rejected without a server call")
				assert.Equal(t, before, snapshotBreaker(t, mgr, node), "denied call C must not change probe B state")

				releaseBFn()
				bResult := awaitResult(t, bResultCh, "probe call B result")
				switch bCase.code {
				case codes.OK:
					require.NoError(t, bResult)
					after := snapshotBreaker(t, mgr, node)
					assert.Equal(t, StateClosed, after.state)
					assert.Equal(t, 0, after.consecutiveFailures)
					assert.False(t, after.halfOpenProbeInFlight)
					require.NoError(t, callRPC(context.Background()))
					assert.Equal(t, defaultCBThreshold+3, srv.callCount(), "call D must be the eighth server call")
				case codes.InvalidArgument:
					assert.Equal(t, codes.InvalidArgument, status.Code(bResult))
					after := snapshotBreaker(t, mgr, node)
					assert.Equal(t, StateHalfOpen, after.state)
					assert.False(t, after.halfOpenProbeInFlight)
					assert.Equal(t, before.consecutiveFailures, after.consecutiveFailures)
					require.NoError(t, callRPC(context.Background()), "a neutral probe must allow immediate retry")
					assert.Equal(t, defaultCBThreshold+3, srv.callCount(), "retry D must be the eighth server call")
					assert.Equal(t, StateClosed, snapshotBreaker(t, mgr, node).state)
				case codes.Unavailable:
					assert.Equal(t, codes.Unavailable, status.Code(bResult))
					after := snapshotBreaker(t, mgr, node)
					assert.Equal(t, StateOpen, after.state)
					assert.False(t, after.halfOpenProbeInFlight)
					assert.Equal(t, before.consecutiveFailures+1, after.consecutiveFailures)
					require.ErrorIs(t, callRPC(context.Background()), ErrCircuitBreakerOpen, "failed probe must require a full new cooldown")
					assert.Equal(t, defaultCBThreshold+2, srv.callCount(), "denied call during new cooldown must not reach the server")
					clock.Advance(defaultCBResetTimeout)
					require.NoError(t, callRPC(context.Background()))
					assert.Equal(t, defaultCBThreshold+3, srv.callCount(), "post-cooldown probe D must be the eighth server call")
					assert.Equal(t, StateClosed, snapshotBreaker(t, mgr, node).state)
				default:
					t.Fatalf("unexpected probe outcome code %v", bCase.code)
				}
			})
		}
	}
}
