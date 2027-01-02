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
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/apache/skywalking-banyandb/api/common"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
)

func TestAsyncAttemptOwnership(t *testing.T) {
	t.Run("HandoffFinishesOnce", func(t *testing.T) {
		m := newAttemptTestManager(t, testNodeName)
		installFakeBreakerClock(t, m)
		attempt, err := m.BeginAttempt(testNodeName)
		require.NoError(t, err)
		client, ok := m.GetClient(testNodeName)
		require.True(t, ok)
		require.Same(t, client, attempt.Client(), "Client must return the admitted client")

		assert.Equal(t, AttemptOutcomeSuccess, attempt.Finish(nil, nil))
		before := captureBreakerState(t, m, testNodeName)
		assert.Equal(t, AttemptOutcomeStale, attempt.Finish(nil, errTransient))
		assert.Equal(t, AttemptOutcomeStale, attempt.Release())
		assert.Equal(t, before, captureBreakerState(t, m, testNodeName), "duplicate settlement must change nothing")

		seedFourFailures(t, m, testNodeName)
		second, err := m.BeginAttempt(testNodeName)
		require.NoError(t, err)
		assert.Equal(t, AttemptOutcomeFailure, second.Finish(nil, errTransient))
		cb := captureBreakerState(t, m, testNodeName)
		assert.Equal(t, StateOpen, cb.state)
		assert.Equal(t, defaultCBThreshold, cb.consecutiveFailures)
		assert.Equal(t, AttemptOutcomeStale, second.Finish(nil, errTransient))
		assert.Equal(t, cb, captureBreakerState(t, m, testNodeName), "duplicate failure must not double count")
	})

	t.Run("ConcurrentDuplicateSettlement", func(t *testing.T) {
		m := newAttemptTestManager(t, testNodeName)
		installFakeBreakerClock(t, m)
		seedFourFailures(t, m, testNodeName)
		attempt, err := m.BeginAttempt(testNodeName)
		require.NoError(t, err)

		const contenders = 16
		var (
			wg       sync.WaitGroup
			accepted atomic.Int32
			start    = make(chan struct{})
		)
		for range contenders {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if attempt.Finish(nil, errTransient) != AttemptOutcomeStale {
					accepted.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()
		assert.Equal(t, int32(1), accepted.Load(), "exactly one concurrent finish must be accepted")
		cb := captureBreakerState(t, m, testNodeName)
		assert.Equal(t, StateOpen, cb.state)
		assert.Equal(t, defaultCBThreshold, cb.consecutiveFailures)
	})

	t.Run("FinishClassification", func(t *testing.T) {
		internalCommon := common.NewErrorWithStatus(modelv1.Status_STATUS_INTERNAL_ERROR, "internal")
		tests := []struct {
			name      string
			callerErr error
			rpcErr    error
			want      AttemptOutcome
		}{
			{name: "success", want: AttemptOutcomeSuccess},
			{name: "transient_unavailable", rpcErr: errTransient, want: AttemptOutcomeFailure},
			{name: "internal_server", rpcErr: errInternal, want: AttemptOutcomeFailure},
			{name: "common_internal", rpcErr: internalCommon, want: AttemptOutcomeFailure},
			{name: "invalid_argument", rpcErr: errNonRetry, want: AttemptOutcomeNeutral},
			{name: "server_canceled_live_caller", rpcErr: status.Error(codes.Canceled, "server canceled"), want: AttemptOutcomeNeutral},
			{name: "caller_canceled_matches", callerErr: context.Canceled, rpcErr: status.Error(codes.Canceled, "caller canceled"), want: AttemptOutcomeNeutral},
			{name: "caller_deadline_matches", callerErr: context.DeadlineExceeded, rpcErr: status.Error(codes.DeadlineExceeded, "caller deadline"), want: AttemptOutcomeNeutral},
			{name: "live_server_deadline", rpcErr: status.Error(codes.DeadlineExceeded, "server deadline"), want: AttemptOutcomeFailure},
			{name: "live_caller_cancel_with_server_unavailable", callerErr: context.Canceled, rpcErr: errTransient, want: AttemptOutcomeFailure},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				m := newAttemptTestManager(t, testNodeName)
				installFakeBreakerClock(t, m)
				attempt, err := m.BeginAttempt(testNodeName)
				require.NoError(t, err)
				assert.Equal(t, tt.want, attempt.Finish(tt.callerErr, tt.rpcErr))
			})
		}
	})

	t.Run("HalfOpenProbeHandoff", func(t *testing.T) {
		t.Run("success_closes", func(t *testing.T) {
			m := newAttemptTestManager(t, testNodeName)
			clock := installFakeBreakerClock(t, m)
			openOwnedBreaker(t, m, testNodeName)
			clock.Advance(defaultCBResetTimeout)
			attempt, err := m.BeginAttempt(testNodeName)
			require.NoError(t, err)
			cb := captureBreakerState(t, m, testNodeName)
			assert.Equal(t, StateHalfOpen, cb.state)
			assert.True(t, cb.halfOpenProbeInFlight)
			assert.NotZero(t, cb.probeOwner, "BeginAttempt must own the probe")
			second, err := m.BeginAttempt(testNodeName)
			assert.Nil(t, second)
			require.ErrorIs(t, err, ErrCircuitBreakerOpen)
			assert.Equal(t, AttemptOutcomeSuccess, attempt.Finish(nil, nil))
			cb = captureBreakerState(t, m, testNodeName)
			assert.Equal(t, StateClosed, cb.state)
			assert.Equal(t, 0, cb.consecutiveFailures)
			assert.False(t, cb.halfOpenProbeInFlight)
		})
		t.Run("failure_reopens", func(t *testing.T) {
			m := newAttemptTestManager(t, testNodeName)
			clock := installFakeBreakerClock(t, m)
			openOwnedBreaker(t, m, testNodeName)
			clock.Advance(defaultCBResetTimeout)
			attempt, err := m.BeginAttempt(testNodeName)
			require.NoError(t, err)
			assert.Equal(t, AttemptOutcomeFailure, attempt.Finish(nil, errTransient))
			cb := captureBreakerState(t, m, testNodeName)
			assert.Equal(t, StateOpen, cb.state)
			assert.Equal(t, clock.Now(), cb.openTime)
			assert.False(t, cb.halfOpenProbeInFlight)
		})
		t.Run("release_allows_retry", func(t *testing.T) {
			m := newAttemptTestManager(t, testNodeName)
			clock := installFakeBreakerClock(t, m)
			openOwnedBreaker(t, m, testNodeName)
			clock.Advance(defaultCBResetTimeout)
			attempt, err := m.BeginAttempt(testNodeName)
			require.NoError(t, err)
			assert.Equal(t, AttemptOutcomeNeutral, attempt.Release())
			cb := captureBreakerState(t, m, testNodeName)
			assert.Equal(t, StateHalfOpen, cb.state)
			assert.False(t, cb.halfOpenProbeInFlight)
			next, err := m.BeginAttempt(testNodeName)
			require.NoError(t, err)
			require.NotNil(t, next)
			assert.Equal(t, AttemptOutcomeSuccess, next.Finish(nil, nil))
		})
	})

	t.Run("ReplacementAndRetireIgnoreStale", func(t *testing.T) {
		m := newAttemptTestManager(t, testNodeName)
		installFakeBreakerClock(t, m)
		stale, err := m.BeginAttempt(testNodeName)
		require.NoError(t, err)

		m.mu.Lock()
		old := m.active[testNodeName]
		m.active[testNodeName] = &managedNode[*mockClient]{client: &mockClient{}, node: old.node}
		m.installFreshClosedBreaker(testNodeName)
		m.mu.Unlock()
		for range 4 {
			fresh, beginErr := m.BeginAttempt(testNodeName)
			require.NoError(t, beginErr)
			require.Equal(t, AttemptOutcomeFailure, fresh.Finish(nil, errTransient))
		}
		before := captureBreakerState(t, m, testNodeName)
		assert.Equal(t, 4, before.consecutiveFailures)
		assert.Equal(t, AttemptOutcomeStale, stale.Finish(nil, nil))
		assert.Equal(t, AttemptOutcomeStale, stale.Finish(nil, errTransient))
		assert.Equal(t, AttemptOutcomeStale, stale.Release())
		assert.Equal(t, before, captureBreakerState(t, m, testNodeName), "stale attempt must not mutate the replacement breaker")
		fifth, err := m.BeginAttempt(testNodeName)
		require.NoError(t, err)
		assert.Equal(t, AttemptOutcomeFailure, fifth.Finish(nil, errTransient))
		assert.Equal(t, StateOpen, captureBreakerState(t, m, testNodeName).state)
	})

	t.Run("ShutdownReleasesOutstanding", func(t *testing.T) {
		addr, _ := startStoppableHealthServer(t)
		mgr, stop := newLifecycleManager(t)
		clock := installFakeBreakerClock(t, mgr)
		node := "async-stop"
		mgr.OnAddOrUpdate(buildNode(node, addr))
		for range defaultCBThreshold {
			require.Error(t, mgr.Execute(node, func(*grpc.ClientConn) error {
				return status.Error(codes.Unavailable, "open breaker")
			}))
		}
		clock.Advance(defaultCBResetTimeout)
		attempt, err := mgr.BeginAttempt(node)
		require.NoError(t, err)
		require.NotNil(t, attempt)
		require.True(t, captureBreakerState(t, mgr, node).halfOpenProbeInFlight)
		stop()
		afterStop := captureBreakerState(t, mgr, node)
		assert.False(t, afterStop.halfOpenProbeInFlight, "GracefulStop must clear owned reservations")
		assert.Equal(t, AttemptOutcomeStale, attempt.Finish(nil, nil))
		assert.Equal(t, AttemptOutcomeStale, attempt.Release())
		assert.Equal(t, afterStop, captureBreakerState(t, mgr, node), "stopped manager must ignore late completion")
	})
}

func TestAsyncAttemptUnwind(t *testing.T) {
	m := newAttemptTestManager(t, testNodeName)
	clock := installFakeBreakerClock(t, m)
	openOwnedBreaker(t, m, testNodeName)
	clock.Advance(defaultCBResetTimeout)

	func() {
		attempt, err := m.BeginAttempt(testNodeName)
		require.NoError(t, err)
		require.NotNil(t, attempt)
		defer func() {
			attempt.Release()
		}()
		// Simulate an unwind between admission and ownership transfer.
	}()
	cb := captureBreakerState(t, m, testNodeName)
	assert.Equal(t, StateHalfOpen, cb.state)
	assert.False(t, cb.halfOpenProbeInFlight, "panic/unwind cleanup must release the owned probe")
	next, err := m.BeginAttempt(testNodeName)
	require.NoError(t, err)
	require.NotNil(t, next)
	assert.Equal(t, AttemptOutcomeSuccess, next.Finish(nil, nil))
	assert.False(t, errors.Is(err, ErrCircuitBreakerOpen))
}
