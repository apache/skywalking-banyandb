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
	"fmt"
	"sync"
	"sync/atomic"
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

type fakeBreakerClock struct {
	now  time.Time
	lock sync.Mutex
}

func newFakeBreakerClock() *fakeBreakerClock {
	return &fakeBreakerClock{now: time.Unix(1_700_000_000, 0).UTC()}
}

func (c *fakeBreakerClock) Now() time.Time {
	c.lock.Lock()
	defer c.lock.Unlock()
	return c.now
}

func (c *fakeBreakerClock) Advance(d time.Duration) {
	c.lock.Lock()
	defer c.lock.Unlock()
	c.now = c.now.Add(d)
}

func installFakeBreakerClock[C Client](t *testing.T, m *ConnManager[C]) *fakeBreakerClock {
	t.Helper()
	clock := newFakeBreakerClock()
	m.breakerNow = clock.Now
	return clock
}

func newAttemptTestManager(t *testing.T, nodes ...string) *ConnManager[*mockClient] {
	t.Helper()
	m := newTestConnManager()
	for _, node := range nodes {
		addTestClient(m, node)
	}
	t.Cleanup(func() {
		for _, node := range nodes {
			removeTestClient(m, node)
		}
		m.GracefulStop()
	})
	return m
}

func TestOwnedAttemptCycles(t *testing.T) {
	t.Run("Boundary", func(t *testing.T) {
		const boundary = 60 * time.Second
		m := newAttemptTestManager(t, testNodeName)
		clock := installFakeBreakerClock(t, m)
		m.RecordSuccess(testNodeName)

		for i := 0; i < 3; i++ {
			m.RecordFailure(testNodeName, errTransient)
		}
		cb := captureBreakerState(t, m, testNodeName)
		assert.Equal(t, StateClosed, cb.state)
		assert.Equal(t, 3, cb.consecutiveFailures)

		m.RecordFailure(testNodeName, errNonRetry)
		cb = captureBreakerState(t, m, testNodeName)
		assert.Equal(t, 3, cb.consecutiveFailures, "neutral evidence must preserve the failure streak")
		assert.Equal(t, StateClosed, cb.state)

		m.RecordFailure(testNodeName, errTransient)
		cb = captureBreakerState(t, m, testNodeName)
		assert.Equal(t, 4, cb.consecutiveFailures)
		assert.Equal(t, StateClosed, cb.state)
		assert.True(t, m.IsRequestAllowed(testNodeName))

		openedAt := clock.Now()
		m.RecordFailure(testNodeName, errTransient)
		cb = captureBreakerState(t, m, testNodeName)
		require.Equal(t, StateOpen, cb.state)
		assert.Equal(t, defaultCBThreshold, cb.consecutiveFailures)
		assert.Equal(t, openedAt, cb.openTime)
		assert.False(t, m.IsRequestAllowed(testNodeName))

		clock.Advance(boundary - time.Nanosecond)
		assert.False(t, m.IsRequestAllowed(testNodeName), "one nanosecond before the boundary must stay open")
		cb = captureBreakerState(t, m, testNodeName)
		assert.Equal(t, StateOpen, cb.state)
		assert.False(t, cb.halfOpenProbeInFlight)

		clock.Advance(time.Nanosecond)
		assert.True(t, m.IsRequestAllowed(testNodeName), "exact 60s boundary must allow the single direct probe")
		cb = captureBreakerState(t, m, testNodeName)
		assert.Equal(t, StateHalfOpen, cb.state)
		assert.True(t, cb.halfOpenProbeInFlight)
		assert.Zero(t, cb.probeOwner, "direct admission must not leave an owner ID")
		assert.False(t, m.IsRequestAllowed(testNodeName), "direct probe must occupy the single half-open slot")

		m.RecordSuccess(testNodeName)
		cb = captureBreakerState(t, m, testNodeName)
		assert.Equal(t, StateClosed, cb.state)
		assert.Zero(t, cb.consecutiveFailures)
		assert.False(t, cb.halfOpenProbeInFlight)

		for i := 0; i < defaultCBThreshold; i++ {
			m.RecordFailure(testNodeName, errTransient)
		}
		clock.Advance(boundary)
		const contenders = 16
		start := make(chan struct{})
		results := make(chan bool, contenders)
		var wg sync.WaitGroup
		for range contenders {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				results <- m.IsRequestAllowed(testNodeName)
			}()
		}
		close(start)
		wg.Wait()
		close(results)
		var admitted atomic.Int64
		for result := range results {
			if result {
				admitted.Add(1)
			}
		}
		assert.Equal(t, int64(1), admitted.Load(), "exactly one of 16 concurrent direct contenders may claim the probe")
		cb = captureBreakerState(t, m, testNodeName)
		assert.Equal(t, StateHalfOpen, cb.state)
		assert.True(t, cb.halfOpenProbeInFlight)
		assert.Zero(t, cb.probeOwner)
		assert.False(t, m.IsRequestAllowed(testNodeName))

		m.ReleaseHalfOpenProbe(testNodeName)
		assert.True(t, m.IsRequestAllowed(testNodeName), "direct release must allow immediate retry")
		cb = captureBreakerState(t, m, testNodeName)
		assert.Equal(t, StateHalfOpen, cb.state)
		assert.True(t, cb.halfOpenProbeInFlight)
		assert.Zero(t, cb.probeOwner)
		m.RecordSuccess(testNodeName)
	})

	t.Run("StaleSuccessAfterRecovery", func(t *testing.T) {
		m := newAttemptTestManager(t, testNodeName)
		clock := installFakeBreakerClock(t, m)
		stale := mustBeginAttempt(t, m, testNodeName)
		openOwnedBreaker(t, m, testNodeName)
		clock.Advance(60 * time.Second)
		probe := mustBeginAttempt(t, m, testNodeName)
		require.True(t, probe.probe)
		probe.finish(requestOutcomeSuccess)
		for range 4 {
			recordOwnedOutcome(t, m, testNodeName, requestOutcomeFailure)
		}
		before := captureBreakerState(t, m, testNodeName)
		require.Equal(t, 4, before.consecutiveFailures)
		require.Equal(t, StateClosed, before.state)
		stale.finish(requestOutcomeSuccess)
		assert.Equal(t, before, captureBreakerState(t, m, testNodeName), "stale success after recovery must not erase four fresh failures")
		recordOwnedOutcome(t, m, testNodeName, requestOutcomeFailure)
		assert.Equal(t, StateOpen, captureBreakerState(t, m, testNodeName).state, "fifth fresh failure must still open the breaker")
	})

	t.Run("StaleFailureAfterRecovery", func(t *testing.T) {
		m := newAttemptTestManager(t, testNodeName)
		clock := installFakeBreakerClock(t, m)
		stale := mustBeginAttempt(t, m, testNodeName)
		openOwnedBreaker(t, m, testNodeName)
		clock.Advance(60 * time.Second)
		probe := mustBeginAttempt(t, m, testNodeName)
		require.True(t, probe.probe)
		probe.finish(requestOutcomeSuccess)
		for range 3 {
			recordOwnedOutcome(t, m, testNodeName, requestOutcomeFailure)
		}
		before := captureBreakerState(t, m, testNodeName)
		require.Equal(t, 3, before.consecutiveFailures)
		stale.finish(requestOutcomeFailure)
		assert.Equal(t, before, captureBreakerState(t, m, testNodeName), "stale failure after recovery must not count")
		recordOwnedOutcome(t, m, testNodeName, requestOutcomeFailure)
		after := captureBreakerState(t, m, testNodeName)
		assert.Equal(t, 4, after.consecutiveFailures, "fourth fresh failure must remain countable")
		assert.Equal(t, StateClosed, after.state, "late stale failure must not open the breaker")
	})

	staleWhileOpen := []struct {
		name    string
		outcome requestOutcome
	}{
		{name: "success", outcome: requestOutcomeSuccess},
		{name: "failure", outcome: requestOutcomeFailure},
	}
	for _, tc := range staleWhileOpen {
		t.Run("StaleResultWhileOpen/"+tc.name, func(t *testing.T) {
			m := newAttemptTestManager(t, testNodeName)
			clock := installFakeBreakerClock(t, m)
			stale := mustBeginAttempt(t, m, testNodeName)
			openOwnedBreaker(t, m, testNodeName)
			clock.Advance(time.Second)
			before := captureBreakerState(t, m, testNodeName)
			require.Equal(t, StateOpen, before.state)
			stale.finish(tc.outcome)
			assert.Equal(t, before, captureBreakerState(t, m, testNodeName), "stale result while open must not change opening state or time")
		})
	}

	t.Run("ConcurrentClosedSiblings", func(t *testing.T) {
		m := newAttemptTestManager(t, testNodeName)
		installFakeBreakerClock(t, m)
		first := mustBeginAttempt(t, m, testNodeName)
		second := mustBeginAttempt(t, m, testNodeName)
		recordOwnedOutcome(t, m, testNodeName, requestOutcomeFailure)
		first.finish(requestOutcomeSuccess)
		second.finish(requestOutcomeFailure)
		snap := captureBreakerState(t, m, testNodeName)
		assert.Equal(t, 1, snap.consecutiveFailures, "closed sibling success must leave a later sibling failure countable")
		assert.Equal(t, StateClosed, snap.state)
	})

	t.Run("DirectClosedSuccessKeepsOwnedSibling", func(t *testing.T) {
		m := newAttemptTestManager(t, testNodeName)
		installFakeBreakerClock(t, m)
		owned := mustBeginAttempt(t, m, testNodeName)
		m.RecordSuccess(testNodeName)
		owned.finish(requestOutcomeFailure)
		snap := captureBreakerState(t, m, testNodeName)
		assert.Equal(t, 1, snap.consecutiveFailures)
		assert.Equal(t, StateClosed, snap.state)
	})

	t.Run("DuplicateClosedFailure", func(t *testing.T) {
		m := newAttemptTestManager(t, testNodeName)
		installFakeBreakerClock(t, m)
		dup := mustBeginAttempt(t, m, testNodeName)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				dup.finish(requestOutcomeFailure)
			}()
		}
		close(start)
		wg.Wait()
		require.Equal(t, 1, captureBreakerState(t, m, testNodeName).consecutiveFailures, "duplicate finish must increment only once")
		for range 3 {
			recordOwnedOutcome(t, m, testNodeName, requestOutcomeFailure)
		}
		require.Equal(t, 4, captureBreakerState(t, m, testNodeName).consecutiveFailures)
		fourth := mustBeginAttempt(t, m, testNodeName)
		fourth.finish(requestOutcomeFailure)
		after := captureBreakerState(t, m, testNodeName)
		assert.Equal(t, StateOpen, after.state)
		assert.Equal(t, defaultCBThreshold, after.consecutiveFailures)
		requireAdmissionDenied(t, m, testNodeName)
	})

	for _, tc := range []struct {
		name    string
		outcome requestOutcome
	}{
		{name: "neutral", outcome: requestOutcomeNeutral},
		{name: "success", outcome: requestOutcomeSuccess},
		{name: "failure", outcome: requestOutcomeFailure},
	} {
		t.Run("DuplicateProbeWithNewOwner/"+tc.name, func(t *testing.T) {
			m := newAttemptTestManager(t, testNodeName)
			clock := installFakeBreakerClock(t, m)
			openOwnedBreaker(t, m, testNodeName)
			clock.Advance(60 * time.Second)
			probeA := mustBeginAttempt(t, m, testNodeName)
			require.True(t, probeA.probe)
			probeA.finish(requestOutcomeNeutral)
			released := captureBreakerState(t, m, testNodeName)
			require.Equal(t, StateHalfOpen, released.state)
			require.False(t, released.halfOpenProbeInFlight)

			probeB := mustBeginAttempt(t, m, testNodeName)
			require.True(t, probeB.probe)
			occupied := captureBreakerState(t, m, testNodeName)
			require.Equal(t, StateHalfOpen, occupied.state)
			require.True(t, occupied.halfOpenProbeInFlight)
			require.Equal(t, probeB.epoch, occupied.probeOwner)

			probeA.finish(tc.outcome)
			require.Equal(t, occupied, captureBreakerState(t, m, testNodeName))
			requireAdmissionDenied(t, m, testNodeName)
			probeB.finish(requestOutcomeSuccess)
			assert.Equal(t, StateClosed, captureBreakerState(t, m, testNodeName).state)
		})
	}

	t.Run("PanicProbeCleanup", func(t *testing.T) {
		m := newAttemptTestManager(t, testNodeName)
		clock := installFakeBreakerClock(t, m)
		openOwnedBreaker(t, m, testNodeName)
		clock.Advance(60 * time.Second)
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			_ = m.Execute(testNodeName, func(_ *mockClient) error {
				panic("probe panic")
			})
		}()
		require.Equal(t, "probe panic", recovered)
		afterPanic := captureBreakerState(t, m, testNodeName)
		assert.Equal(t, StateHalfOpen, afterPanic.state)
		assert.False(t, afterPanic.halfOpenProbeInFlight)
		assert.Zero(t, afterPanic.probeOwner)
		assert.Equal(t, defaultCBThreshold, afterPanic.consecutiveFailures)
		require.NoError(t, m.Execute(testNodeName, func(_ *mockClient) error { return nil }))
		closed := captureBreakerState(t, m, testNodeName)
		assert.Equal(t, StateClosed, closed.state)
		assert.Zero(t, closed.consecutiveFailures)
	})

	directWriters := []struct {
		mutate func(*ConnManager[*mockClient], string)
		name   string
	}{
		{name: "release_half_open_probe", mutate: func(m *ConnManager[*mockClient], node string) { m.ReleaseHalfOpenProbe(node) }},
		{name: "record_success", mutate: func(m *ConnManager[*mockClient], node string) { m.RecordSuccess(node) }},
		{name: "record_failure_unavailable", mutate: func(m *ConnManager[*mockClient], node string) { m.RecordFailure(node, errTransient) }},
		{name: "record_failure_invalid_argument", mutate: func(m *ConnManager[*mockClient], node string) { m.RecordFailure(node, errNonRetry) }},
	}
	for _, row := range directWriters {
		t.Run("DirectWritersDuringOwnedProbe/"+row.name, func(t *testing.T) {
			m := newAttemptTestManager(t, testNodeName)
			clock := installFakeBreakerClock(t, m)
			openOwnedBreaker(t, m, testNodeName)
			clock.Advance(60 * time.Second)
			owner := mustBeginAttempt(t, m, testNodeName)
			require.True(t, owner.probe)
			before := captureBreakerState(t, m, testNodeName)
			require.True(t, before.halfOpenProbeInFlight)
			require.NotZero(t, before.probeOwner)
			row.mutate(m, testNodeName)
			assert.Equal(t, before, captureBreakerState(t, m, testNodeName), "direct writer must not mutate an occupied owned probe")
			requireAdmissionDenied(t, m, testNodeName)
			owner.finish(requestOutcomeSuccess)
			after := captureBreakerState(t, m, testNodeName)
			assert.Equal(t, StateClosed, after.state)
			assert.Zero(t, after.consecutiveFailures)
		})
	}
}

type breakerStateSnapshot struct {
	lastFailureTime       time.Time
	openTime              time.Time
	state                 CircuitState
	consecutiveFailures   int
	halfOpenProbeInFlight bool
	epoch                 uint64
	probeOwner            uint64
}

func captureBreakerState[C Client](t *testing.T, m *ConnManager[C], node string) breakerStateSnapshot {
	t.Helper()
	m.cbMu.RLock()
	defer m.cbMu.RUnlock()
	cb := m.cbStates[node]
	require.NotNil(t, cb, "breaker state for %s must exist", node)
	return breakerStateSnapshot{
		lastFailureTime:       cb.lastFailureTime,
		openTime:              cb.openTime,
		state:                 cb.state,
		consecutiveFailures:   cb.consecutiveFailures,
		halfOpenProbeInFlight: cb.halfOpenProbeInFlight,
		epoch:                 cb.epoch,
		probeOwner:            cb.probeOwner,
	}
}

func mustBeginAttempt[C Client](t *testing.T, m *ConnManager[C], node string) *requestAttempt[C] {
	t.Helper()
	attempt, err := m.beginRequest(node)
	require.NoError(t, err)
	require.NotNil(t, attempt)
	return attempt
}

func requireAdmissionDenied[C Client](t *testing.T, m *ConnManager[C], node string) {
	t.Helper()
	attempt, err := m.beginRequest(node)
	require.Nil(t, attempt)
	require.ErrorIs(t, err, ErrCircuitBreakerOpen)
	require.Contains(t, err.Error(), node)
}

func recordOwnedOutcome[C Client](t *testing.T, m *ConnManager[C], node string, outcome requestOutcome) {
	t.Helper()
	attempt := mustBeginAttempt(t, m, node)
	attempt.finish(outcome)
}

func openOwnedBreaker[C Client](t *testing.T, m *ConnManager[C], node string) {
	t.Helper()
	for range defaultCBThreshold {
		recordOwnedOutcome(t, m, node, requestOutcomeFailure)
	}
}

func newLifecycleManager(t *testing.T) (*ConnManager[*grpc.ClientConn], func()) {
	t.Helper()
	handler := &healthConnectionHandler{}
	mgr := NewConnManager(ConnManagerConfig[*grpc.ClientConn]{
		Handler:             handler,
		Logger:              logger.GetLogger("test-owned-attempt-lifecycle"),
		HealthCheckInterval: 0,
		HealthCheckTimeout:  time.Second,
	})
	var stopOnce sync.Once
	stop := func() { stopOnce.Do(mgr.GracefulStop) }
	t.Cleanup(stop)
	return mgr, stop
}

func startStoppableHealthServer(t *testing.T) (string, func()) {
	t.Helper()
	addr, stop := startHealthServer(t)
	var stopOnce sync.Once
	stopFn := func() { stopOnce.Do(stop) }
	t.Cleanup(stopFn)
	return addr, stopFn
}

func startGateAfterCheck(t *testing.T, mgr *ConnManager[*grpc.ClientConn], node string, resultErr error) (<-chan struct{}, func(), <-chan error) {
	t.Helper()
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
	result := make(chan error, 1)
	go func() {
		result <- mgr.Execute(node, func(conn *grpc.ClientConn) error {
			if checkErr := checkServing(conn); checkErr != nil {
				return checkErr
			}
			close(entered)
			<-release
			return resultErr
		})
	}()
	t.Cleanup(releaseFn)
	return entered, releaseFn, result
}

func awaitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func awaitResult(t *testing.T, ch <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		return nil
	}
}

func TestOwnedAttemptLifecycle(t *testing.T) {
	t.Run("ReplacementIgnoresStaleCompletion", func(t *testing.T) {
		for _, route := range []string{"OnAddOrUpdate", "ReconnectAll"} {
			histories := []struct {
				staleErr             error
				name                 string
				freshFailures        int
				expectOpenAfterExtra bool
			}{
				{name: "stale_success", staleErr: nil, freshFailures: 4, expectOpenAfterExtra: true},
				{name: "stale_failure", staleErr: status.Error(codes.Unavailable, "stale failure"), freshFailures: 3, expectOpenAfterExtra: false},
			}
			for _, history := range histories {
				t.Run(route+"/"+history.name, func(t *testing.T) {
					addr1, _ := startStoppableHealthServer(t)
					addr2, _ := startStoppableHealthServer(t)
					mgr, _ := newLifecycleManager(t)
					installFakeBreakerClock(t, mgr)
					node := "lifecycle-" + route + "-" + history.name
					mgr.OnAddOrUpdate(buildNode(node, addr1))
					require.Equal(t, 1, mgr.ActiveCount())
					oldClient, found := mgr.GetClient(node)
					require.True(t, found)

					entered, release, resultCh := startGateAfterCheck(t, mgr, node, history.staleErr)
					awaitSignal(t, entered, "gated old attempt after Check")

					switch route {
					case "OnAddOrUpdate":
						mgr.OnAddOrUpdate(buildNode(node, addr2))
					case "ReconnectAll":
						mgr.ReconnectAll()
					}
					require.Equal(t, 1, mgr.ActiveCount())
					newClient, found := mgr.GetClient(node)
					require.True(t, found)
					require.NotSame(t, oldClient, newClient, "replacement must publish a new connection pointer")
					fresh := captureBreakerState(t, mgr, node)
					require.Equal(t, StateClosed, fresh.state)
					require.Zero(t, fresh.consecutiveFailures)
					require.False(t, fresh.halfOpenProbeInFlight)
					require.Zero(t, fresh.probeOwner)

					for range history.freshFailures {
						failErr := mgr.Execute(node, func(_ *grpc.ClientConn) error {
							return status.Error(codes.Unavailable, "fresh failure")
						})
						require.Equal(t, codes.Unavailable, status.Code(failErr))
					}
					beforeRelease := captureBreakerState(t, mgr, node)
					require.Equal(t, history.freshFailures, beforeRelease.consecutiveFailures)
					require.Equal(t, StateClosed, beforeRelease.state)

					release()
					staleResult := awaitResult(t, resultCh, "stale old connection completion")
					if history.staleErr == nil {
						require.NoError(t, staleResult)
					} else {
						require.Equal(t, codes.Unavailable, status.Code(staleResult))
					}
					assert.Equal(t, beforeRelease, captureBreakerState(t, mgr, node), "stale old completion must not change the replacement state")

					extraErr := mgr.Execute(node, func(_ *grpc.ClientConn) error {
						return status.Error(codes.Unavailable, "extra fresh failure")
					})
					require.Equal(t, codes.Unavailable, status.Code(extraErr))
					after := captureBreakerState(t, mgr, node)
					if history.expectOpenAfterExtra {
						assert.Equal(t, StateOpen, after.state)
						assert.Equal(t, defaultCBThreshold, after.consecutiveFailures)
					} else {
						assert.Equal(t, StateClosed, after.state)
						assert.Equal(t, 4, after.consecutiveFailures)
					}
				})
			}
		}
	})

	t.Run("ReplaceDuringOwnedHalfOpen", func(t *testing.T) {
		addr1, _ := startStoppableHealthServer(t)
		addr2, _ := startStoppableHealthServer(t)
		mgr, _ := newLifecycleManager(t)
		clock := installFakeBreakerClock(t, mgr)
		node := "lifecycle-half-open"
		mgr.OnAddOrUpdate(buildNode(node, addr1))
		require.Equal(t, 1, mgr.ActiveCount())
		oldClient, found := mgr.GetClient(node)
		require.True(t, found)

		for range defaultCBThreshold {
			openErr := mgr.Execute(node, func(_ *grpc.ClientConn) error {
				return status.Error(codes.Unavailable, "open breaker")
			})
			require.Equal(t, codes.Unavailable, status.Code(openErr))
		}
		clock.Advance(60 * time.Second)
		entered, release, resultCh := startGateAfterCheck(t, mgr, node, nil)
		awaitSignal(t, entered, "owned half-open probe after Check")
		probeState := captureBreakerState(t, mgr, node)
		require.Equal(t, StateHalfOpen, probeState.state)
		require.True(t, probeState.halfOpenProbeInFlight)
		require.NotZero(t, probeState.probeOwner)

		mgr.OnAddOrUpdate(buildNode(node, addr2))
		require.Equal(t, 1, mgr.ActiveCount())
		newClient, found := mgr.GetClient(node)
		require.True(t, found)
		require.NotSame(t, oldClient, newClient)
		fresh := captureBreakerState(t, mgr, node)
		assert.Equal(t, StateClosed, fresh.state)
		assert.Zero(t, fresh.consecutiveFailures)
		assert.False(t, fresh.halfOpenProbeInFlight)
		assert.Zero(t, fresh.probeOwner)

		require.NoError(t, mgr.Execute(node, checkServing), "new connection must be admitted immediately")
		freshFailureErr := mgr.Execute(node, func(_ *grpc.ClientConn) error {
			return status.Error(codes.Unavailable, "fresh failure")
		})
		require.Equal(t, codes.Unavailable, status.Code(freshFailureErr))
		beforeRelease := captureBreakerState(t, mgr, node)
		require.Equal(t, 1, beforeRelease.consecutiveFailures)
		release()
		require.NoError(t, awaitResult(t, resultCh, "old half-open probe completion"))
		assert.Equal(t, beforeRelease, captureBreakerState(t, mgr, node), "old owned probe completion must not affect replacement")
	})

	t.Run("OnDeleteHealthyRetainsClient", func(t *testing.T) {
		addr, _ := startStoppableHealthServer(t)
		mgr, _ := newLifecycleManager(t)
		node := "lifecycle-retained"
		mgr.OnAddOrUpdate(buildNode(node, addr))
		require.Equal(t, 1, mgr.ActiveCount())
		beforeClient, found := mgr.GetClient(node)
		require.True(t, found)

		mgr.OnDelete(buildNode(node, addr))
		afterClient, found := mgr.GetClient(node)
		require.True(t, found, "healthy retained client must remain active after discovery deletion")
		require.Same(t, beforeClient, afterClient, "retained client pointer must be identical")
		failErr := mgr.Execute(node, func(_ *grpc.ClientConn) error {
			return status.Error(codes.Unavailable, "current failure")
		})
		require.Equal(t, codes.Unavailable, status.Code(failErr))
		snap := captureBreakerState(t, mgr, node)
		assert.Equal(t, 1, snap.consecutiveFailures, "current failure after retained deletion must count")
		assert.Equal(t, StateClosed, snap.state)
	})

	t.Run("UnhealthyRemovalWithoutReplacement", func(t *testing.T) {
		addr, stop := startStoppableHealthServer(t)
		mgr, _ := newLifecycleManager(t)
		node := "lifecycle-unhealthy-delete"
		mgr.OnAddOrUpdate(buildNode(node, addr))
		entered, release, resultCh := startGateAfterCheck(t, mgr, node, nil)
		awaitSignal(t, entered, "gated attempt after Check")
		stop()
		mgr.OnDelete(buildNode(node, addr))
		require.Zero(t, mgr.ActiveCount())
		require.Zero(t, mgr.EvictableCount())
		_, found := mgr.GetClient(node)
		require.False(t, found)
		detached := captureBreakerState(t, mgr, node)
		release()
		require.NoError(t, awaitResult(t, resultCh, "gated attempt after unhealthy removal"))
		assert.Equal(t, detached, captureBreakerState(t, mgr, node), "stale completion after removal must not write state")
		require.Zero(t, mgr.ActiveCount(), "unhealthy removal must not recreate the node")
		_, found = mgr.GetClient(node)
		require.False(t, found)
	})

	t.Run("GracefulStopGatedProbe", func(t *testing.T) {
		addr, _ := startStoppableHealthServer(t)
		mgr, stop := newLifecycleManager(t)
		clock := installFakeBreakerClock(t, mgr)
		node := "lifecycle-stop"
		mgr.OnAddOrUpdate(buildNode(node, addr))
		for range defaultCBThreshold {
			openErr := mgr.Execute(node, func(_ *grpc.ClientConn) error {
				return status.Error(codes.Unavailable, "open breaker")
			})
			require.Equal(t, codes.Unavailable, status.Code(openErr))
		}
		clock.Advance(60 * time.Second)
		entered, release, resultCh := startGateAfterCheck(t, mgr, node, nil)
		awaitSignal(t, entered, "gated probe after Check")
		probeState := captureBreakerState(t, mgr, node)
		require.Equal(t, StateHalfOpen, probeState.state)
		require.True(t, probeState.halfOpenProbeInFlight)

		stopDone := make(chan struct{})
		go func() {
			stop()
			close(stopDone)
		}()
		select {
		case <-stopDone:
		case <-time.After(5 * time.Second):
			t.Fatal("GracefulStop blocked on gated completion")
		}
		require.Zero(t, mgr.ActiveCount())
		_, found := mgr.GetClient(node)
		require.False(t, found)
		afterStop := captureBreakerState(t, mgr, node)
		assert.False(t, afterStop.halfOpenProbeInFlight, "GracefulStop must clear owned reservations")
		assert.Zero(t, afterStop.probeOwner)
		require.ErrorIs(t, mgr.Execute(node, func(*grpc.ClientConn) error { return nil }), ErrClientNotFound)
		release()
		require.NoError(t, awaitResult(t, resultCh, "gated completion after stop"))
		assert.Equal(t, afterStop, captureBreakerState(t, mgr, node), "stopped manager must ignore late completion")
		require.Zero(t, mgr.ActiveCount())
	})

	t.Run("ReconnectPublicationResetsBreaker", func(t *testing.T) {
		addr, stop := startStoppableHealthServer(t)
		mgr, _ := newLifecycleManager(t)
		node := "lifecycle-reconnect"
		mgr.OnAddOrUpdate(buildNode(node, addr))
		require.Equal(t, 1, mgr.ActiveCount())
		for range defaultCBThreshold {
			failErr := mgr.Execute(node, func(_ *grpc.ClientConn) error {
				return status.Error(codes.Unavailable, "open before eviction")
			})
			require.Equal(t, codes.Unavailable, status.Code(failErr))
		}
		require.Equal(t, StateOpen, captureBreakerState(t, mgr, node).state)

		stop()
		mgr.FailoverNode(node)
		require.Zero(t, mgr.ActiveCount())
		require.Equal(t, 1, mgr.EvictableCount())

		_, stopRestarted := startHealthServerOnAddr(t, addr)
		var restartOnce sync.Once
		stopRestartedFn := func() { restartOnce.Do(stopRestarted) }
		t.Cleanup(stopRestartedFn)
		require.Eventually(t, func() bool {
			return mgr.ActiveCount() == 1
		}, 10*time.Second, 50*time.Millisecond, "node must reconnect to the restarted server")
		snap := captureBreakerState(t, mgr, node)
		assert.Equal(t, StateClosed, snap.state, "reconnect publication must install a fresh closed breaker")
		assert.Zero(t, snap.consecutiveFailures)
		assert.False(t, snap.halfOpenProbeInFlight)
		assert.Zero(t, snap.probeOwner)
		require.Zero(t, mgr.EvictableCount())
	})

	t.Run("CallbackDoesNotBlockOtherNodesOrMembership", func(t *testing.T) {
		addrA, _ := startStoppableHealthServer(t)
		addrB, _ := startStoppableHealthServer(t)
		addrC, _ := startStoppableHealthServer(t)
		mgr, _ := newLifecycleManager(t)
		nodeA, nodeB, nodeC := "lifecycle-progress-a", "lifecycle-progress-b", "lifecycle-progress-c"
		mgr.OnAddOrUpdate(buildNode(nodeA, addrA))
		mgr.OnAddOrUpdate(buildNode(nodeB, addrB))
		require.Equal(t, 2, mgr.ActiveCount())

		entered, release, resultCh := startGateAfterCheck(t, mgr, nodeA, nil)
		awaitSignal(t, entered, "gated attempt on node A")

		otherDone := make(chan error, 1)
		go func() {
			otherDone <- mgr.Execute(nodeB, checkServing)
		}()
		select {
		case otherErr := <-otherDone:
			require.NoError(t, otherErr, "another node's callback must finish while A is gated")
		case <-time.After(2 * time.Second):
			t.Fatal("another node was blocked while A was gated")
		}

		addDone := make(chan struct{})
		go func() {
			mgr.OnAddOrUpdate(buildNode(nodeC, addrC))
			close(addDone)
		}()
		select {
		case <-addDone:
		case <-time.After(2 * time.Second):
			t.Fatal("membership change was blocked while A was gated")
		}
		require.Equal(t, 3, mgr.ActiveCount())

		release()
		require.NoError(t, awaitResult(t, resultCh, "gated attempt on node A"))
	})
}

func seedFourFailures[C Client](t *testing.T, m *ConnManager[C], node string) breakerStateSnapshot {
	t.Helper()
	for range 4 {
		recordOwnedOutcome(t, m, node, requestOutcomeFailure)
	}
	snap := captureBreakerState(t, m, node)
	require.Equal(t, 4, snap.consecutiveFailures)
	require.Equal(t, StateClosed, snap.state)
	return snap
}

func TestOwnedAttemptContext(t *testing.T) {
	t.Run("PreCanceledAdmissionDeniedWins", func(t *testing.T) {
		t.Run("open", func(t *testing.T) {
			m := newAttemptTestManager(t, testNodeName)
			installFakeBreakerClock(t, m)
			openOwnedBreaker(t, m, testNodeName)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			called := false
			err := m.ExecuteContext(ctx, testNodeName, func(*mockClient) error {
				called = true
				return nil
			})
			require.ErrorIs(t, err, ErrCircuitBreakerOpen)
			require.Contains(t, err.Error(), testNodeName)
			assert.False(t, called)
		})
		t.Run("missing_client", func(t *testing.T) {
			m := newAttemptTestManager(t)
			installFakeBreakerClock(t, m)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			called := false
			err := m.ExecuteContext(ctx, testNodeName, func(*mockClient) error {
				called = true
				return nil
			})
			require.ErrorIs(t, err, ErrClientNotFound)
			require.Contains(t, err.Error(), testNodeName)
			assert.False(t, called)
		})
		t.Run("open_without_client_denial_first", func(t *testing.T) {
			m := newAttemptTestManager(t)
			installFakeBreakerClock(t, m)
			for range defaultCBThreshold {
				m.RecordFailure(testNodeName, errTransient)
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			called := false
			err := m.ExecuteContext(ctx, testNodeName, func(*mockClient) error {
				called = true
				return nil
			})
			require.ErrorIs(t, err, ErrCircuitBreakerOpen)
			assert.False(t, called)
		})
	})

	t.Run("CanceledErrorReturnedUnchangedPreservesStreak", func(t *testing.T) {
		m := newAttemptTestManager(t, testNodeName)
		installFakeBreakerClock(t, m)
		before := seedFourFailures(t, m, testNodeName)
		canceledErr := status.Error(codes.Canceled, "specific caller cancel")
		calls := 0
		got := m.ExecuteContext(context.Background(), testNodeName, func(*mockClient) error {
			calls++
			return canceledErr
		})
		require.Equal(t, 1, calls, "callback must be invoked exactly once on admission")
		require.Same(t, canceledErr, got, "callback error identity must be preserved")
		assert.Equal(t, codes.Canceled, status.Code(got))
		assert.Equal(t, before, captureBreakerState(t, m, testNodeName), "canceled error must preserve the streak")
		failErr := m.ExecuteContext(context.Background(), testNodeName, func(*mockClient) error {
			return status.Error(codes.Unavailable, "fifth failure")
		})
		assert.Equal(t, codes.Unavailable, status.Code(failErr))
		require.Equal(t, StateOpen, captureBreakerState(t, m, testNodeName).state)
		requireAdmissionDenied(t, m, testNodeName)
	})

	t.Run("CallerCancelAfterEntryWrappedCanceledNeutral", func(t *testing.T) {
		m := newAttemptTestManager(t, testNodeName)
		installFakeBreakerClock(t, m)
		before := seedFourFailures(t, m, testNodeName)
		ctx, cancel := context.WithCancel(context.Background())
		wrapped := fmt.Errorf("wrapped: %w", status.Error(codes.Canceled, "entry cancel"))
		calls := 0
		got := m.ExecuteContext(ctx, testNodeName, func(*mockClient) error {
			calls++
			cancel()
			return wrapped
		})
		require.Equal(t, 1, calls)
		require.Same(t, wrapped, got)
		require.ErrorIs(t, ctx.Err(), context.Canceled)
		assert.Equal(t, before, captureBreakerState(t, m, testNodeName))
		failErr := m.ExecuteContext(context.Background(), testNodeName, func(*mockClient) error {
			return status.Error(codes.Unavailable, "fifth failure")
		})
		assert.Equal(t, codes.Unavailable, status.Code(failErr))
		assert.Equal(t, StateOpen, captureBreakerState(t, m, testNodeName).state)
		requireAdmissionDenied(t, m, testNodeName)
	})

	t.Run("CallerDeadlineInEnteredHealthRPCNeutral", func(t *testing.T) {
		serverEntered := make(chan struct{})
		callerExpired := make(chan struct{})
		serverCanceled := make(chan struct{})
		srv := &scriptedHealthServer{}
		srv.next = func(ctx context.Context, _ int) error {
			close(serverEntered)
			<-ctx.Done()
			<-callerExpired
			close(serverCanceled)
			return status.FromContextError(ctx.Err()).Err()
		}
		addr := serveBlockedHealth(t, srv)
		mgr := NewConnManager(ConnManagerConfig[*grpc.ClientConn]{
			Handler:             &healthConnectionHandler{},
			Logger:              logger.GetLogger("test-owned-attempt-context"),
			HealthCheckInterval: 0,
			HealthCheckTimeout:  time.Second,
		})
		t.Cleanup(mgr.GracefulStop)
		installFakeBreakerClock(t, mgr)
		node := "context-deadline-rpc"
		mgr.OnAddOrUpdate(buildNode(node, addr))
		require.Equal(t, 1, mgr.ActiveCount())
		before := seedFourFailures(t, mgr, node)

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		go func() {
			<-ctx.Done()
			close(callerExpired)
		}()
		result := make(chan error, 1)
		go func() {
			result <- mgr.ExecuteContext(ctx, node, func(conn *grpc.ClientConn) error {
				_, rpcErr := grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: "rpc"})
				<-callerExpired
				return rpcErr
			})
		}()
		select {
		case <-serverEntered:
		case err := <-result:
			t.Fatalf("fixture timing: RPC returned before server entry: %v", err)
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for the entered health RPC")
		}
		var got error
		select {
		case got = <-result:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for the caller deadline result")
		}
		select {
		case <-serverCanceled:
		case <-time.After(10 * time.Second):
			t.Fatal("server did not observe caller cancellation")
		}
		require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
		assert.Equal(t, codes.DeadlineExceeded, status.Code(got))
		assert.Equal(t, before, captureBreakerState(t, mgr, node))
		failErr := mgr.ExecuteContext(context.Background(), node, func(*grpc.ClientConn) error {
			return status.Error(codes.Unavailable, "fifth failure")
		})
		assert.Equal(t, codes.Unavailable, status.Code(failErr))
		assert.Equal(t, StateOpen, captureBreakerState(t, mgr, node).state)
		requireAdmissionDenied(t, mgr, node)
	})

	liveCases := []struct {
		makeErr      func() error
		name         string
		wantState    CircuitState
		wantFailures int
	}{
		{name: "server_deadline_exceeded", makeErr: func() error {
			return status.Error(codes.DeadlineExceeded, "server deadline")
		}, wantState: StateOpen, wantFailures: defaultCBThreshold},
		{name: "wrapped_unavailable", makeErr: func() error {
			return fmt.Errorf("wrapped: %w", status.Error(codes.Unavailable, "unavailable"))
		}, wantState: StateOpen, wantFailures: defaultCBThreshold},
		{name: "internal", makeErr: func() error {
			return status.Error(codes.Internal, "internal")
		}, wantState: StateOpen, wantFailures: defaultCBThreshold},
		{name: "invalid_argument_neutral", makeErr: func() error {
			return status.Error(codes.InvalidArgument, "invalid")
		}, wantState: StateClosed, wantFailures: 4},
	}
	for _, tc := range liveCases {
		t.Run("LiveServerClassification/"+tc.name, func(t *testing.T) {
			m := newAttemptTestManager(t, testNodeName)
			installFakeBreakerClock(t, m)
			seedFourFailures(t, m, testNodeName)
			wantErr := tc.makeErr()
			ctx := context.Background()
			calls := 0
			got := m.ExecuteContext(ctx, testNodeName, func(*mockClient) error {
				calls++
				return wantErr
			})
			require.Equal(t, 1, calls)
			require.Same(t, wantErr, got, "returned error identity must be exact")
			require.NoError(t, ctx.Err(), "caller must remain live")
			snap := captureBreakerState(t, m, testNodeName)
			assert.Equal(t, tc.wantState, snap.state)
			assert.Equal(t, tc.wantFailures, snap.consecutiveFailures)
			if tc.wantState == StateOpen {
				requireAdmissionDenied(t, m, testNodeName)
			} else {
				failErr := m.ExecuteContext(context.Background(), testNodeName, func(*mockClient) error {
					return status.Error(codes.Unavailable, "fifth failure")
				})
				assert.Equal(t, codes.Unavailable, status.Code(failErr))
				assert.Equal(t, StateOpen, captureBreakerState(t, m, testNodeName).state)
				requireAdmissionDenied(t, m, testNodeName)
			}
		})
	}

	t.Run("NilResets", func(t *testing.T) {
		m := newAttemptTestManager(t, testNodeName)
		installFakeBreakerClock(t, m)
		seedFourFailures(t, m, testNodeName)
		got := m.ExecuteContext(context.Background(), testNodeName, func(*mockClient) error { return nil })
		require.NoError(t, got)
		snap := captureBreakerState(t, m, testNodeName)
		assert.Equal(t, StateClosed, snap.state)
		assert.Zero(t, snap.consecutiveFailures)
	})

	t.Run("FailurePersistsWhenCanceledBeforeFinish", func(t *testing.T) {
		m := newAttemptTestManager(t, testNodeName)
		installFakeBreakerClock(t, m)
		seedFourFailures(t, m, testNodeName)
		ctx, cancel := context.WithCancel(context.Background())
		wantErr := status.Error(codes.Unavailable, "failure while canceling")
		got := m.ExecuteContext(ctx, testNodeName, func(*mockClient) error {
			cancel()
			return wantErr
		})
		require.Same(t, wantErr, got)
		require.ErrorIs(t, ctx.Err(), context.Canceled)
		snap := captureBreakerState(t, m, testNodeName)
		assert.Equal(t, StateOpen, snap.state)
		assert.Equal(t, defaultCBThreshold, snap.consecutiveFailures)
		requireAdmissionDenied(t, m, testNodeName)
	})

	t.Run("ConcurrentCancellationOutcomes", func(t *testing.T) {
		t.Run("live_success_wins", func(t *testing.T) {
			m := newAttemptTestManager(t, testNodeName)
			installFakeBreakerClock(t, m)
			seedFourFailures(t, m, testNodeName)
			ctx, cancel := context.WithCancel(context.Background())
			started := make(chan struct{})
			canceled := make(chan struct{})
			go func() {
				<-started
				cancel()
				close(canceled)
			}()
			got := m.ExecuteContext(ctx, testNodeName, func(*mockClient) error {
				close(started)
				<-canceled
				return nil
			})
			require.NoError(t, got)
			require.ErrorIs(t, ctx.Err(), context.Canceled)
			snap := captureBreakerState(t, m, testNodeName)
			assert.Equal(t, StateClosed, snap.state)
			assert.Zero(t, snap.consecutiveFailures)
		})
		t.Run("unrelated_unavailable_wins", func(t *testing.T) {
			m := newAttemptTestManager(t, testNodeName)
			installFakeBreakerClock(t, m)
			seedFourFailures(t, m, testNodeName)
			ctx, cancel := context.WithCancel(context.Background())
			started := make(chan struct{})
			canceled := make(chan struct{})
			go func() {
				<-started
				cancel()
				close(canceled)
			}()
			wantErr := fmt.Errorf("wrapped: %w", status.Error(codes.Unavailable, "unrelated unavailable"))
			got := m.ExecuteContext(ctx, testNodeName, func(*mockClient) error {
				close(started)
				<-canceled
				return wantErr
			})
			require.Same(t, wantErr, got)
			require.ErrorIs(t, ctx.Err(), context.Canceled)
			snap := captureBreakerState(t, m, testNodeName)
			assert.Equal(t, StateOpen, snap.state)
			assert.Equal(t, defaultCBThreshold, snap.consecutiveFailures)
			requireAdmissionDenied(t, m, testNodeName)
		})
	})

	t.Run("PanicCleanup", func(t *testing.T) {
		m := newAttemptTestManager(t, testNodeName)
		installFakeBreakerClock(t, m)
		before := seedFourFailures(t, m, testNodeName)
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			_ = m.ExecuteContext(context.Background(), testNodeName, func(*mockClient) error {
				panic("context panic")
			})
		}()
		require.Equal(t, "context panic", recovered)
		assert.Equal(t, before, captureBreakerState(t, m, testNodeName))
	})

	t.Run("HalfOpenCallerCancellationReleases", func(t *testing.T) {
		m := newAttemptTestManager(t, testNodeName)
		clock := installFakeBreakerClock(t, m)
		openOwnedBreaker(t, m, testNodeName)
		clock.Advance(60 * time.Second)
		ctx, cancel := context.WithCancel(context.Background())
		wrapped := fmt.Errorf("wrapped: %w", status.Error(codes.Canceled, "half-open cancel"))
		got := m.ExecuteContext(ctx, testNodeName, func(*mockClient) error {
			cancel()
			return wrapped
		})
		require.Same(t, wrapped, got)
		require.ErrorIs(t, ctx.Err(), context.Canceled)
		released := captureBreakerState(t, m, testNodeName)
		assert.Equal(t, StateHalfOpen, released.state)
		assert.False(t, released.halfOpenProbeInFlight)
		assert.Zero(t, released.probeOwner)
		assert.Equal(t, defaultCBThreshold, released.consecutiveFailures)
		require.NoError(t, m.ExecuteContext(context.Background(), testNodeName, func(*mockClient) error { return nil }))
		closed := captureBreakerState(t, m, testNodeName)
		assert.Equal(t, StateClosed, closed.state)
		assert.Zero(t, closed.consecutiveFailures)
	})

	t.Run("NilContextPanics", func(t *testing.T) {
		m := newAttemptTestManager(t, testNodeName)
		installFakeBreakerClock(t, m)
		require.Panics(t, func() {
			//nolint:staticcheck // ExecuteContext must reject a nil context.
			_ = m.ExecuteContext(nil, testNodeName, func(*mockClient) error { return nil })
		})
	})
}
