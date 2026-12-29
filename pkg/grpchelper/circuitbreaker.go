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
	"time"
)

const (
	defaultCBThreshold    = 5
	defaultCBResetTimeout = 60 * time.Second
)

// CircuitState defines the circuit breaker states.
type CircuitState int

// CircuitState defines the circuit breaker states.
const (
	StateClosed   CircuitState = iota // Normal operation
	StateOpen                         // Reject requests until cooldown expires
	StateHalfOpen                     // Allow a single probe
)

// circuitState holds circuit breaker metadata; it does NOT duplicate gRPC clients/conns.
type circuitState struct {
	lastFailureTime       time.Time
	openTime              time.Time
	state                 CircuitState
	consecutiveFailures   int
	halfOpenProbeInFlight bool
	epoch                 uint64
	probeOwner            uint64
}

func (cb *circuitState) advanceEpoch() {
	cb.epoch++
	if cb.epoch == 0 {
		cb.epoch = 1
	}
}

func (cb *circuitState) clearProbeReservation() {
	cb.halfOpenProbeInFlight = false
	cb.probeOwner = 0
}

func (cb *circuitState) ownedProbeOccupied() bool {
	return cb.halfOpenProbeInFlight && cb.probeOwner != 0
}

func (cb *circuitState) resetClosed() {
	cb.state = StateClosed
	cb.consecutiveFailures = 0
	cb.lastFailureTime = time.Time{}
	cb.openTime = time.Time{}
	cb.clearProbeReservation()
}

// allowRequestLocked applies the admission transition table. The caller must hold cbMu.
// It returns whether the request is allowed, whether it claimed the single half-open probe,
// and whether the breaker transitioned from open to half-open (for logging after unlocking).
func (m *ConnManager[C]) allowRequestLocked(cb *circuitState, owned bool) (bool, bool, bool) {
	if cb == nil {
		return true, false, false
	}
	switch cb.state {
	case StateClosed:
		return true, false, false
	case StateOpen:
		if m.breakerNow().Sub(cb.openTime) >= defaultCBResetTimeout {
			cb.state = StateHalfOpen
			cb.advanceEpoch()
			cb.halfOpenProbeInFlight = true
			cb.probeOwner = 0
			if owned {
				cb.probeOwner = cb.epoch
			}
			return true, true, true
		}
		return false, false, false
	case StateHalfOpen:
		if cb.halfOpenProbeInFlight {
			return false, false, false
		}
		cb.advanceEpoch()
		cb.halfOpenProbeInFlight = true
		cb.probeOwner = 0
		if owned {
			cb.probeOwner = cb.epoch
		}
		return true, true, false
	default:
		return true, false, false
	}
}

// IsRequestAllowed checks if a request to the given node is allowed based on circuit breaker state.
// It also handles state transitions from Open to Half-Open when cooldown expires.
// A direct call observes an occupied owned half-open probe as unavailable and cannot clear it.
func (m *ConnManager[C]) IsRequestAllowed(node string) bool {
	m.cbMu.Lock()
	allowed, _, transitioned := m.allowRequestLocked(m.cbStates[node], false)
	m.cbMu.Unlock()
	if transitioned {
		m.log.Info().Str("node", node).Msg("circuit breaker transitioned to half-open")
	}
	return allowed
}

// RecordSuccess resets the circuit breaker state to Closed on successful operation.
// This handles Half-Open -> Closed transitions.
// While an owned half-open probe is occupied this direct call leaves the breaker unchanged.
func (m *ConnManager[C]) RecordSuccess(node string) {
	m.cbMu.Lock()
	cb, exists := m.cbStates[node]
	if !exists {
		// Initialize circuit breaker state
		m.cbStates[node] = &circuitState{
			state: StateClosed,
		}
		m.cbMu.Unlock()
		return
	}
	if cb.ownedProbeOccupied() {
		m.cbMu.Unlock()
		return
	}
	if cb.state != StateClosed {
		cb.advanceEpoch()
	}
	cb.resetClosed()
	m.cbMu.Unlock()
}

// ReleaseHalfOpenProbe clears the in-flight probe flag without changing breaker state
// when a half-open probe ends without a transient or internal failure. A caller that
// claims a request with IsRequestAllowed and then gives up before it can record a
// success or a failure, such as when its own context is canceled, must call it so the
// next request can probe the node.
// While an owned half-open probe is occupied this method leaves its reservation intact.
func (m *ConnManager[C]) ReleaseHalfOpenProbe(node string) {
	m.cbMu.Lock()
	defer m.cbMu.Unlock()
	cb, exists := m.cbStates[node]
	if !exists || cb.state != StateHalfOpen || cb.ownedProbeOccupied() {
		return
	}
	cb.clearProbeReservation()
}

// RecordFailure updates the circuit breaker state on failed operation.
// Only records failures for transient/internal errors that should count toward opening the circuit.
// Other errors release the half-open probe token so the next request can probe immediately,
// without changing the breaker state or failure count.
// While an owned half-open probe is occupied this direct call leaves the breaker and its reservation unchanged.
func (m *ConnManager[C]) RecordFailure(node string, err error) {
	// Only record failure if the error is transient or internal
	if !IsTransientError(err) && !IsInternalError(err) {
		m.ReleaseHalfOpenProbe(node)
		return
	}
	m.cbMu.Lock()
	cb, exists := m.cbStates[node]
	if exists && cb.ownedProbeOccupied() {
		m.cbMu.Unlock()
		return
	}
	if !exists {
		cb = &circuitState{state: StateClosed}
		m.cbStates[node] = cb
	}
	event := cb.recordFailureLocked(m.breakerNow())
	m.cbMu.Unlock()
	m.logBreakerEvent(node, event)
}

// recordFailureLocked requires cbMu and a validated direct writer or attempt owner.
func (cb *circuitState) recordFailureLocked(now time.Time) breakerFinishEvent {
	cb.consecutiveFailures++
	cb.lastFailureTime = now
	reopening := cb.state == StateHalfOpen
	if !reopening && (cb.state != StateClosed || cb.consecutiveFailures < defaultCBThreshold) {
		return breakerFinishEvent{}
	}
	cb.state = StateOpen
	cb.openTime = now
	cb.advanceEpoch()
	cb.clearProbeReservation()
	return breakerFinishEvent{opened: !reopening, reopened: reopening, failures: cb.consecutiveFailures}
}
