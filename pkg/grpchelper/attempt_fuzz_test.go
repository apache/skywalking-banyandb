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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	fuzzThreshold = 5
	fuzzTimeout   = 60 * time.Second
)

var fuzzClockSteps = [4]time.Duration{
	0,
	fuzzTimeout - time.Nanosecond,
	time.Nanosecond,
	fuzzTimeout,
}

func attemptActionByte(nodeIdx, action, slot int) byte {
	return byte(nodeIdx<<7) | byte(action<<4) | byte(slot&7)
}

type modelBeginResult int

const (
	modelBeginAdmitted modelBeginResult = iota
	modelBeginDenied
	modelBeginMissing
)

type modelHandle struct {
	activeGen uint64
	stateID   uint64
	epoch     uint64
	probe     bool
	finished  bool
}

type modelNode struct {
	lastFailure time.Time
	openTime    time.Time
	activeGen   uint64
	stateID     uint64
	state       CircuitState
	streak      int
	probeOwner  uint64
	epoch       uint64
	active      bool
	hasState    bool
	inFlight    bool
}

type ownedAttemptModel struct {
	now   time.Time
	nodes [2]modelNode
}

func newOwnedAttemptModel(start time.Time) *ownedAttemptModel {
	model := &ownedAttemptModel{now: start}
	model.nodes[0].active = true
	model.nodes[1].active = true
	return model
}

func fuzzAdvanceEpoch(epoch uint64) uint64 {
	epoch++
	if epoch == 0 {
		epoch = 1
	}
	return epoch
}

func (n *modelNode) begin(now time.Time) (modelBeginResult, *modelHandle) {
	claimedProbe := false
	switch {
	case !n.hasState:
	case n.state == StateClosed:
	case n.state == StateOpen:
		if now.Sub(n.openTime) < fuzzTimeout {
			return modelBeginDenied, nil
		}
		n.state = StateHalfOpen
		n.epoch = fuzzAdvanceEpoch(n.epoch)
		n.inFlight = true
		n.probeOwner = n.epoch
		claimedProbe = true
	case n.state == StateHalfOpen:
		if n.inFlight {
			return modelBeginDenied, nil
		}
		n.epoch = fuzzAdvanceEpoch(n.epoch)
		n.inFlight = true
		n.probeOwner = n.epoch
		claimedProbe = true
	}
	if !n.active {
		if claimedProbe {
			n.inFlight = false
			n.probeOwner = 0
		}
		return modelBeginMissing, nil
	}
	if !n.hasState {
		n.hasState = true
		n.stateID++
		n.state = StateClosed
		n.streak = 0
		n.lastFailure = time.Time{}
		n.openTime = time.Time{}
		n.inFlight = false
		n.probeOwner = 0
		n.epoch = 0
	}
	return modelBeginAdmitted, &modelHandle{
		activeGen: n.activeGen,
		stateID:   n.stateID,
		epoch:     n.epoch,
		probe:     claimedProbe,
	}
}

func (n *modelNode) finish(h *modelHandle, outcome requestOutcome, now time.Time) {
	if h.finished {
		return
	}
	h.finished = true
	if !n.active || n.activeGen != h.activeGen {
		return
	}
	if !n.hasState || n.stateID != h.stateID {
		return
	}
	if n.epoch != h.epoch {
		return
	}
	if h.probe {
		if n.state != StateHalfOpen || !n.inFlight || n.probeOwner != h.epoch {
			return
		}
	} else if n.state != StateClosed {
		return
	}
	if !h.probe {
		switch outcome {
		case requestOutcomeSuccess:
			n.state = StateClosed
			n.streak = 0
			n.lastFailure = time.Time{}
			n.openTime = time.Time{}
			n.inFlight = false
			n.probeOwner = 0
		case requestOutcomeNeutral:
		case requestOutcomeFailure:
			n.streak++
			n.lastFailure = now
			if n.streak >= fuzzThreshold {
				n.state = StateOpen
				n.openTime = now
				n.epoch = fuzzAdvanceEpoch(n.epoch)
			}
		}
		return
	}
	switch outcome {
	case requestOutcomeNeutral:
		n.inFlight = false
		n.probeOwner = 0
	case requestOutcomeSuccess:
		n.epoch = fuzzAdvanceEpoch(n.epoch)
		n.state = StateClosed
		n.streak = 0
		n.lastFailure = time.Time{}
		n.openTime = time.Time{}
		n.inFlight = false
		n.probeOwner = 0
	case requestOutcomeFailure:
		n.epoch = fuzzAdvanceEpoch(n.epoch)
		n.streak++
		n.lastFailure = now
		n.state = StateOpen
		n.openTime = now
		n.inFlight = false
		n.probeOwner = 0
	}
}

func (n *modelNode) retire() {
	n.active = false
	n.activeGen++
	if n.hasState {
		n.inFlight = false
		n.probeOwner = 0
		n.epoch = fuzzAdvanceEpoch(n.epoch)
	}
}

func (n *modelNode) replace() {
	n.active = true
	n.activeGen++
	n.hasState = true
	n.stateID++
	n.state = StateClosed
	n.streak = 0
	n.lastFailure = time.Time{}
	n.openTime = time.Time{}
	n.inFlight = false
	n.probeOwner = 0
	n.epoch = 0
}

type fuzzAttemptSlot struct {
	actual *requestAttempt[*mockClient]
	model  *modelHandle
}

func requireOwnedAttemptModelMatches(t *testing.T, m *ConnManager[*mockClient], node string, n *modelNode, step int, action byte) {
	t.Helper()
	m.mu.RLock()
	m.cbMu.RLock()
	active := m.active[node] != nil
	cb := m.cbStates[node]
	var (
		hasState   bool
		state      CircuitState
		streak     int
		lastFail   time.Time
		openTime   time.Time
		inFlight   bool
		probeOwner uint64
		epoch      uint64
	)
	if cb != nil {
		hasState = true
		state = cb.state
		streak = cb.consecutiveFailures
		lastFail = cb.lastFailureTime
		openTime = cb.openTime
		inFlight = cb.halfOpenProbeInFlight
		probeOwner = cb.probeOwner
		epoch = cb.epoch
	}
	m.cbMu.RUnlock()
	m.mu.RUnlock()

	require.Equal(t, n.active, active, "step %d action 0x%02x node %s active mismatch", step, action, node)
	require.Equal(t, n.hasState, hasState, "step %d action 0x%02x node %s state presence mismatch", step, action, node)
	if !hasState {
		return
	}
	require.Equal(t, n.state, state, "step %d action 0x%02x node %s breaker state mismatch", step, action, node)
	require.Equal(t, n.streak, streak, "step %d action 0x%02x node %s failure streak mismatch", step, action, node)
	require.Equal(t, n.lastFailure, lastFail, "step %d action 0x%02x node %s last failure time mismatch", step, action, node)
	require.Equal(t, n.openTime, openTime, "step %d action 0x%02x node %s open time mismatch", step, action, node)
	require.Equal(t, n.inFlight, inFlight, "step %d action 0x%02x node %s probe occupancy mismatch", step, action, node)
	require.Equal(t, n.probeOwner, probeOwner, "step %d action 0x%02x node %s probe owner mismatch", step, action, node)
	require.Equal(t, n.epoch, epoch, "step %d action 0x%02x node %s epoch mismatch", step, action, node)
}

func FuzzOwnedAttempt(f *testing.F) {
	action := attemptActionByte
	r1StaleSuccess := []byte{action(0, 0, 0)}
	for range fuzzThreshold {
		r1StaleSuccess = append(r1StaleSuccess, action(0, 0, 1), action(0, 2, 1))
	}
	r1StaleSuccess = append(r1StaleSuccess,
		action(0, 7, 3),
		action(0, 0, 2), action(0, 1, 2),
	)
	for range 4 {
		r1StaleSuccess = append(r1StaleSuccess, action(0, 0, 1), action(0, 2, 1))
	}
	r1StaleSuccess = append(r1StaleSuccess, action(0, 1, 0), action(0, 0, 1), action(0, 2, 1))

	r1StaleFailure := []byte{action(0, 0, 0)}
	for range fuzzThreshold {
		r1StaleFailure = append(r1StaleFailure, action(0, 0, 1), action(0, 2, 1))
	}
	r1StaleFailure = append(r1StaleFailure,
		action(0, 7, 3),
		action(0, 0, 2), action(0, 1, 2),
	)
	for range 3 {
		r1StaleFailure = append(r1StaleFailure, action(0, 0, 1), action(0, 2, 1))
	}
	r1StaleFailure = append(r1StaleFailure,
		action(0, 2, 0),
		action(0, 0, 1), action(0, 2, 1),
	)

	duplicateNeutral := []byte{}
	for range fuzzThreshold {
		duplicateNeutral = append(duplicateNeutral, action(0, 0, 1), action(0, 2, 1))
	}
	duplicateNeutral = append(duplicateNeutral,
		action(0, 7, 3),
		action(0, 0, 0), action(0, 3, 0),
		action(0, 0, 1), action(0, 3, 0), action(0, 1, 1),
	)

	replaceRetainCycles := []byte{}
	for range fuzzThreshold {
		replaceRetainCycles = append(replaceRetainCycles, action(0, 0, 1), action(0, 2, 1))
	}
	replaceRetainCycles = append(replaceRetainCycles,
		action(0, 7, 3),
		action(0, 0, 0), action(0, 5, 0),
		action(0, 6, 0),
		action(0, 0, 1), action(0, 1, 1),
		action(0, 4, 0),
		action(0, 0, 1),
		action(0, 5, 1),
		action(0, 0, 1), action(0, 0, 2), action(0, 1, 2),
		action(1, 0, 1), action(1, 2, 1), action(1, 7, 3), action(1, 0, 2), action(1, 1, 2),
	)

	twoCycles := []byte{}
	for cycle := 0; cycle < 2; cycle++ {
		for range fuzzThreshold {
			twoCycles = append(twoCycles, action(0, 0, 1), action(0, 2, 1))
		}
		twoCycles = append(twoCycles,
			action(0, 7, 3),
			action(0, 0, 2), action(0, 1, 2),
		)
	}

	for _, seed := range [][]byte{r1StaleSuccess, r1StaleFailure, duplicateNeutral, replaceRetainCycles, twoCycles} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 64 {
			data = data[:64]
		}
		m := newTestConnManager()
		clock := newFakeBreakerClock()
		m.breakerNow = clock.Now
		names := [2]string{"fuzz-node-0", "fuzz-node-1"}
		addTestClient(m, names[0])
		addTestClient(m, names[1])
		t.Cleanup(func() {
			m.mu.Lock()
			delete(m.active, names[0])
			delete(m.active, names[1])
			m.mu.Unlock()
			m.GracefulStop()
		})
		model := newOwnedAttemptModel(clock.Now())
		var slots [2][8]*fuzzAttemptSlot
		for step, b := range data {
			nodeIdx := int(b >> 7)
			actionID := (b >> 4) & 0x07
			slot := int(b & 7)
			clockStep := int(b & 3)
			node := names[nodeIdx]
			modelNode := &model.nodes[nodeIdx]
			switch actionID {
			case 0:
				current := slots[nodeIdx][slot]
				if current != nil && current.model != nil && !current.model.finished {
					break
				}
				result, handle := modelNode.begin(model.now)
				switch result {
				case modelBeginAdmitted:
					attempt, err := m.beginRequest(node)
					require.NoError(t, err)
					require.NotNil(t, attempt)
					slots[nodeIdx][slot] = &fuzzAttemptSlot{actual: attempt, model: handle}
				case modelBeginDenied:
					attempt, err := m.beginRequest(node)
					require.Nil(t, attempt)
					require.ErrorIs(t, err, ErrCircuitBreakerOpen)
				case modelBeginMissing:
					attempt, err := m.beginRequest(node)
					require.Nil(t, attempt)
					require.ErrorIs(t, err, ErrClientNotFound)
				}
			case 1, 2, 3:
				current := slots[nodeIdx][slot]
				if current == nil {
					break
				}
				var outcome requestOutcome
				switch actionID {
				case 1:
					outcome = requestOutcomeSuccess
				case 2:
					outcome = requestOutcomeFailure
				default:
					outcome = requestOutcomeNeutral
				}
				modelNode.finish(current.model, outcome, model.now)
				current.actual.finish(outcome)
			case 4:
				m.mu.Lock()
				delete(m.active, node)
				m.invalidateOwnedProbeSlot(node)
				m.mu.Unlock()
				modelNode.retire()
			case 5:
				m.mu.Lock()
				m.active[node] = &managedNode[*mockClient]{client: &mockClient{}}
				m.installFreshClosedBreaker(node)
				m.mu.Unlock()
				modelNode.replace()
			case 6:
			case 7:
				delta := fuzzClockSteps[clockStep]
				clock.Advance(delta)
				model.now = model.now.Add(delta)
			}
			requireOwnedAttemptModelMatches(t, m, names[0], &model.nodes[0], step, b)
			requireOwnedAttemptModelMatches(t, m, names[1], &model.nodes[1], step, b)
		}
	})
}
