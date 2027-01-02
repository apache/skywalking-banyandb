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

// AttemptOutcome describes how an owned attempt was settled.
type AttemptOutcome int

const (
	// AttemptOutcomeStale means the attempt was already finished, obsolete, or rejected.
	AttemptOutcomeStale AttemptOutcome = iota
	// AttemptOutcomeSuccess records a successful terminal observation.
	AttemptOutcomeSuccess
	// AttemptOutcomeNeutral records a neutral observation that leaves the failure streak unchanged.
	AttemptOutcomeNeutral
	// AttemptOutcomeFailure records a destination failure.
	AttemptOutcomeFailure
)

// BeginAttempt atomically admits one owned attempt against the current active client,
// breaker state and epoch. The caller must settle it exactly once with Finish or Release.
// Attempt handles are pointer-only and safe to hand off to another goroutine.
func (m *ConnManager[C]) BeginAttempt(node string) (*Attempt[C], error) {
	return m.beginRequest(node)
}

// Client returns the client admitted by this attempt.
func (a *Attempt[C]) Client() C {
	return a.node.client
}

// Finish settles the attempt once using the caller's context error and the RPC error.
// The caller error must be the caller-owned context error (nil when the caller has no
// deadline), never an internal timeout, close, or shutdown cancellation. Finish is
// idempotent; duplicate or stale calls return AttemptOutcomeStale and change nothing.
func (a *Attempt[C]) Finish(callerErr, rpcErr error) AttemptOutcome {
	outcome := classifyRPCResult(callerErr, rpcErr)
	_, accepted := a.settle(outcome)
	if !accepted {
		return AttemptOutcomeStale
	}
	return outcomeToAttemptOutcome(outcome)
}

// Release settles the attempt neutrally once, preserving the failure streak and releasing
// any owned half-open probe reservation. It is idempotent and returns AttemptOutcomeStale
// for duplicate or obsolete calls.
func (a *Attempt[C]) Release() AttemptOutcome {
	_, accepted := a.settle(requestOutcomeNeutral)
	if !accepted {
		return AttemptOutcomeStale
	}
	return AttemptOutcomeNeutral
}

func outcomeToAttemptOutcome(outcome requestOutcome) AttemptOutcome {
	switch outcome {
	case requestOutcomeSuccess:
		return AttemptOutcomeSuccess
	case requestOutcomeFailure:
		return AttemptOutcomeFailure
	default:
		return AttemptOutcomeNeutral
	}
}
