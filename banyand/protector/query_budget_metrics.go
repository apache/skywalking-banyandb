// Licensed to the Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with this work for additional
// information regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file except
// in compliance with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed
// under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
// CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

//go:build querymetrics

package protector

import "sync/atomic"

// QueryBudgetMetricsEnabled reports whether completed query peaks are recorded for tests.
const QueryBudgetMetricsEnabled = true

type queryBudgetMetrics struct {
	completedPeak atomic.Uint64
}

func (m *queryBudgetMetrics) recordPeak(reservation *QueryReservation) {
	peak := reservation.peak.Load()
	for previous := m.completedPeak.Load(); peak > previous; previous = m.completedPeak.Load() {
		if m.completedPeak.CompareAndSwap(previous, peak) {
			return
		}
	}
}

// PeakForTest reports the largest accounted peak of a fully released query since the last reset.
func (b *QueryBudget) PeakForTest() uint64 { return b.completedPeak.Load() }

// ResetPeakForTest resets the completed query peak. Tests must first wait for all queries to release.
func (b *QueryBudget) ResetPeakForTest() { b.completedPeak.Store(0) }
