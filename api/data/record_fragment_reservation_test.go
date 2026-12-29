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

package data

import (
	"runtime"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// reservationLease is an observable query budget lease.
type reservationLease struct {
	mu      sync.Mutex
	charged uint64
	used    uint64
}

func (l *reservationLease) Charge(n uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.used += n
	l.charged += n
	return nil
}

func (l *reservationLease) Refund(n uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.used -= min(n, l.used)
}

func (l *reservationLease) Limit() uint64 { return 0 }

func (l *reservationLease) Used() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.used
}

func (l *reservationLease) Owner() any { return l }

func (l *reservationLease) Charged() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.charged
}

// TestFragmentValidatorReservesAllocatedCapacity checks the R2 contract: actual buffer capacity is reserved through
// the query budget before it is allocated. The constructor must not allocate memory for a large active-record limit
// without the lease having been charged for it (or it must not allocate that memory up front).
func TestFragmentValidatorReservesAllocatedCapacity(t *testing.T) {
	const maxActive = 1 << 22
	const slack = 1 << 20
	lease := &reservationLease{}
	ctx := query.WithBudgetLease(t.Context(), lease)

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	v, err := NewFragmentValidator(ctx, FragmentValidatorConfig{MaxActiveRecords: maxActive, MaxDataBytes: 1024})
	runtime.ReadMemStats(&after)
	if err != nil {
		// Rejecting the configuration at construction is an acceptable way to honor the budget.
		require.Zero(t, lease.Used())
		return
	}
	allocated := after.TotalAlloc - before.TotalAlloc
	require.LessOrEqual(t, allocated, lease.Charged()+slack,
		"constructor allocated %d bytes but only %d bytes were reserved through the budget lease", allocated, lease.Charged())
	v.Close()
	require.Zero(t, lease.Used())
}
