// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package trace

import (
	"context"
	"runtime"
	"runtime/debug"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

type repro9Lease struct {
	countingLease
	peak uint64
}

func (l *repro9Lease) Charge(bytes uint64) error {
	err := l.countingLease.Charge(bytes)
	l.peak = max(l.peak, l.used)
	return err
}

func (l *repro9Lease) Owner() any { return l }

// A pooled span-ID array that a block is decoded through is memory the decode holds, however few rows the block has.
func TestQualificationReservesAReusedSpanIDArray(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	open := qualificationView(t, func(at time.Time) *partWrapper {
		data := &traces{}
		for range 10 {
			appendSpan(data, "big", "s", at)
		}
		return viewOf(data)
	})
	lease := &repro9Lease{countingLease: countingLease{limit: 1 << 30}}
	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := open(ctx)
	defer release()

	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	for pooled := spanIDBytesPool.Get(); pooled != nil; pooled = spanIDBytesPool.Get() {
		spanIDBytesPool.Discard(pooled)
	}
	const capacity = 1 << 20
	backing := make([][]byte, capacity)
	backing[0] = []byte("not used yet")
	oversized := backing[:0]
	spanIDBytesPool.Put(&oversized)

	decodes := countDecodes(t, nil)
	_, found, err := qualification(t, source, []string{"missing"}, nil)(ctx)
	require.NoError(t, err)
	require.False(t, found)
	require.Equal(t, 1, *decodes)
	// The decode clears the entries it used, so a cleared entry tells that the pooled array was part of it.
	if backing[0] == nil {
		// An entry of the array is a slice header.
		require.GreaterOrEqual(t, lease.peak, uint64(capacity)*24, "the pooled span-ID array the block is decoded through is not reserved")
	}
}
