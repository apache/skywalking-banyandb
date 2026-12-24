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

package stream

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

type windowTestLease struct {
	limit uint64
	used  uint64
	peak  uint64
	mu    sync.Mutex
}

func (l *windowTestLease) Charge(n uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.used+n > l.limit {
		return errors.New("allowance exhausted")
	}
	l.used += n
	l.peak = max(l.peak, l.used)
	return nil
}

func (l *windowTestLease) Refund(n uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if n > l.used {
		l.used = 0
		return
	}
	l.used -= n
}

func (l *windowTestLease) Limit() uint64 { return l.limit }

func (l *windowTestLease) Used() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.used
}

func (l *windowTestLease) Owner() any { return l }

func TestStreamWindowDedup_BoundaryAndNonRefreshing(t *testing.T) {
	t.Run("W=0 deduplicates equal timestamps only", func(t *testing.T) {
		d := NewStreamWindowDedup(0, false)
		ctx := context.Background()
		defer d.Close(ctx)

		keep, err := d.SeenUint64(ctx, 1, 100)
		require.NoError(t, err)
		require.True(t, keep)

		keep, err = d.SeenUint64(ctx, 1, 100)
		require.NoError(t, err)
		require.False(t, keep)

		keep, err = d.SeenUint64(ctx, 1, 101)
		require.NoError(t, err)
		require.True(t, keep)
	})

	t.Run("ASC inclusive boundary W and expiry W+1 without refresh", func(t *testing.T) {
		d := NewStreamWindowDedup(10, false)
		ctx := context.Background()
		defer d.Close(ctx)

		keep, err := d.SeenUint64(ctx, 7, 100)
		require.NoError(t, err)
		require.True(t, keep)

		// Duplicate at 105 must NOT refresh firstTS=100.
		keep, err = d.SeenUint64(ctx, 7, 105)
		require.NoError(t, err)
		require.False(t, keep)

		// Exact boundary 110 (distance 10 == W) is still deduplicated.
		keep, err = d.SeenUint64(ctx, 7, 110)
		require.NoError(t, err)
		require.False(t, keep)

		// 111 (distance 11 > W) expires firstTS=100 and retains id=7 again.
		keep, err = d.SeenUint64(ctx, 7, 111)
		require.NoError(t, err)
		require.True(t, keep)
	})

	t.Run("DESC inclusive boundary W and expiry W+1 without refresh", func(t *testing.T) {
		d := NewStreamWindowDedup(10, true)
		ctx := context.Background()
		defer d.Close(ctx)

		keep, err := d.SeenString(ctx, "e1", 100)
		require.NoError(t, err)
		require.True(t, keep)

		keep, err = d.SeenString(ctx, "e1", 95)
		require.NoError(t, err)
		require.False(t, keep)

		keep, err = d.SeenString(ctx, "e1", 90)
		require.NoError(t, err)
		require.False(t, keep)

		keep, err = d.SeenString(ctx, "e1", 89)
		require.NoError(t, err)
		require.True(t, keep)
	})
}

func TestStreamWindowDedup_Int64ExtremeOverflowSafety(t *testing.T) {
	t.Run("ASC across signed int64 boundary", func(t *testing.T) {
		d := NewStreamWindowDedup(20, false)
		ctx := context.Background()
		defer d.Close(ctx)

		keep, err := d.SeenUint64(ctx, 1, math.MinInt64)
		require.NoError(t, err)
		require.True(t, keep)

		keep, err = d.SeenUint64(ctx, 1, math.MinInt64+20)
		require.NoError(t, err)
		require.False(t, keep)

		keep, err = d.SeenUint64(ctx, 1, math.MinInt64+21)
		require.NoError(t, err)
		require.True(t, keep)

		keep, err = d.SeenUint64(ctx, 2, -10)
		require.NoError(t, err)
		require.True(t, keep)

		// Distance math.MaxInt64 - (-10) exceeds int64 max without signed overflow.
		keep, err = d.SeenUint64(ctx, 2, math.MaxInt64)
		require.NoError(t, err)
		require.True(t, keep)
	})

	t.Run("DESC across signed int64 boundary", func(t *testing.T) {
		d := NewStreamWindowDedup(20, true)
		ctx := context.Background()
		defer d.Close(ctx)

		keep, err := d.SeenUint64(ctx, 1, math.MaxInt64)
		require.NoError(t, err)
		require.True(t, keep)

		keep, err = d.SeenUint64(ctx, 1, math.MaxInt64-20)
		require.NoError(t, err)
		require.False(t, keep)

		keep, err = d.SeenUint64(ctx, 1, math.MinInt64)
		require.NoError(t, err)
		require.True(t, keep)
	})
}

func TestStreamWindowDedup_UpgradeUint64ToString(t *testing.T) {
	lease := &windowTestLease{limit: 1 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	d := NewStreamWindowDedup(10, false)

	keep, err := d.SeenUint64(ctx, 0x0a, 100)
	require.NoError(t, err)
	require.True(t, keep)

	// Upgrade mid-stream using the canonical 16-char hex encoding of uint64(0x0a).
	keep, err = d.SeenString(ctx, hexElementID(0x0a), 105)
	require.NoError(t, err)
	require.False(t, keep)

	// Subsequent uint64 call still sees the string state and expires at 111.
	keep, err = d.SeenUint64(ctx, 0x0a, 111)
	require.NoError(t, err)
	require.True(t, keep)

	d.Close(ctx)
	require.Zero(t, lease.Used())
}

func TestStreamWindowDedup_OffsetLimitAndBudgetLifecycle(t *testing.T) {
	t.Run("skipped offset rows establish window state", func(t *testing.T) {
		d := NewStreamWindowDedup(10, false)
		ctx := context.Background()
		defer d.Close(ctx)

		rows := []struct {
			id uint64
			ts int64
		}{
			{1, 100}, // retained, skipped by offset=1
			{1, 105}, // dropped by window (established by skipped row!)
			{2, 106}, // retained, emitted
			{1, 111}, // expired (111-100 > 10), retained, emitted
		}
		const offset, limit = 1, 2
		var skipped int
		var kept []int64
		for _, r := range rows {
			ok, err := d.SeenUint64(ctx, r.id, r.ts)
			require.NoError(t, err)
			if !ok {
				continue
			}
			if skipped < offset {
				skipped++
				continue
			}
			kept = append(kept, r.ts)
			if len(kept) >= limit {
				break
			}
		}
		require.Equal(t, []int64{106, 111}, kept)
	})

	t.Run("expiry refunds and single-timestamp burst exhausts cleanly with zero leaks", func(t *testing.T) {
		// Rolling expiry across >256 items keeps budget bounded.
		lease := &windowTestLease{limit: 4096}
		ctx := query.WithBudgetLease(context.Background(), lease)
		d := NewStreamWindowDedup(5, false)
		for i := range 600 {
			keep, err := d.SeenUint64(ctx, uint64(i), int64(i)*10)
			require.NoError(t, err)
			require.True(t, keep)
		}
		require.Equal(t, streamDedupU64EntryBytes, lease.Used())
		d.Close(ctx)
		require.Zero(t, lease.Used())

		// Huge burst at one timestamp hits budget limit and leaks nothing on Close.
		burstLease := &windowTestLease{limit: 8192}
		burstCtx := query.WithBudgetLease(context.Background(), burstLease)
		burst := NewStreamWindowDedup(1000, false)
		var burstErr error
		for i := range 1000 {
			_, burstErr = burst.SeenUint64(burstCtx, uint64(i), 500)
			if burstErr != nil {
				break
			}
		}
		require.Error(t, burstErr)
		require.Positive(t, burstLease.Used())
		burst.Close(burstCtx)
		require.Zero(t, burstLease.Used())

		// Cancel context cleans up cleanly.
		cancelLease := &windowTestLease{limit: 1 << 20}
		cctx, cancel := context.WithCancel(query.WithBudgetLease(context.Background(), cancelLease))
		cd := NewStreamWindowDedup(100, false)
		keep, err := cd.SeenString(cctx, fmt.Sprintf("k-%d", 1), 10)
		require.NoError(t, err)
		require.True(t, keep)
		cancel()
		_, err = cd.SeenString(cctx, "k-2", 20)
		require.ErrorIs(t, err, context.Canceled)
		cd.Close(cctx)
		require.Zero(t, cancelLease.Used())
	})

	t.Run("evicts expired uint64 entries before string upgrade under tight budget", func(t *testing.T) {
		lease := &windowTestLease{limit: 2 * streamDedupU64EntryBytes} // 96 B: holds two uint64 or one hex/short string, not expired + upgraded
		ctx := query.WithBudgetLease(context.Background(), lease)
		d := NewStreamWindowDedup(10, false)
		for i := range uint64(2) {
			keep, err := d.SeenUint64(ctx, i+1, int64(i*5))
			require.NoError(t, err)
			require.True(t, keep)
		}
		// At ts=100 both uint64 entries (0, 5) are expired (>10ns), leaving room for the string entry.
		keep, err := d.SeenString(ctx, "str-1", 100)
		require.NoError(t, err)
		require.True(t, keep)
		d.Close(ctx)
		require.Zero(t, lease.Used())
	})

	t.Run("rejects non-monotonic timestamps in ASC and DESC", func(t *testing.T) {
		asc := NewStreamWindowDedup(10, false)
		defer asc.Close(context.Background())
		_, err := asc.SeenUint64(context.Background(), 1, 20)
		require.NoError(t, err)
		_, err = asc.SeenUint64(context.Background(), 2, 10)
		require.ErrorContains(t, err, "monotonic")

		desc := NewStreamWindowDedup(10, true)
		defer desc.Close(context.Background())
		_, err = desc.SeenString(context.Background(), "a", 10)
		require.NoError(t, err)
		_, err = desc.SeenString(context.Background(), "b", 20)
		require.ErrorContains(t, err, "monotonic")
	})
}
