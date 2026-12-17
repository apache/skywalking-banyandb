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

package query

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestScanTimeoutLeavesOutPausedTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, clock := WithScanClock(t.Context())
		scanCtx, cancel := WithScanTimeout(ctx, 20*time.Second)
		defer cancel()

		time.Sleep(15 * time.Second)
		clock.Pause()
		time.Sleep(time.Hour)
		require.NoError(t, scanCtx.Err(), "a scan blocked on its consumer must not time out")
		// A scan that starts while the clock stands still gets its whole time.
		lateCtx, lateCancel := WithScanTimeout(ctx, 20*time.Second)
		defer lateCancel()
		time.Sleep(time.Hour)
		clock.Resume()

		time.Sleep(4 * time.Second)
		require.NoError(t, scanCtx.Err())
		require.False(t, clock.Expired())
		time.Sleep(2 * time.Second)
		require.Error(t, scanCtx.Err(), "working time still counts")
		require.True(t, clock.Expired())
		require.NoError(t, lateCtx.Err())
	})
}

func TestScanTimeoutCanceledDoesNotExpire(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, clock := WithScanClock(t.Context())
		scanCtx, cancel := WithScanTimeout(ctx, time.Second)
		cancel()
		clock.Pause()
		clock.Resume()
		time.Sleep(time.Minute)
		require.ErrorIs(t, scanCtx.Err(), context.Canceled)
		require.False(t, clock.Expired())
	})
}

func TestScanTimeoutWithoutClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scanCtx, cancel := WithScanTimeout(t.Context(), time.Second)
		defer cancel()
		time.Sleep(2 * time.Second)
		require.ErrorIs(t, scanCtx.Err(), context.DeadlineExceeded)
	})
}

func TestScanTimeoutFollowsProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, clock := WithScanClock(t.Context())
		require.Same(t, clock, ScanClockFrom(ctx))
		scanCtx, cancel := WithScanTimeout(ctx, 20*time.Second)
		defer cancel()
		// It takes far longer than the limit, but it never stands still for so long, with and without a waiting consumer.
		for range 20 {
			time.Sleep(19 * time.Second)
			clock.Progress()
			clock.Pause()
			time.Sleep(time.Minute)
			clock.Resume()
		}
		require.NoError(t, scanCtx.Err())
		time.Sleep(20*time.Second - time.Millisecond)
		require.NoError(t, scanCtx.Err())
		time.Sleep(2 * time.Millisecond)
		require.Error(t, scanCtx.Err(), "a scan that stands still ends after the limit, not later")
		require.True(t, clock.Expired())
	})
}

func TestScanTimeoutIsNotExtendedByTheConsumer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, clock := WithScanClock(t.Context())
		scanCtx, cancel := WithScanTimeout(ctx, 20*time.Second)
		defer cancel()
		for range 5 {
			time.Sleep(5 * time.Second)
			clock.Pause()
			clock.Resume()
		}
		require.Error(t, scanCtx.Err(), "handing out chunks without reading is no progress")
		require.True(t, clock.Expired())
	})
}

func TestNilScanClock(t *testing.T) {
	ScanClockFrom(t.Context()).Progress()
}
