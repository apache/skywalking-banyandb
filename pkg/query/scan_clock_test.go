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
