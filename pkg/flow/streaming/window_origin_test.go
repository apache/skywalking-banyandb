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

// Package flow implements a streaming calculation framework.
package streaming

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/flow"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

// TestWindowOrigin checks that the snapshots of a window have the same origin as long as its state lives, and another one
// if the window had to be created again: then its state doesn't include the former values.
func TestWindowOrigin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		windows := NewTumblingTimeWindows(15*time.Second, 15*time.Second).(*tumblingTimeWindows)
		windows.aggregationFactory = func() flow.AggregationOp { return &intSumAggregator{} }
		windows.windowCount = 2
		windows.l = logger.GetLogger("window-origin-test")
		require.NoError(t, windows.Setup(context.Background()))
		snk := newSlice()
		require.NoError(t, snk.Setup(context.Background()))
		windows.Exec(snk)
		minute := func(n int64) int64 { return n * time.Minute.Milliseconds() }
		// The late element of minute 2 moves the watermark back, so minute 3 is not late. It takes the place of minute 5 in
		// the cache, and then minute 5 comes again.
		for _, ts := range []int64{minute(2), minute(5), minute(5) + 1, minute(2) + 1, minute(3), minute(5) + 2, minute(5) + 3} {
			windows.In() <- flow.NewStreamRecord(1, ts)
			time.Sleep(20 * time.Second)
		}
		close(windows.in)
		require.NoError(t, windows.Teardown(context.Background()))
		synctest.Wait()
		origins := make(map[int64][]uint64)
		for _, item := range snk.Value() {
			record := item.(flow.StreamRecord)
			require.NotZero(t, record.Origin())
			origins[record.TimestampMillis()] = append(origins[record.TimestampMillis()], record.Origin())
		}
		got := origins[minute(5)]
		require.Len(t, got, 4)
		require.Equal(t, got[0], got[1])
		require.Equal(t, got[2], got[3])
		require.NotEqual(t, got[1], got[2])
		require.Len(t, slices.Compact(origins[minute(2)]), 1)
		require.NotContains(t, got, origins[minute(2)][0])
	})
}
