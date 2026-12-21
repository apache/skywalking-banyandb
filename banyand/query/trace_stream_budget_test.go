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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/data"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

// In a standalone process a chunk waits in the local queue, so it must stay charged until the requester takes it or
// drops the query.
func TestTraceRevStreamStandaloneKeepsQueuedChunksCharged(t *testing.T) {
	budget := protector.NewQueryBudget(&protector.Nop{})
	for _, taken := range []bool{true, false} {
		ctx, release, err := budget.AdmitStreamContext(t.Context())
		require.NoError(t, err)
		lease, ok := query.BudgetLeaseFromContext(ctx)
		require.True(t, ok)
		base := lease.Used()
		pipeline := queue.Local()
		require.NoError(t, pipeline.SubscribeStream(data.TopicTraceQuery, &traceQueryProcessor{
			traceService: &oneSpanTraceService{tids: []string{"t1", "t2"}},
			queryService: &queryService{log: logger.GetLogger("test"), queryBudget: budget},
		}))
		streams, err := pipeline.Scatter(ctx, data.TopicTraceQuery, bus.NewMessage(1, oneSpanRequest("t1", "t2")), bus.ScatterOptions{Prefetch: 2})
		require.NoError(t, err)
		require.Len(t, streams, 1)
		// Both messages fit in the queue, so the scan ends with the chunk still waiting there.
		require.Eventually(t, func() bool { return lease.Used() > base }, 10*time.Second, 5*time.Millisecond)
		time.Sleep(100 * time.Millisecond)
		require.Greater(t, lease.Used(), base, "a queued chunk must stay charged")
		if taken {
			_, err = streams[0].Next(ctx)
			require.NoError(t, err)
			msg, nextErr := streams[0].Next(ctx)
			require.NoError(t, nextErr)
			require.Len(t, msg.Data().(*tracev1.InternalQueryResponse).InternalTraces, 2)
			require.Greater(t, lease.Used(), base, "the requester owns the charge of the chunk it took")
			msg.Charge().Release()
		}
		streams[0].Close()
		require.Equal(t, base, lease.Used())
		release()
	}
	require.Zero(t, budget.Reserved())
}
