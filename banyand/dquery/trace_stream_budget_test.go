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

package dquery

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/data"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/query"
	logical_trace "github.com/apache/skywalking-banyandb/pkg/query/logical/trace"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// pausedNode delivers one trace per chunk and then stays silent until its scan is canceled.
type pausedNode struct {
	delivered chan struct{}
	idle      chan struct{}
	tids      []string
	spanBytes int
}

func (n *pausedNode) Node() string { return "paused" }

func (*pausedNode) Stage() int { return 0 }

func (n *pausedNode) Next(ctx context.Context) (bus.Message, error) {
	if len(n.tids) == 0 {
		close(n.idle)
		<-ctx.Done()
		return bus.Message{}, ctx.Err()
	}
	tid := n.tids[0]
	n.tids = n.tids[1:]
	frame := logical_trace.EncodeTraceResultFrame([]model.TraceResult{
		{TID: tid, SpanIDs: []string{"s-" + tid}, Spans: [][]byte{make([]byte, n.spanBytes)}},
	})
	if len(n.tids) == 0 {
		close(n.delivered)
	}
	return bus.NewMessageWithNode(1, n.Node(), frame), nil
}

func (n *pausedNode) Close() {}

type pausedScatterer struct {
	node *pausedNode
}

func (s pausedScatterer) Scatter(context.Context, bus.Topic, bus.Message, bus.ScatterOptions) ([]bus.NodeStream, error) {
	return []bus.NodeStream{s.node}, nil
}

// A trace that waits in the local queue is still in memory, so the query must stay charged for it until
// the requester takes it.
func TestTraceRevStreamKeepsQueuedTracesCharged(t *testing.T) {
	const spanBytes = 64 << 10
	node := &pausedNode{
		delivered: make(chan struct{}), idle: make(chan struct{}),
		tids: []string{"a", "b"}, spanBytes: spanBytes,
	}
	pipeline := queue.Local()
	require.NoError(t, pipeline.SubscribeStream(data.TopicTraceQuery, streamProcessor(pausedScatterer{node: node}, nil)))

	budget := protector.NewQueryBudget(&protector.Nop{})
	ctx, release, err := budget.AdmitStreamContext(t.Context())
	require.NoError(t, err)
	defer release()
	lease, admitted := query.BudgetLeaseFromContext(ctx)
	require.True(t, admitted)
	usedBefore, reservedBefore := lease.Used(), budget.Reserved()

	// The options are those of the public streamed query.
	streams, err := pipeline.Scatter(ctx, data.TopicTraceQuery, bus.NewMessage(1, streamRequest()), bus.ScatterOptions{Prefetch: 1})
	require.NoError(t, err)
	require.Len(t, streams, 1)
	defer streams[0].Close()

	// The requester takes the plan and then stops reading, as it does while its client is slow.
	readCtx, cancelRead := context.WithTimeout(ctx, 10*time.Second)
	defer cancelRead()
	_, err = streams[0].Next(readCtx)
	require.NoError(t, err)

	select {
	case <-node.delivered:
	case <-readCtx.Done():
		require.Fail(t, "the merge did not read both traces")
	}
	// Either the merge queued the first trace and asks for a third one, or it waits for the requester.
	select {
	case <-node.idle:
	case <-time.After(time.Second):
	}

	// The requester took no trace, so both are in memory: one on its way to the requester, one in the merge.
	const retained = uint64(2 * spanBytes)
	require.GreaterOrEqual(t, lease.Used()-usedBefore, retained, "the query must be charged for every trace it retains")
	require.GreaterOrEqual(t, budget.Reserved()-reservedBefore, retained, "the shared pool must account for every trace the query retains")
}
