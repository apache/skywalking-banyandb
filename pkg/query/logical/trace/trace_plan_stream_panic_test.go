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

package trace

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

const headPanic = "malformed head chunk"

// panickingNodeStream is a node whose first result cannot even be read without a panic.
type panickingNodeStream struct {
	fakeNodeStream
}

func (p *panickingNodeStream) Next(context.Context) (bus.Message, error) { panic(headPanic) }

// panickingContext adds the panicking node after the other nodes.
type panickingContext struct {
	*fakeDistributedContext
	broken *panickingNodeStream
}

func (p *panickingContext) Scatter(ctx context.Context, topic bus.Topic, message bus.Message, opts bus.ScatterOptions) ([]bus.NodeStream, error) {
	streams, err := p.fakeDistributedContext.Scatter(ctx, topic, message, opts)
	return append(streams, p.broken), err
}

// A panic while one node's first result is read is a failure of that node. It must end the query at once, as an error
// does, and not only when a silent node before it has answered.
func TestDistributedStreamHeadPanicStopsTheOtherNodes(t *testing.T) {
	silent := &fakeNodeStream{name: "silent", block: true}
	broken := &panickingNodeStream{fakeNodeStream: fakeNodeStream{name: "broken"}}
	dctx := &panickingContext{fakeDistributedContext: &fakeDistributedContext{streams: []*fakeNodeStream{silent}}, broken: broken}
	streaming, ok := any(limitedStreamPlan(false, false, 0, 10)).(streamingPlan)
	require.True(t, ok, "the distributed limit must stream its merged traces")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := streaming.ExecuteStream(executor.WithDistributedExecutionContext(ctx, dctx), func(model.TraceResult) error { return nil })
	require.NoError(t, ctx.Err(), "the query waited for the silent node until its deadline")
	require.ErrorContains(t, err, headPanic)
	require.True(t, silent.closed.Load(), "the silent node must be closed")
	require.True(t, broken.closed.Load(), "the broken node must be closed")
}
