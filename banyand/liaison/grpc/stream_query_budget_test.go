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

package grpc

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

// A row that was taken from the queue stays charged while the rows before it are sent, and is charged once afterwards.
func TestResultStreamTakesOverTheChargeOfAMessage(t *testing.T) {
	ctx, release, err := protector.NewQueryBudget(&protector.Nop{}).AdmitStreamContext(t.Context())
	require.NoError(t, err)
	defer release()
	lease, ok := query.BudgetLeaseFromContext(ctx)
	require.True(t, ok)
	base := lease.Used()

	const spanBytes, produced = 1000, 5000
	row := func(id string) *tracev1.Trace {
		return &tracev1.Trace{TraceId: id, Spans: []*tracev1.Span{{Span: make([]byte, spanBytes)}}}
	}
	var usedInSend []uint64
	sender := newStreamSender(ctx, logger.GetLogger("test"), time.Minute, func(proto.Message) error {
		usedInSend = append(usedInSend, lease.Used()-base)
		return nil
	})
	defer sender.close()
	// Two rows do not fit in one chunk.
	out := &resultStream[*tracev1.Trace]{events: traceStreamEvents, sender: sender, settings: streamSettings{maxRows: 10, maxBytes: 1500}, limit: 10}
	require.NoError(t, out.add(ctx, row("a")))
	first := lease.Used() - base
	require.GreaterOrEqual(t, first, uint64(2*spanBytes))

	require.NoError(t, query.Charge(ctx, produced))
	out.held = query.HoldCharge(ctx, produced)
	require.NoError(t, out.add(ctx, row("b")))
	require.Equal(t, []uint64{first + produced}, usedInSend, "the waiting row is charged while the one before it is sent")
	out.held.Release()
	require.Equal(t, first, lease.Used()-base, "the row is charged once")
	require.NoError(t, out.flush(ctx))
	require.Equal(t, base, lease.Used())
}
