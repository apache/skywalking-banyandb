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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/trace"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

// TestTraceSpanQueryReservesTheReadyFrameBeforeBuildingIt asks for a trace ID of 128 KiB under a 64 KiB lease. The READY frame
// carries the ID, so it does not fit the lease and the request must fail before anything is sent.
func TestTraceSpanQueryReservesTheReadyFrameBeforeBuildingIt(t *testing.T) {
	fixture := openSpanFixture(t, "g1")
	writeSpanBlocks(t, fixture, threeSpanBlocks)
	proc := newSpanProcessor(protector.NewQueryBudget(&protector.Nop{}), map[string]trace.Trace{"g1": fixture.Trace()})
	lease := &spanChargeLease{limit: 64 << 10}
	sink := &recordingSink{}
	req := spanQueryRequest([]string{"g1"}, strings.Repeat("x", 128<<10))
	err := proc.execute(query.WithBudgetLease(context.Background(), lease), 1, req, sink)
	require.Error(t, err, "a READY frame larger than the lease must be rejected")
	require.Empty(t, sink.chunks, "nothing is sent for a frame that does not fit the lease")
	require.Zero(t, lease.Used())
}
