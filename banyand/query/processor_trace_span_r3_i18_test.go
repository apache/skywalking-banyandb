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

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/trace"
	"github.com/apache/skywalking-banyandb/pkg/bus"
)

// TestTraceSpanQueryRejectsMoreGroupsThanTheRequestLimit names 65 groups, one more than the 64 a query request may name. The
// Scan path does not validate the request, so the span query must reject it itself before anything is sent.
func TestTraceSpanQueryRejectsMoreGroupsThanTheRequestLimit(t *testing.T) {
	fixture := openSpanFixture(t, "g1")
	writeSpanBlocks(t, fixture, threeSpanBlocks)
	proc := newSpanProcessor(protector.NewQueryBudget(&protector.Nop{}), map[string]trace.Trace{"g1": fixture.Trace()})
	groups := make([]string, 65)
	for i := range groups {
		groups[i] = "g1"
	}
	sink := &recordingSink{}
	err := proc.RevStream(context.Background(), bus.NewMessage(1, spanQueryRequest(groups, "trace-A")), sink)
	require.Error(t, err, "a request naming more than 64 groups must be rejected")
	require.Empty(t, sink.chunks, "nothing, not even READY, is sent for a rejected request")
}
