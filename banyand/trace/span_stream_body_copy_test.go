// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package trace

import (
	"bytes"
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// repro46Lease remembers by how much the allocations since start passed what was reserved, as seen at each charge.
type repro46Lease struct {
	countingLease
	start    uint64
	excess   int64
	watching bool
}

func (l *repro46Lease) Charge(size uint64) error {
	if l.watching {
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		l.excess = max(l.excess, int64(stats.TotalAlloc-l.start)-int64(l.used))
	}
	return l.countingLease.Charge(size)
}

func (l *repro46Lease) Owner() any { return l }

// A span body is reserved once, so its decode holds one buffer of its size.
func TestSpanStreamReservesTheBodiesItDecodes(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	const bodySize = 16 << 20
	data := &traces{}
	appendSpan(data, "big", "span-0", at)
	data.spans[0] = bytes.Repeat([]byte("b"), bodySize)
	addIndexed(t, fixture, memPartOfTraces(data), []orderedSpan{{traceID: "big", tag: "x", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)

	lease := &repro46Lease{countingLease: countingLease{limit: 1 << 30}}
	ctx := query.WithBudgetLease(context.Background(), lease)
	stream, err := fixture.tr.QuerySpans(ctx, model.TraceSpanQueryOptions{TraceID: "big", TimeRange: &timeRange, MaxBatchRows: 1})
	require.NoError(t, err)
	defer stream.Close()
	decodes := countDecodes(t, func() {
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		lease.start, lease.watching = stats.TotalAlloc, true
	})
	event, err := stream.Next(ctx)
	lease.watching = false
	require.NoError(t, err)
	require.Equal(t, model.TraceSpanEventBatch, event.Kind)
	event.Batch.Release()
	require.Equal(t, 1, *decodes)
	require.LessOrEqual(t, lease.excess, int64(bodySize/2), "the decode allocated more than was reserved for it")
}
