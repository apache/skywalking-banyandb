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
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// repro70Lease remembers what was held after the first charge and the least that was held after a refund since.
type repro70Lease struct {
	countingLease
	first    uint64
	lowest   uint64
	watching bool
}

func (l *repro70Lease) Charge(size uint64) error {
	err := l.countingLease.Charge(size)
	if err == nil && l.watching && l.first == 0 {
		l.first, l.lowest = l.used, l.used
	}
	return err
}

func (l *repro70Lease) Refund(size uint64) {
	l.countingLease.Refund(size)
	if l.watching {
		l.lowest = min(l.lowest, l.used)
	}
}

func (l *repro70Lease) Owner() any { return l }

// The selected parts live on after the selection, so their charge is not given back before what replaces it is taken: another
// user of a shared lease could take the credit in between.
func TestSpanStreamKeepsThePartListsChargedWhileTheyLive(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: fixture.boundary.Add(time.Hour)}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)

	lease := &repro70Lease{countingLease: countingLease{limit: 1 << 30}, watching: true}
	ctx := query.WithBudgetLease(context.Background(), lease)
	stream, err := fixture.tr.QuerySpans(ctx, model.TraceSpanQueryOptions{TraceID: "big", TimeRange: &timeRange, Tags: []string{"strTag"}})
	lease.watching = false
	require.NoError(t, err)
	defer stream.Close()
	require.Positive(t, lease.first)
	require.GreaterOrEqual(t, lease.lowest, lease.first, "the charge of the selected parts was given back while they live")
}
