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
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// A query that is canceled while the last span is matched gets the cancellation, not a qualified trace.
func TestQualificationCancelledByTheLastMatch(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	fixture.write(t, []orderedSpan{{traceID: "one", spanID: "first", series: 1, at: fixture.boundary.Add(time.Hour)}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)
	lease := &countingLease{limit: 1 << 30}
	ctx, cancel := context.WithCancel(query.WithBudgetLease(context.Background(), lease))
	defer cancel()
	// The filter sees the index row of the candidate first and its span second.
	filter := &rowCounter{onRow: func(row int) {
		if row == 2 {
			cancel()
		}
	}}
	source, release := openCandidateSource(ctx, t, fixture,
		orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, filter: filter}, 0, 1)
	defer release()
	_, found, err := qualification(t, source, []string{"first"}, []string{"strTag"})(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, found)
	require.Equal(t, 2, filter.rows)
	require.Zero(t, lease.Used())
}
