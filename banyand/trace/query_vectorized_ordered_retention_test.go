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
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// The query is charged for every trace ID it still refers to, also after a window that is smaller than the one before it.
func TestOrderedQueryChargesTheIDsItStillRefersTo(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	// One trace more than the first window takes, so the second window is smaller.
	const traces = firstTraceWindow + 1
	var spans []orderedSpan
	var series []common.SeriesID
	for i := range traces {
		// Every trace has a series, and with it an index block, of its own, so the index holds little at a time.
		series = append(series, common.SeriesID(i+1))
		spans = append(spans, orderedSpan{
			traceID: fmt.Sprintf("%s-%03d", strings.Repeat("p", 4<<10), i), spanID: fmt.Sprintf("s%03d", i),
			at: fixture.boundary.Add(time.Hour + time.Duration(i)*time.Second), series: series[i],
		})
	}
	fixture.write(t, spans)
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(2*time.Hour))
	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(query.WithIncrementalResults(context.Background()), lease)
	result := fixture.querySeries(ctx, t, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, series...)
	defer result.Release()
	for i := range traces {
		r := result.Pull()
		require.NotNil(t, r, "trace %d is missing", i)
		require.NoError(t, r.Error)
		require.Equal(t, spans[i].traceID, r.TID)
		r.Charge.Release()
	}

	// Everything the scan can still reach, including the unused capacity of its slices.
	loader := result.(*vectorizedTraceQueryResult).loader
	live := make(map[string]struct{})
	for _, id := range loader.order[:cap(loader.order)] {
		live[id] = struct{}{}
	}
	for id := range loader.keys {
		live[id] = struct{}{}
	}
	for id := range loader.byTrace {
		live[id] = struct{}{}
	}
	if loader.source != nil {
		for _, selected := range loader.source.pending[:cap(loader.source.pending)] {
			live[selected.id] = struct{}{}
		}
		// A key that is not a string, such as a fingerprint, refers to no ID.
		for key := range loader.source.seen.traces {
			if id, ok := any(key).(string); ok {
				live[id] = struct{}{}
			}
		}
	}
	var liveBytes uint64
	for id := range live {
		liveBytes += uint64(len(id))
	}
	require.GreaterOrEqual(t, lease.Used(), liveBytes, "%d trace IDs are still referred to", len(live))

	result.Release()
	require.Zero(t, lease.Used())
}
