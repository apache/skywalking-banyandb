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
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// A result that the consumer keeps, as a chunk does, keeps its trace ID alive, so the ID stays charged to the query when
// later windows forget the trace.
func TestOrderedQueryChargesTheIDsOfRetainedResults(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	// One trace more than the first window takes, so the results outlive their window.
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
	var retained []*model.TraceResult
	var idBytes uint64
	for i := range traces {
		r := result.Pull()
		require.NotNil(t, r, "trace %d is missing", i)
		require.NoError(t, r.Error)
		require.Equal(t, spans[i].traceID, r.TID)
		retained = append(retained, r)
		idBytes += uint64(len(r.TID))
	}

	require.GreaterOrEqual(t, lease.Used(), idBytes, "the %d retained results refer to their trace IDs", len(retained))

	for _, r := range retained {
		r.Charge.Release()
	}
	result.Release()
	require.Zero(t, lease.Used())
}
