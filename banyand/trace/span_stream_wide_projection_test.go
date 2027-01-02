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
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// What a projection takes is reserved before it is allocated, so one too wide for the lease fails without being copied.
func TestSpanStreamReservesTheProjectionBeforeCopyingIt(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: fixture.boundary.Add(time.Hour)}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)
	names := make([]string, 1<<19)
	for i := range names {
		names[i] = fmt.Sprintf("absent-%d", i)
	}

	lease := &countingLease{limit: 1 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	stream, err := fixture.tr.QuerySpans(ctx, model.TraceSpanQueryOptions{TraceID: "big", TimeRange: &timeRange, Tags: names})
	if err == nil {
		_, err = stream.Next(ctx)
		stream.Close()
	}
	runtime.ReadMemStats(&after)
	require.Error(t, err)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(2<<20), "the projection was allocated before it was refused")
}
