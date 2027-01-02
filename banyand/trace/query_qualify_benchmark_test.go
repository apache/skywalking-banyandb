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
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// BenchmarkTraceQualification measures peak query reservations separately from cumulative Go allocations.
// Timestamp order lets the cursor forget each completed trace. Every other candidate fails the residual span-ID filter.
func BenchmarkTraceQualification(b *testing.B) {
	const budget = 4 << 20
	for _, count := range []int{8192, 32768} {
		b.Run(fmt.Sprintf("candidates=%d", count), func(b *testing.B) {
			fixture := newOrderedFixture(b)
			defer fixture.cleanup()
			start := fixture.boundary.Add(time.Hour)
			spans := make([]orderedSpan, count)
			for i := range spans {
				id := "other"
				if i%2 == 0 {
					id = "wanted"
				}
				spans[i] = orderedSpan{
					traceID: fmt.Sprintf("trace-%08d", i), spanID: id, tag: "error", series: 1,
					at: start.Add(time.Duration(i) * time.Second),
				}
			}
			fixture.write(b, spans)
			timeRange := timestamp.NewInclusiveTimeRange(start, spans[count-1].at)
			requireReleased := fixture.settle(b, timeRange)
			options := fixture.options(orderedQuery{timeRange: timeRange, index: orderedTimestampIndex, filter: &rowCounter{}})
			var peak uint64
			b.ReportAllocs()
			for b.Loop() {
				lease := &peakLease{countingLease: countingLease{limit: budget}}
				ctx := query.WithBudgetLease(b.Context(), lease)
				source, release := qualificationSource(ctx, b, fixture, options)
				next := source.qualifiedTraces([]string{"wanted"}, []string{"strTag"})
				for i := 0; ; i += 2 {
					got, found, err := next(ctx)
					if err != nil || found != (i < count) || (found && (got.id != spans[i].traceID || got.key != spans[i].at.UnixNano())) {
						release()
						b.Fatalf("candidate %d: got %v, found=%t, err=%v", i, got, found, err)
					}
					if !found {
						break
					}
				}
				release()
				require.Zero(b, lease.Used())
				peak = max(peak, lease.peak)
			}
			requireReleased(b)
			require.Positive(b, peak)
			require.LessOrEqual(b, peak, uint64(budget))
			b.ReportMetric(float64(peak), "peak-reserved-B")
		})
	}
}
