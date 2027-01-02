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
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// Analyzing a stored value for a MATCH condition takes many times its size. The qualification either stays within the lease
// or refuses for lack of budget.
func TestQualificationBudgetsTheTextAnalysis(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	// A MATCH condition takes the analyzer of the index rule that has the name of its tag.
	fixture.tr.OnIndexUpdate([]*databasev1.IndexRule{
		{Metadata: &commonv1.Metadata{Name: orderedTimestampIndex}, Tags: []string{"timestamp"}},
		{Metadata: &commonv1.Metadata{Name: orderedDurationIndex}, Tags: []string{"duration"}},
		{Metadata: &commonv1.Metadata{Name: "strTag"}, Tags: []string{"strTag"}, Analyzer: index.AnalyzerSimple},
	})
	at := fixture.boundary.Add(time.Hour)
	// 1 MiB of one-letter words.
	data := &traces{}
	appendSpan(data, "big", "span-0", at, strTagColumn([]byte(strings.Repeat("a ", 1<<19))))
	addIndexed(t, fixture, memPartOfTraces(data), []orderedSpan{{traceID: "big", tag: "a", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	requireReleased := fixture.settle(t, timeRange)
	criteria := both(spanIDIn("span-0"), condition("strTag", modelv1.Condition_BINARY_OP_MATCH, strTagValue("a")))
	want, options := existingQuery(t, fixture, criteria, orderedTimestampIndex, false, timeRange)
	require.Len(t, want, 1)

	// The lease holds the value and its copies several times over, not the words the analysis makes of it.
	lease := &countingLease{limit: 8 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := qualificationSource(ctx, t, fixture, options)
	defer release()
	next := qualification(t, source, []string{"span-0"}, []string{"strTag"})
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, found, err := next(ctx)
	runtime.ReadMemStats(&after)
	if err != nil {
		require.True(t, errors.Is(err, vectorized.ErrMemoryBudgetExceeded) || strings.Contains(err.Error(), "over the limit"),
			"not a budget failure: %v", err)
	} else {
		require.True(t, found)
		require.LessOrEqual(t, after.TotalAlloc-before.TotalAlloc, lease.Limit(), "the pull allocated more than the lease could hold")
	}
	release()
	require.Zero(t, lease.Used())
	requireReleased(t)
}
