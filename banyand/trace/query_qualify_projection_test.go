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

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// The projection of the predicate tags takes memory for every tag, so it is reserved before it is built: a query whose lease
// cannot pay for it is refused without having allocated it.
func TestQualificationReservesTheProjection(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	timeRange := writeStraddlingTrace(t, fixture, "")
	fixture.settle(t, timeRange)
	const predicateTags = 1 << 20
	tags := make([]string, predicateTags)
	tags[0] = "strTag"
	for i := 1; i < predicateTags; i++ {
		tags[i] = fmt.Sprintf("absent-%d", i)
	}
	lease := &countingLease{limit: 1 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
	defer release()
	next := qualification(t, source, []string{"first"}, tags)

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, found, err := next(ctx)
	runtime.ReadMemStats(&after)

	require.ErrorContains(t, err, "over the limit")
	require.False(t, found)
	require.Zero(t, lease.Used())
	// Less than a quarter of the string headers of the projected names.
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(predicateTags*4), "the projection was built before it was reserved")
}
