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

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// A panic while an index row is filtered fails the qualification as one in a core block does: the pull returns the error,
// releases what it holds and keeps reporting the failure.
func TestQualificationRecoversAnIndexPanic(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	timeRange := writeStraddlingTrace(t, fixture, "")
	fixture.settle(t, timeRange)
	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)
	// The first row the filter sees is an index row.
	source, release := openCandidateSource(ctx, t, fixture,
		orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, filter: &panicAfter{}}, 0, 1)
	defer release()
	next := qualification(t, source, []string{"first"}, []string{"strTag"})
	var found bool
	var err error
	require.NotPanics(t, func() { _, found, err = next(ctx) })
	require.ErrorContains(t, err, "the filter failed")
	require.False(t, found)
	require.Zero(t, lease.Used())
	require.NotPanics(t, func() { _, found, err = next(ctx) })
	require.ErrorContains(t, err, "the filter failed", "the failure stays")
	require.False(t, found)
}
