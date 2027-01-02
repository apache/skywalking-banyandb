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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

func TestQualificationReportsTheIndexMatcherError(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	// The index logs ordinary matcher errors through the trace's logger.
	fixture.tr.l = logger.GetLogger("test-qualification-index-error")
	timeRange := writeStraddlingTrace(t, fixture, "")
	fixture.settle(t, timeRange)
	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)
	matchErr := errors.New("cannot evaluate the index tag predicate")
	source, release := openCandidateSource(ctx, t, fixture,
		orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, filter: &failingAfter{err: matchErr}}, 0, 1)
	defer release()
	// Without a span-ID residual, only the index evaluates the matcher.
	next := qualification(t, source, nil, []string{"strTag"})
	// Neither cancellation nor a smaller budget on later pulls may mask the original failure.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	for pull, pullCtx := range []context.Context{ctx, canceled, ctx} {
		_, found, err := next(pullCtx)
		require.ErrorIs(t, err, matchErr, "pull %d must report the index matcher failure", pull+1)
		require.False(t, found)
		require.Zero(t, lease.Used())
		lease.limit = 0
	}
}
