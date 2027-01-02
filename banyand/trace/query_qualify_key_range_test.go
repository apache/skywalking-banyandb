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
	"time"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// failingOnValue is a tag filter that fails on the rows with a tag of the given value and accepts the others.
type failingOnValue struct {
	err   error
	value string
}

func (f *failingOnValue) Match(tags []*modelv1.Tag) (bool, error) {
	for _, t := range tags {
		if t.GetValue().GetStr().GetValue() == f.value {
			return false, f.err
		}
	}
	return true, nil
}

func (f *failingOnValue) GetDecoder() model.TagValueDecoder { return mustDecodeTagValueAndArray }

// A row outside the time range of the query is not part of it, so it cannot fail the query, although its index block is read.
func TestQualificationIgnoresRowsOutsideTheKeyRange(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	fixture.tr.l = logger.GetLogger("test-qualification-key-range")
	at := fixture.boundary.Add(3 * time.Hour)
	// Both rows are written to one index block.
	fixture.write(t, []orderedSpan{
		{traceID: "before", spanID: "before-a", tag: "outside", series: 1, at: fixture.boundary.Add(time.Hour)},
		{traceID: "within", spanID: "within-a", tag: "inside", series: 1, at: at},
	})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary.Add(2*time.Hour), fixture.boundary.Add(23*time.Hour))
	requireReleased := fixture.settle(t, timeRange)
	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := openCandidateSource(ctx, t, fixture, orderedQuery{
		index: orderedTimestampIndex, timeRange: timeRange, filter: &failingOnValue{value: "outside", err: errors.New("cannot match the row")},
	}, 0, 1)
	defer release()
	got := drainQualified(ctx, t, qualification(t, source, nil, []string{"strTag"}))
	require.Equal(t, []candidate{{id: "within", key: at.UnixNano()}}, got)
	require.Zero(t, lease.Used())
	release()
	requireReleased(t)
}
