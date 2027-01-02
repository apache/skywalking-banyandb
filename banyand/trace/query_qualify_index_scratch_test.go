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

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

const repro33Scratch = 8 << 20

// repro33Matcher says what matching takes and remembers what the lease held when it was first asked to match.
type repro33Matcher struct {
	lease *countingLease
	held  uint64
	calls int
}

func (m *repro33Matcher) Match([]*modelv1.Tag) (bool, error) {
	if m.calls == 0 {
		m.held = m.lease.Used()
	}
	m.calls++
	return true, nil
}

func (m *repro33Matcher) GetDecoder() model.TagValueDecoder { return mustDecodeTagValueAndArray }

func (m *repro33Matcher) ScratchBytes([]*modelv1.Tag) uint64 { return repro33Scratch }

// What matching takes beyond the tags is reserved for an index row as it is for a span.
func TestQualificationReservesTheIndexRowAnalysis(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: fixture.boundary.Add(time.Hour)}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)

	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)
	matcher := &repro33Matcher{lease: lease}
	source, release := openCandidateSource(ctx, t, fixture,
		orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, filter: matcher}, 0, 1)
	defer release()
	_, found, err := qualification(t, source, nil, []string{"strTag"})(ctx)
	require.NoError(t, err)
	require.True(t, found)
	require.Positive(t, matcher.calls)
	require.GreaterOrEqual(t, matcher.held, uint64(repro33Scratch), "the index row is matched without its scratch being reserved")
}
