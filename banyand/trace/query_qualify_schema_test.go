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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// What a pull builds from a wide schema stays paid for as long as it is held.
func TestQualificationHoldsTheSchemaTagTypes(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)
	for i := range 50_000 {
		fixture.tr.schema.Tags = append(fixture.tr.schema.Tags,
			&databasev1.TraceTagSpec{Name: fmt.Sprintf("wide-%05d", i), Type: databasev1.TagType_TAG_TYPE_STRING})
	}

	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)
	var before, live int64
	var charged uint64
	measuring := false
	countDecodes(t, func() {
		if measuring {
			measuring = false
			live, charged = heapAfterLookup(), lease.Used()
		}
	})
	pull := func(measure bool) {
		source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
		defer release()
		next := qualification(t, source, []string{"missing"}, nil)
		before = heapAfterLookup()
		measuring = measure
		_, found, err := next(ctx)
		require.NoError(t, err)
		require.False(t, found)
	}
	// The first pull sets up what the process keeps, the second one is measured.
	pull(false)
	pull(true)
	require.NotZero(t, charged)
	require.LessOrEqual(t, live-before, int64(charged)+256<<10, "the pull keeps more alive than the lease holds")
}
