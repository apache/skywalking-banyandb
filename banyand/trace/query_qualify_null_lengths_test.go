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

	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// The length table of a column is not a payload, so what earlier columns took of the payload bound must not refuse it while
// the lease has room for the whole block.
func TestQualificationDecodesAnAllNullColumnAfterAPayload(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	const rows, valueBytes = 300, 1000
	data := &traces{}
	for row := range rows {
		value := fmt.Sprintf("%03d", row) + strings.Repeat("x", valueBytes-3)
		appendSpan(data, "big", fmt.Sprintf("s%03d", row), at, strTagColumn([]byte(value)),
			&tagValue{tag: "duration", valueType: pbv1.ValueTypeInt64})
	}
	addIndexed(t, fixture, memPartOfTraces(data), []orderedSpan{{traceID: "big", tag: "x", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)

	// pull qualifies the trace under a lease of limit bytes and returns what was held when the block was about to be decoded.
	pull := func(limit uint64) (uint64, bool, error) {
		lease := &countingLease{limit: limit}
		ctx := query.WithBudgetLease(context.Background(), lease)
		source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
		defer release()
		var held uint64
		countDecodes(t, func() { held = lease.Used() })
		_, found, err := qualification(t, source, []string{"s000"}, []string{"strTag", "duration"})(ctx)
		return held, found, err
	}
	held, found, err := pull(1 << 30)
	require.NoError(t, err)
	require.True(t, found)

	// Half of what is left bounds the payloads: the span IDs, kept twice, the string values, and 100 bytes over.
	const payload, idBytes = rows * valueBytes, rows * 4
	_, found, err = pull(held + 2*(payload+2*idBytes+100))
	require.NoError(t, err)
	require.True(t, found)
}
