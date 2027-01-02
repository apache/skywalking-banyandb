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

	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// A residual predicate reads only the data it needs. A block with no requested span ID cannot match whatever its predicate
// column holds, so a column of it that cannot be read does not keep a later block from qualifying the trace.
func TestQualificationIsNotFailedByAColumnItDoesNotNeed(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)
	wrappers := make([]*partWrapper, 2)
	for i, spanID := range []string{"other", "wanted"} {
		data := &traces{}
		appendSpan(data, "big", spanID, at, strTagColumn([]byte("v")))
		mp := memPartOfTraces(data)
		mp.partMetadata.ID = 1<<40 + uint64(i)
		wrappers[i] = newPartWrapper(mp, openMemPart(mp))
		defer wrappers[i].decRef()
	}
	// Only the values of the block without the requested span ID cannot be read.
	wrappers[0].p.tags["strTag"] = panickingReader{Reader: wrappers[0].p.tags["strTag"]}

	// The lease has room for every column, so nothing but the read itself can fail.
	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
	pinned := source.snapshots
	// The source releases the snapshots it pinned, not the view of the test.
	defer func() {
		source.snapshots = pinned
		release()
	}()
	// The walk reads the parts in this order.
	source.snapshots = []*snapshot{{parts: wrappers, ref: 1}}
	selected, found, err := qualification(t, source, []string{"wanted"}, []string{"strTag"})(ctx)
	require.NoError(t, err, "a column that no requested span needs failed the qualification")
	require.True(t, found)
	require.Equal(t, "big", selected.id)
}
