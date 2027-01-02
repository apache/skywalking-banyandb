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
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// The predicate columns of a block with no requested span ID are not needed, so their size does not fail the qualification
// before a later block that matches.
func TestQualificationSkipsTheColumnsOfABlockWithoutTheSpanID(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)
	wrapperOf := func(id uint64, spanID string, value []byte) *partWrapper {
		data := &traces{}
		appendSpan(data, "big", spanID, at, strTagColumn(value))
		mp := memPartOfTraces(data)
		mp.partMetadata.ID = id
		return newPartWrapper(mp, openMemPart(mp))
	}
	first := wrapperOf(1<<40, "other", bytes.Repeat([]byte("x"), 4<<20))
	defer first.decRef()
	second := wrapperOf(1<<40+1, "wanted", []byte("v"))
	defer second.decRef()

	lease := &countingLease{limit: 1 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
	pinned := source.snapshots
	// The source releases the snapshots it pinned, not the view of the test.
	defer func() {
		source.snapshots = pinned
		release()
	}()
	// The walk reads the parts in this order.
	source.snapshots = []*snapshot{{parts: []*partWrapper{first, second}, ref: 1}}
	_, found, err := qualification(t, source, []string{"wanted"}, []string{"strTag"})(ctx)
	require.NoError(t, err)
	require.True(t, found)
}
