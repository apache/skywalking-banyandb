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

	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// primaryReadWatcher tells of every read.
type primaryReadWatcher struct {
	fs.Reader
	onRead func()
}

func (r primaryReadWatcher) Read(offset int64, buffer []byte) (int, error) {
	r.onRead()
	return r.Reader.Read(offset, buffer)
}

// Once the query is canceled, here by the match of the last span of a part, the walk starts no further storage read.
func TestQualificationReadsNothingAfterCancellation(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)
	wrappers := make([]*partWrapper, 2)
	for i := range wrappers {
		data := &traces{}
		appendSpan(data, "big", fmt.Sprintf("span-%d", i), at)
		mp := memPartOfTraces(data)
		mp.partMetadata.ID = 1<<40 + uint64(i)
		wrappers[i] = newPartWrapper(mp, openMemPart(mp))
		defer wrappers[i].decRef()
	}

	lease := &countingLease{limit: 1 << 30}
	ctx, cancel := context.WithCancel(query.WithBudgetLease(context.Background(), lease))
	defer cancel()
	late := 0
	wrappers[1].p.primary = primaryReadWatcher{Reader: wrappers[1].p.primary, onRead: func() {
		if ctx.Err() != nil {
			late++
		}
	}}
	// The filter sees the index row of the candidate first and its span second.
	filter := &rowCounter{onRow: func(row int) {
		if row == 2 {
			cancel()
		}
	}}
	source, release := openCandidateSource(ctx, t, fixture,
		orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, filter: filter}, 0, 1)
	pinned := source.snapshots
	// The source releases the snapshots it pinned, not the view of the test.
	defer func() {
		source.snapshots = pinned
		release()
	}()
	// The walk reads the parts in this order.
	source.snapshots = []*snapshot{{parts: wrappers, ref: 1}}
	_, found, err := qualification(t, source, []string{"span-0"}, []string{"strTag"})(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, found)
	require.Equal(t, 2, filter.rows)
	require.Zero(t, late, "a primary block was read after the cancellation")
}
