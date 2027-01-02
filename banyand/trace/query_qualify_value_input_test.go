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
	"math/rand"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// recordingValueReader remembers the largest buffer it was asked to fill, and what the lease held then.
type recordingValueReader struct {
	fs.Reader
	lease    *countingLease
	size     int
	capacity int
	used     uint64
}

func (r *recordingValueReader) Read(offset int64, buffer []byte) (int, error) {
	if cap(buffer) > r.capacity {
		r.size, r.capacity, r.used = len(buffer), cap(buffer), r.lease.Used()
	}
	return r.Reader.Read(offset, buffer)
}

// The buffer a predicate column is read into is reserved with the capacity it has, before it is read.
func TestQualificationReservesTheValueInputBuffer(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)
	// Random values do not compress, so the stored column is a little larger than 2 MiB.
	const rows, valueBytes = 1100, 2000
	random := rand.New(rand.NewSource(14662)) //nolint:gosec // a reproducible sequence
	data := &traces{}
	for row := range rows {
		value := make([]byte, valueBytes)
		_, err := random.Read(value)
		require.NoError(t, err)
		appendSpan(data, "big", fmt.Sprintf("span-%04d", row), at, strTagColumn(value))
	}
	mp := memPartOfTraces(data)
	mp.partMetadata.ID = 1 << 40
	wrapper := newPartWrapper(mp, openMemPart(mp))
	defer wrapper.decRef()
	lease := &countingLease{limit: 1 << 30}
	reader := &recordingValueReader{Reader: wrapper.p.tags["strTag"], lease: lease}
	wrapper.p.tags["strTag"] = reader

	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := openCandidateSource(ctx, t, fixture, orderedQuery{index: orderedTimestampIndex, timeRange: timeRange}, 0, 1)
	pinned := source.snapshots
	// The source releases the snapshots it pinned, not the view of the test.
	defer func() {
		source.snapshots = pinned
		release()
	}()
	source.snapshots = []*snapshot{{parts: []*partWrapper{wrapper}, ref: 1}}
	next := qualification(t, source, []string{"span-0000"}, []string{"strTag"})
	// Two collections empty the buffer pools.
	runtime.GC()
	runtime.GC()
	_, found, err := next(ctx)
	require.NoError(t, err)
	require.True(t, found)
	require.Greater(t, reader.size, 1<<21)
	require.GreaterOrEqual(t, reader.used, uint64(reader.capacity), "the input buffer is larger than what was reserved")
}
