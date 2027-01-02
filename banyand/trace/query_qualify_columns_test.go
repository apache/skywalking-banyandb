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
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// stringColumnsPart builds an in-memory part, outside every table, with one block of the trace whose string columns have a
// different value in every row, so that they are stored with the plain encoding.
func stringColumnsPart(at int64, columns []string, rows, valueBytes int) *partWrapper {
	data := &traces{}
	padding := strings.Repeat("x", valueBytes)
	for row := range rows {
		values := make([]*tagValue, len(columns))
		for i, name := range columns {
			values[i] = &tagValue{tag: name, valueType: pbv1.ValueTypeStr, value: fmt.Appendf(nil, "%s-%04d-%s", name, row, padding)}
		}
		data.traceIDs = append(data.traceIDs, "big")
		data.timestamps = append(data.timestamps, at)
		data.spanIDs = append(data.spanIDs, fmt.Sprintf("span-%04d", row))
		data.spans = append(data.spans, []byte("x"))
		data.tags = append(data.tags, values)
	}
	mp := generateMemPart()
	mp.mustInitFromTraces(data)
	mp.partMetadata.ID = 1 << 40
	return newPartWrapper(mp, openMemPart(mp))
}

func heapWithColumns() int64 {
	runtime.GC()
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return int64(stats.HeapAlloc)
}

// While a decoded block is matched, the lease covers what the block keeps alive, every backing array of its values included.
func TestQualificationChargesEveryDecoderArray(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	fixture.write(t, []orderedSpan{{traceID: "big", spanID: "indexed", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)
	columns := []string{"c0", "c1", "c2", "c3", "c4", "c5"}
	const rows, valueBytes = 1024, 2048
	const columnBytes = rows * valueBytes
	wrapper := stringColumnsPart(at.UnixNano(), columns, rows, valueBytes)
	defer wrapper.decRef()

	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)
	var live int64
	var charged uint64
	// The filter sees the index row of the candidate first and its span second, while the block is decoded.
	filter := &rowCounter{onRow: func(row int) {
		if row == 2 {
			live, charged = heapWithColumns(), lease.Used()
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
	source.snapshots = []*snapshot{{parts: []*partWrapper{wrapper}, ref: 1}}
	next := qualification(t, source, []string{"span-0000"}, columns)
	before := heapWithColumns()
	_, found, err := next(ctx)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, 2, filter.rows)
	// The block keeps the payload of every column while its row is matched, whatever else it holds.
	require.GreaterOrEqual(t, charged, uint64(len(columns)*columnBytes), "the column payloads are not reserved while they are matched")
	// Three columns of slack cover what else the pull keeps.
	require.LessOrEqual(t, live-before, int64(charged)+3*columnBytes, "the block keeps more alive than the lease holds")
}
