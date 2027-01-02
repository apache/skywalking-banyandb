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
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// nestingValueReader calls onRead after every read, while the block that is read is being decoded.
type nestingValueReader struct {
	fs.Reader
	onRead func()
}

func (r nestingValueReader) Read(offset int64, buffer []byte) (int, error) {
	n, err := r.Reader.Read(offset, buffer)
	r.onRead()
	return n, err
}

// Streams that share a lease and decode at the same time cannot all expand into the same credit: a stream the lease has no
// room for is refused before it expands its values.
func TestSpanStreamsReserveTheDecodeExpansion(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	at := fixture.boundary.Add(time.Hour)
	const rows, valueBytes = 512, 8 << 10
	const expanded = rows * valueBytes
	data := &traces{}
	for row := range rows {
		value := fmt.Appendf(nil, "%04d%s", row, strings.Repeat("x", valueBytes))
		appendSpan(data, "big", fmt.Sprintf("span-%04d", row), at, strTagColumn(value))
	}
	addIndexed(t, fixture, memPartOfTraces(data), []orderedSpan{{traceID: "big", tag: "x", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)

	// Room for two expansions and what goes with them, not for three.
	lease := &countingLease{limit: 5 * expanded / 2}
	ctx := query.WithBudgetLease(context.Background(), lease)
	var streams [3]*spanStream
	for i := range streams {
		opened, err := fixture.tr.QuerySpans(ctx, model.TraceSpanQueryOptions{
			TraceID: "big", TimeRange: &timeRange, Tags: []string{"strTag"}, ExcludeSpan: true, MaxBatchRows: 1,
		})
		require.NoError(t, err)
		defer opened.Close()
		stream, ok := opened.(*spanStream)
		require.True(t, ok)
		streams[i] = stream
	}
	var stored *part
	for _, s := range streams[0].snapshots {
		for _, pw := range s.parts {
			if pw.p.tags["strTag"] != nil {
				stored = pw.p
			}
		}
	}
	require.NotNil(t, stored)

	totalAllocated := func() uint64 {
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		return stats.TotalAlloc
	}
	type outcome struct {
		err       error
		event     model.TraceSpanEvent
		allocated uint64
	}
	var outcomes [3]outcome
	// resumed is what had been allocated when a stream started, or went on after the streams it let run.
	var resumed [3]uint64
	run := func(i int) {
		resumed[i] = totalAllocated()
		event, err := streams[i].Next(ctx)
		outcomes[i] = outcome{event: event, err: err, allocated: totalAllocated() - resumed[i]}
	}
	original := stored.tags["strTag"]
	defer func() {
		stored.tags["strTag"] = original
		for _, got := range outcomes {
			if got.event.Batch != nil {
				got.event.Batch.Release()
			}
		}
	}()
	reads := 0
	// Each stream lets the next one decode while its own decode is under way.
	stored.tags["strTag"] = nestingValueReader{Reader: original, onRead: func() {
		current := reads
		reads++
		if current+1 < len(streams) {
			run(current + 1)
		}
		resumed[current] = totalAllocated()
	}}
	run(0)

	require.Equal(t, len(streams), reads, "every stream read its values while the ones before it were decoding")
	refused, served := 0, 0
	for i, got := range outcomes {
		if got.err == nil {
			served++
			require.Equal(t, model.TraceSpanEventBatch, got.event.Kind, "stream %d", i)
			require.Equal(t, []string{"span-0000"}, got.event.Batch.SpanIDs, "stream %d", i)
			require.Len(t, got.event.Batch.Columns, 1, "stream %d", i)
			require.Equal(t, fmt.Sprintf("%04d%s", 0, strings.Repeat("x", valueBytes)), got.event.Batch.Columns[0][0].GetStr().GetValue(), "stream %d", i)
			continue
		}
		refused++
		require.True(t, errors.Is(got.err, vectorized.ErrMemoryBudgetExceeded) || strings.Contains(got.err.Error(), "over the limit"),
			"stream %d: %v", i, got.err)
		require.Less(t, got.allocated, uint64(expanded/2), "stream %d expanded its values before the lease refused it", i)
	}
	require.Equal(t, 2, served, "the lease holds two expansions")
	require.Equal(t, 1, refused, "the lease cannot hold three")
}
