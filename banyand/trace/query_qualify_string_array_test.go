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
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/sidx"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// repro67Lease remembers the last charge and what had been allocated when it was made.
type repro67Lease struct {
	countingLease
	at   uint64
	last uint64
}

func (l *repro67Lease) Charge(size uint64) error {
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	l.at, l.last = stats.TotalAlloc, size
	return l.countingLease.Charge(size)
}

func (l *repro67Lease) Owner() any { return l }

// What converting the values of a matched span allocates is reserved before it is allocated.
func TestQualificationReservesTheStringArrayItBuilds(t *testing.T) {
	fixture := newOrderedFixture(t)
	defer fixture.cleanup()
	fixture.tr.schema.Tags = append(fixture.tr.schema.Tags,
		&databasev1.TraceTagSpec{Name: "arr", Type: databasev1.TagType_TAG_TYPE_STRING_ARRAY})
	at := fixture.boundary.Add(time.Hour)
	// Each delimiter ends an empty element.
	data := &traces{}
	appendSpan(data, "big", "s", at, &tagValue{tag: "arr", valueType: pbv1.ValueTypeStrArr, value: bytes.Repeat([]byte{'|'}, 1<<18)})
	addIndexed(t, fixture, memPartOfTraces(data), []orderedSpan{{traceID: "big", tag: "x", series: 1, at: at}})
	timeRange := timestamp.NewInclusiveTimeRange(fixture.boundary, fixture.boundary.Add(23*time.Hour))
	fixture.settle(t, timeRange)

	lease := &repro67Lease{countingLease: countingLease{limit: 1 << 30}}
	ctx := query.WithBudgetLease(context.Background(), lease)
	var allocated, charged uint64
	// The filter sees the index row first and the span second.
	filter := &rowCounter{onRow: func(row int) {
		if row == 2 {
			var stats runtime.MemStats
			runtime.ReadMemStats(&stats)
			allocated, charged = stats.TotalAlloc-lease.at, lease.last
		}
	}}
	source, release := openCandidateSource(ctx, t, fixture,
		orderedQuery{index: orderedTimestampIndex, timeRange: timeRange, filter: filter}, 0, 1)
	defer release()
	_, found, err := qualification(t, source, []string{"s"}, []string{"arr"})(ctx)
	require.NoError(t, err)
	require.True(t, found)
	require.Positive(t, allocated)
	require.LessOrEqual(t, allocated, charged+64<<10, "the conversion allocated more than was charged for the row")
}

// The encoded index row fits the smaller lease, but its slice headers alone do not.
func TestQualificationReservesIndexArrayExpansion(t *testing.T) {
	for name, typ := range map[string]pbv1.ValueType{"strings": pbv1.ValueTypeStrArr, "integers": pbv1.ValueTypeInt64Arr} {
		t.Run(name, func(t *testing.T) {
			f := newOrderedFixture(t)
			defer f.cleanup()
			at := f.boundary.Add(time.Hour)
			values := make([][]byte, 65536)
			value := []byte("a")
			if typ == pbv1.ValueTypeInt64Arr {
				value = make([]byte, 8)
			}
			for i := range values {
				values[i] = value
			}
			addRowWithIndexTags(t, f, "big", at, []sidx.Tag{{Name: "arr", ValueArr: values, ValueType: typ}})
			tr := timestamp.NewInclusiveTimeRange(f.boundary, f.boundary.Add(23*time.Hour))
			checkReleased := f.settle(t, tr)
			for _, limit := range []uint64{1 << 20, 8 << 20} {
				lease := &countingLease{limit: limit}
				ctx := query.WithBudgetLease(context.Background(), lease)
				filter := &repro57Matcher{keys: make(map[string]int)}
				source, release := openCandidateSource(ctx, t, f, orderedQuery{index: orderedTimestampIndex, timeRange: tr, filter: filter}, 0, 1)
				_, found, err := qualification(t, source, nil, []string{"arr"})(ctx)
				release()
				require.Zero(t, lease.Used())
				if limit == 1<<20 {
					require.ErrorContains(t, err, "over the limit")
					require.False(t, found)
					require.Empty(t, filter.keys)
				} else {
					require.NoError(t, err)
					require.True(t, found)
					require.Equal(t, 1, filter.keys["arr"])
				}
			}
			checkReleased(t)
		})
	}
}
