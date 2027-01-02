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

	"github.com/apache/skywalking-banyandb/pkg/convert"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

// constantNumberPart builds an in-memory part, outside every table, with one block of the trace whose integer tag has the same
// value in every row, which is stored in a few bytes.
func constantNumberPart(at int64, rows int) *partWrapper {
	data := &traces{}
	for range rows {
		data.traceIDs = append(data.traceIDs, "big")
		data.timestamps = append(data.timestamps, at)
		data.spanIDs = append(data.spanIDs, "s")
		data.spans = append(data.spans, []byte("x"))
		data.tags = append(data.tags, []*tagValue{{tag: "num", valueType: pbv1.ValueTypeInt64, value: convert.Int64ToBytes(7)}})
	}
	mp := generateMemPart()
	mp.mustInitFromTraces(data)
	mp.partMetadata.ID = 1 << 40
	return newPartWrapper(mp, openMemPart(mp))
}

// The values of a numeric predicate tag expand far beyond their stored size, and the decoder allowance does not bound them,
// so they and the array they are decoded through are reserved before the decode.
func TestQualificationReservesExpandedNumericValues(t *testing.T) {
	const rows = 50_000
	checkNumericReservation(t, func(at time.Time) *partWrapper {
		return constantNumberPart(at.UnixNano(), rows)
	}, rows*(24+8+8)) // Slice header, value and integer scratch per row.
}

// Column allocations follow span-ID selection. Measure the lease at the first read of the selected column.
func checkNumericReservation(t *testing.T, build func(time.Time) *partWrapper, minimum uint64) {
	t.Helper()
	lease := &countingLease{limit: 1 << 30}
	var metadata *recordingValueReader
	open := qualificationView(t, func(at time.Time) *partWrapper {
		wrapper := build(at)
		metadata = &recordingValueReader{Reader: wrapper.p.tagMetadata["num"], lease: lease}
		wrapper.p.tagMetadata["num"] = metadata
		return wrapper
	})
	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := open(ctx)
	defer release()
	var before uint64
	decodes := countDecodes(t, func() { before = lease.Used() })
	_, found, err := qualification(t, source, []string{"s"}, []string{"num"})(ctx)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, 1, *decodes)
	require.GreaterOrEqual(t, metadata.used, before+minimum)
}
