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

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// repro35Lease remembers by how much the allocations since start passed what was reserved, as seen at each charge.
type repro35Lease struct {
	countingLease
	start    uint64
	excess   int64
	watching bool
}

func (l *repro35Lease) Charge(bytes uint64) error {
	if l.watching {
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		l.excess = max(l.excess, int64(stats.TotalAlloc-l.start)-int64(l.used))
	}
	return l.countingLease.Charge(bytes)
}

func (l *repro35Lease) Owner() any { return l }

// The decoded span IDs are alive while they are copied into strings, so both are reserved before the copy.
func TestQualificationReservesTheSpanIDStringsBeforeCopying(t *testing.T) {
	const rows, idBytes = 256, 64 << 10
	const payload = rows * idBytes
	open := qualificationView(t, func(at time.Time) *partWrapper {
		data := &traces{}
		for row := range rows {
			data.traceIDs = append(data.traceIDs, "big")
			data.timestamps = append(data.timestamps, at.UnixNano())
			data.spanIDs = append(data.spanIDs, fmt.Sprintf("%04d", row)+strings.Repeat("x", idBytes-4))
			data.spans = append(data.spans, []byte("x"))
			data.tags = append(data.tags, nil)
		}
		return viewOf(data)
	})
	lease := &repro35Lease{countingLease: countingLease{limit: 1 << 28}}
	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := open(ctx)
	defer release()
	decodes := countDecodes(t, func() {
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		lease.start, lease.watching = stats.TotalAlloc, true
	})
	_, found, err := qualification(t, source, []string{"missing"}, nil)(ctx)
	lease.watching = false
	require.NoError(t, err)
	require.False(t, found)
	require.Equal(t, 1, *decodes)
	require.LessOrEqual(t, lease.excess, int64(payload/4), "span IDs were allocated before they were reserved")
}
