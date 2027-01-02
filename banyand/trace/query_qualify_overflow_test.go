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
	"math"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// Damaged sizes whose sum overflows must not pass for a small reservation.
func TestQualificationRejectsASpanSizeThatOverflows(t *testing.T) {
	open := qualificationView(t, func(at time.Time) *partWrapper {
		return malformedPrimary(t, at, func(entry []byte) []byte {
			var bm blockMetadata
			_, err := bm.unmarshal(entry, nil)
			require.NoError(t, err)
			bm.count = 1 << 20
			// With the 80 bytes a row is estimated at, the sum wraps around to 1.
			bm.spans.size = math.MaxUint64 - 80*bm.count + 2
			return bm.marshal(nil)
		})
	})
	lease := &countingLease{limit: 1 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := open(ctx)
	defer release()
	next := qualification(t, source, []string{"missing"}, nil)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, found, err := next(ctx)
	runtime.ReadMemStats(&after)
	require.Error(t, err)
	require.False(t, found)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(8<<20), "the row arrays were allocated for a lease of 1 MiB")
}
