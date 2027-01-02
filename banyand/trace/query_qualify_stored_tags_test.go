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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// A damaged entry that stores far more tags than its part has is not materialized beyond what the lease holds.
func TestQualificationBoundsTheStoredTagsOfABlockEntry(t *testing.T) {
	open := qualificationView(t, func(at time.Time) *partWrapper {
		return malformedPrimary(t, at, func(entry []byte) []byte {
			var bm blockMetadata
			_, err := bm.unmarshal(entry, nil)
			require.NoError(t, err)
			for i := range 400_000 {
				bm.tags[fmt.Sprintf("x%06d", i)] = &dataBlock{}
			}
			return bm.marshal(nil)
		})
	})
	lease := &countingLease{limit: 16 << 20}
	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := open(ctx)
	defer release()
	next := qualification(t, source, nil, []string{"strTag"})
	// The index is read before the measurement starts.
	_, err := source.peek(ctx, 1)
	require.NoError(t, err)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, _, pullErr := next(ctx)
	runtime.ReadMemStats(&after)
	t.Logf("the pull ended with %v", pullErr)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, lease.limit, "more metadata was materialized than the lease holds")
}
