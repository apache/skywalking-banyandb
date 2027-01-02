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

	"github.com/apache/skywalking-banyandb/pkg/encoding"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

// A block entry that ends after its timestamps is damaged, so nothing qualifies by it.
func TestQualificationRejectsATruncatedBlockEntry(t *testing.T) {
	open := qualificationView(t, func(at time.Time) *partWrapper {
		return malformedPrimary(t, at, func(entry []byte) []byte {
			rest, _, err := encoding.DecodeBytes(entry)
			require.NoError(t, err)
			// The uncompressed span size, the count and the timestamp bounds marker.
			for range 3 {
				rest, _ = encoding.BytesToVarUint64(rest)
			}
			for range 2 {
				rest, _, err = encoding.BytesToVarInt64(rest)
				require.NoError(t, err)
			}
			return entry[:len(entry)-len(rest)]
		})
	})
	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := open(ctx)
	defer release()
	_, found, err := qualification(t, source, nil, []string{"strTag"})(ctx)
	require.Error(t, err)
	require.False(t, found)
}
