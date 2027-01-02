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

// A block entry that counts no row stores no span, so it does not make its trace qualify.
func TestQualificationIgnoresABlockWithoutRows(t *testing.T) {
	open := qualificationView(t, func(at time.Time) *partWrapper {
		return malformedPrimary(t, at, func(entry []byte) []byte {
			rest, _, err := encoding.DecodeBytes(entry)
			require.NoError(t, err)
			rest, _ = encoding.BytesToVarUint64(rest) // uncompressedSpanSizeBytes
			require.Equal(t, byte(1), rest[0], "the entry counts one row")
			rest[0] = 0
			return entry
		})
	})
	lease := &countingLease{limit: 1 << 30}
	ctx := query.WithBudgetLease(context.Background(), lease)
	source, release := open(ctx)
	defer release()
	_, found, err := qualification(t, source, nil, []string{"strTag"})(ctx)
	t.Logf("the pull ended with %v", err)
	require.False(t, found, "a trace with no stored span qualified")
}
