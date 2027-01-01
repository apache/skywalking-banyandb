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
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

// The charge of a trace includes the bytes of its ID, which are charged once.
func TestSeenTracesChargesRetainedIDBytes(t *testing.T) {
	short, long := "a", strings.Repeat("a", 4<<10)
	charge := func(id string) uint64 {
		lease := &countingLease{limit: 1 << 20}
		ctx := query.WithBudgetLease(context.Background(), lease)
		seen := newSeenTraces(false, true)
		added, err := seen.add(ctx, id)
		require.NoError(t, err)
		require.True(t, added)
		used := lease.Used()
		added, err = seen.add(ctx, strings.Clone(id))
		require.NoError(t, err)
		require.False(t, added)
		require.Equal(t, used, lease.Used(), "a repeat is free")
		seen.release(ctx)
		require.Zero(t, lease.Used())
		return used
	}
	shortCharge := charge(short)
	assert.Equal(t, uint64(len(long)-len(short)), charge(long)-shortCharge)

	lease := &countingLease{limit: shortCharge}
	ctx := query.WithBudgetLease(context.Background(), lease)
	seen := newSeenTraces(false, true)
	added, err := seen.add(ctx, long)
	require.ErrorContains(t, err, "over the limit")
	require.False(t, added)
	require.Empty(t, seen.traces)
	require.Zero(t, lease.Used())
	added, err = seen.add(ctx, short)
	require.NoError(t, err)
	require.True(t, added)
	seen.release(ctx)
	require.Zero(t, lease.Used())
}
