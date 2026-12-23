// Licensed to the Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with this work for additional
// information regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file except
// in compliance with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed
// under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
// CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package query

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

type batchLease struct {
	limit uint64
	used  uint64
}

func (l *batchLease) Charge(n uint64) error {
	if l.used+n > l.limit {
		return errors.New("over the limit")
	}
	l.used += n
	return nil
}
func (l *batchLease) Refund(n uint64) { l.used -= n }
func (l *batchLease) Limit() uint64   { return l.limit }
func (l *batchLease) Used() uint64    { return l.used }
func (l *batchLease) Owner() any      { return l }

type nodeBatchLease struct {
	*batchLease
	headroom uint64
}

func (l *nodeBatchLease) Headroom() uint64 { return l.headroom }

func TestBatchBytes(t *testing.T) {
	require.EqualValues(t, 1000, BatchBytes(context.Background(), 1000), "without a lease the bound applies")
	lease := &nodeBatchLease{batchLease: &batchLease{limit: 1 << 20}, headroom: 1 << 20}
	ctx := WithBudgetLease(context.Background(), lease)
	require.EqualValues(t, 1000, BatchBytes(ctx, 1000))
	require.EqualValues(t, 1<<18, BatchBytes(ctx, math.MaxUint64))
	lease.used = 1<<20 - 400
	require.EqualValues(t, 100, BatchBytes(ctx, 1000), "a quarter of what the query may still take")
	lease.used, lease.headroom = 0, 200
	require.EqualValues(t, 50, BatchBytes(ctx, 1000), "a quarter of what the node has left for it")
	lease.headroom = 0
	require.EqualValues(t, 1, BatchBytes(ctx, 1000))
	lease.headroom, lease.used = 1<<20, 2<<20
	require.EqualValues(t, 1, BatchBytes(ctx, 1000))
}

// However many batches a query takes, they fit its lease together.
func TestBatchesFitTheLease(t *testing.T) {
	lease := &batchLease{limit: 1 << 20}
	ctx := WithBudgetLease(context.Background(), lease)
	for range 100 {
		size := BatchBytes(ctx, math.MaxUint64)
		if lease.used == lease.limit {
			break
		}
		require.NoError(t, Charge(ctx, size))
	}
	require.LessOrEqual(t, lease.used, lease.limit)
}

func TestReceiveChunkBytes(t *testing.T) {
	require.EqualValues(t, 2<<20, ReceiveChunkBytes(context.Background(), 2<<20, 3))
	lease := &batchLease{limit: 1 << 30}
	ctx := WithBudgetLease(context.Background(), lease)
	require.EqualValues(t, 2<<20, ReceiveChunkBytes(ctx, 2<<20, 3))
	require.Zero(t, ReceiveChunkBytes(ctx, 0, 3), "zero leaves the size to the node")
	lease.limit = 16 << 20
	require.EqualValues(t, 512<<10, ReceiveChunkBytes(ctx, 2<<20, 2))
	require.EqualValues(t, 256<<10, ReceiveChunkBytes(ctx, 2<<20, 4))
	lease.limit = 1 << 10
	require.EqualValues(t, minReceiveBytes, ReceiveChunkBytes(ctx, 2<<20, 4))
	require.EqualValues(t, 100, ReceiveChunkBytes(ctx, 100, 4), "a requester that wants less gets less")
}

func TestMayReceiveAhead(t *testing.T) {
	require.True(t, MayReceiveAhead(context.Background(), 1<<40))
	lease := &nodeBatchLease{batchLease: &batchLease{limit: 1000, used: 300}, headroom: 1000}
	ctx := WithBudgetLease(context.Background(), lease)
	require.True(t, MayReceiveAhead(ctx, 200))
	require.False(t, MayReceiveAhead(ctx, 201), "half of the lease")
	lease.headroom = 400
	require.True(t, MayReceiveAhead(ctx, 100))
	require.False(t, MayReceiveAhead(ctx, 101), "a quarter of what the node has left")
}

func TestChargeAvailableLeavesAShare(t *testing.T) {
	require.Zero(t, ChargeAvailable(context.Background(), 100))
	lease := &batchLease{limit: 1000, used: 200}
	ctx := WithBudgetLease(context.Background(), lease)
	require.EqualValues(t, 100, ChargeAvailable(ctx, 100))
	require.EqualValues(t, 525, ChargeAvailable(ctx, 10000))
	require.EqualValues(t, 825, lease.used)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.Zero(t, ChargeAvailable(canceled, 10))
}
