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

package query_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

func admittedLease(t *testing.T) (context.Context, query.BudgetLease) {
	t.Helper()
	ctx, release, err := protector.NewQueryBudget(&protector.Nop{}).AdmitStreamContext(t.Context())
	require.NoError(t, err)
	t.Cleanup(release)
	lease, ok := query.BudgetLeaseFromContext(ctx)
	require.True(t, ok)
	return ctx, lease
}

func TestHeldChargeMovesWithItsData(t *testing.T) {
	ctx, lease := admittedLease(t)
	base := lease.Used()
	require.NoError(t, query.Charge(ctx, 100))
	producer := query.HoldCharge(ctx, 100)
	consumer := producer.Move()
	producer.Release()
	require.Equal(t, base+100, lease.Used(), "the producer no longer owns the charge")

	require.NoError(t, consumer.Draw(ctx, 60))
	require.Equal(t, base+100, lease.Used(), "the held bytes pay for the draw")
	require.NoError(t, consumer.Draw(ctx, 60))
	require.Equal(t, base+120, lease.Used(), "only the missing bytes are charged")
	consumer.Release()
	consumer.Release()
	require.Equal(t, base+120, lease.Used(), "the drawn bytes belong to the caller")
	query.Refund(ctx, 120)
	require.Equal(t, base, lease.Used())
}

func TestHeldChargeJoin(t *testing.T) {
	ctx, lease := admittedLease(t)
	base := lease.Used()
	require.NoError(t, query.Charge(ctx, 100))
	first, second := query.HoldCharge(ctx, 60), query.HoldCharge(ctx, 40)
	var none *query.HeldCharge
	joined := none.Join(first).Join(second).Join(none)
	first.Release()
	second.Release()
	require.Equal(t, base+100, lease.Used(), "the joined charge owns both parts")
	joined.Release()
	require.Equal(t, base, lease.Used())
}

func TestHeldChargeFailedDrawChangesNothing(t *testing.T) {
	ctx, lease := admittedLease(t)
	base := lease.Used()
	require.NoError(t, query.Charge(ctx, 100))
	held := query.HoldCharge(ctx, 100)
	require.ErrorIs(t, held.Draw(ctx, lease.Limit()+1), protector.ErrQueryResourceExhausted)
	require.Equal(t, base+100, lease.Used())
	held.Release()
	require.Equal(t, base, lease.Used())
}

func TestHeldChargeDoesNotPayForAnotherLease(t *testing.T) {
	ctx, lease := admittedLease(t)
	otherCtx, other := admittedLease(t)
	base, otherBase := lease.Used(), other.Used()
	require.NoError(t, query.Charge(ctx, 100))
	held := query.HoldCharge(ctx, 100)
	require.NoError(t, held.Draw(otherCtx, 40))
	require.Equal(t, otherBase+40, other.Used())
	held.Release()
	require.Equal(t, base, lease.Used())
}

func TestHeldChargeOutsideAdmittedQuery(t *testing.T) {
	held := query.HoldCharge(t.Context(), 100)
	require.Nil(t, held)
	require.Nil(t, held.Move())
	require.NoError(t, held.Draw(t.Context(), 10))
	held.Release()
}
