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

//go:build querymetrics

package protector

import (
	"context"
	"testing"

	"github.com/apache/skywalking-banyandb/pkg/query"
)

func TestQueryBudgetCompletedPeak(t *testing.T) {
	budget := NewQueryBudget(&budgetProtector{limit: 64 << 20, avail: 64 << 20})
	ctx, release, err := budget.AdmitContext(context.Background(), 20, 0, 20)
	if err != nil {
		t.Fatal(err)
	}
	lease, ok := query.BudgetLeaseFromContext(ctx)
	if !ok {
		t.Fatal("missing query lease")
	}
	if err = lease.Charge(4096); err != nil {
		t.Fatal(err)
	}
	peak := lease.Used()
	lease.Refund(4096)
	_, releaseChild, err := budget.AdmitContext(ctx, 20, 0, 20)
	if err != nil {
		t.Fatal(err)
	}
	release()
	if budget.PeakForTest() != 0 || budget.ActiveForTest() != 1 {
		t.Fatal("recorded a query before its last owner released")
	}
	releaseChild()
	if budget.PeakForTest() != peak || budget.ActiveForTest() != 0 || budget.Reserved() != 0 {
		t.Fatalf("unexpected completed query state: peak=%d active=%d reserved=%d", budget.PeakForTest(), budget.ActiveForTest(), budget.Reserved())
	}
	_, releaseSmall, err := budget.AdmitContext(context.Background(), 1, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	releaseSmall()
	if budget.PeakForTest() != peak {
		t.Fatal("smaller query overwrote the largest completed peak")
	}
	budget.ResetPeakForTest()
	if budget.PeakForTest() != 0 {
		t.Fatal("reset retained the completed peak")
	}
}
