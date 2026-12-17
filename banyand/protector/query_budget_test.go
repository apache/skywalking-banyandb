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

package protector

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	querypkg "github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	"github.com/apache/skywalking-banyandb/pkg/run"
)

type budgetProtector struct {
	limit uint64
	avail int64
}

func (p *budgetProtector) AvailableBytes() int64                       { return p.avail }
func (p *budgetProtector) GetLimit() uint64                            { return p.limit }
func (*budgetProtector) AcquireResource(context.Context, uint64) error { return nil }
func (*budgetProtector) ShouldCache(int64) bool                        { return false }
func (*budgetProtector) State() State                                  { return StateLow }
func (*budgetProtector) Name() string                                  { return "test" }
func (*budgetProtector) FlagSet() *run.FlagSet                         { return run.NewFlagSet("test") }
func (*budgetProtector) Validate() error                               { return nil }
func (*budgetProtector) PreRun(context.Context) error                  { return nil }
func (*budgetProtector) Serve() run.StopNotify                         { return make(chan struct{}) }
func (*budgetProtector) GracefulStop()                                 {}

func TestQueryBudgetReserveRelease(t *testing.T) {
	b := NewQueryBudget(&budgetProtector{limit: 1024, avail: 1024})
	if b.Limit() != 256 || b.MaxQuery() != 32 {
		t.Fatalf("unexpected policy: pool=%d max=%d", b.Limit(), b.MaxQuery())
	}
	releases := make([]func(), 0, 8)
	release, err := b.Reserve(context.Background(), 32)
	if err != nil {
		t.Fatal(err)
	}
	releases = append(releases, release)
	for i := 0; i < 7; i++ {
		nextRelease, reserveErr := b.Reserve(context.Background(), 32)
		if reserveErr != nil {
			t.Fatal(reserveErr)
		}
		releases = append(releases, nextRelease)
	}
	if _, err = b.Reserve(context.Background(), 1); !errors.Is(err, ErrQueryResourceExhausted) {
		t.Fatalf("want exhaustion, got %v", err)
	}
	for _, reservedRelease := range releases {
		reservedRelease()
	}
	if b.Reserved() != 0 {
		t.Fatalf("reservation leaked: %d", b.Reserved())
	}
}

func TestQueryBudgetConcurrentReservations(t *testing.T) {
	b := NewQueryBudget(&budgetProtector{limit: 1 << 20, avail: 1 << 20})
	var wg sync.WaitGroup
	for i := 0; i < 128; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			innerRelease, reserveErr := b.Reserve(context.Background(), 1024)
			if reserveErr == nil {
				innerRelease()
			}
		}()
	}
	wg.Wait()
	if b.Reserved() != 0 {
		t.Fatalf("reservation leaked: %d", b.Reserved())
	}
}

func TestQueryBudgetFallbackIsFinite(t *testing.T) {
	b := NewQueryBudget(&Nop{})
	if b.Limit() == 0 || b.MaxQuery() == 0 {
		t.Fatal("disabled protector must retain finite limits")
	}
	release, err := b.Admit(context.Background(), 100, 0, 20)
	if err != nil {
		t.Fatalf("default-sized query should fit finite fallback: %v", err)
	}
	release()
}

func TestQueryBudgetFallbackPoolAdmitsLargeRequestedWindow(t *testing.T) {
	for _, window := range []uint32{1793, 10000, 100000} {
		b := NewQueryBudget(&Nop{})
		ctx, release, err := b.AdmitContext(context.Background(), window, 0, 20)
		if err != nil {
			t.Fatalf("limit %d must be admitted without an estimated-window check: %v", window, err)
		}
		if _, ok := querypkg.BudgetLeaseFromContext(ctx); !ok {
			t.Fatalf("limit %d: missing lease", window)
		}
		release()
		if b.Reserved() != 0 {
			t.Fatalf("limit %d: reservation leak %d", window, b.Reserved())
		}
	}
	b := NewQueryBudget(&Nop{})
	release, err := b.Admit(context.Background(), 5000, 5000, 20)
	if err != nil {
		t.Fatalf("limit+offset 10000 must be admitted: %v", err)
	}
	release()
}

func TestQueryBudgetAdmitRejectsWindowAboveAbsoluteCeiling(t *testing.T) {
	b := NewQueryBudget(&Nop{})
	if _, err := b.Admit(context.Background(), 100001, 0, 20); !errors.Is(err, ErrQueryTooLarge) {
		t.Fatalf("want ErrQueryTooLarge, got %v", err)
	}
	if _, err := b.Admit(context.Background(), 50000, 50001, 20); !errors.Is(err, ErrQueryTooLarge) {
		t.Fatalf("want ErrQueryTooLarge for limit+offset, got %v", err)
	}
}

func TestQueryBudgetAdmitRejectsWhenPoolExhausted(t *testing.T) {
	b := NewQueryBudget(&Nop{})
	var releases []func()
	defer func() {
		for _, release := range releases {
			release()
		}
	}()
	for i := 0; i < 8; i++ {
		release, err := b.Admit(context.Background(), 10000, 0, 20)
		if err != nil {
			t.Fatalf("admission %d within the pool failed: %v", i, err)
		}
		releases = append(releases, release)
	}
	if _, err := b.Admit(context.Background(), 20, 0, 20); !errors.Is(err, ErrQueryResourceExhausted) {
		t.Fatalf("want ErrQueryResourceExhausted once the pool is reserved, got %v", err)
	}
}

func TestMeasureAdmissionDoesNotPreassignEightHardSlots(t *testing.T) {
	budget := NewQueryBudget(nil)
	var releases []func()
	defer func() {
		for _, release := range releases {
			release()
		}
	}()
	for i := 0; i < 32; i++ {
		_, release, err := budget.AdmitMeasureContext(t.Context())
		if err != nil {
			t.Fatalf("small measure admission %d: %v", i+1, err)
		}
		releases = append(releases, release)
	}
}

func TestMeasureAdmissionIncrementalChargesRemainBoundedAndMonotonic(t *testing.T) {
	budget := NewQueryBudget(nil)
	ctx, release, err := budget.AdmitMeasureContext(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	lease, ok := querypkg.BudgetLeaseFromContext(ctx)
	if !ok {
		t.Fatal("missing lease")
	}
	if budget.Reserved() != queryFixedOverhead || lease.Limit() != budget.MaxQuery() {
		t.Fatalf("initial commitment=%d hard limit=%d", budget.Reserved(), lease.Limit())
	}
	growth := lease.Limit() - lease.Used()
	if err = lease.Charge(growth); err != nil {
		t.Fatal(err)
	}
	if budget.Reserved() != lease.Limit() {
		t.Fatal("growth must commit shared pool bytes")
	}
	if err = lease.Charge(1); !errors.Is(err, ErrQueryResourceExhausted) {
		t.Fatalf("hard limit: %v", err)
	}
	if lease.Used() != lease.Limit() || budget.Reserved() != lease.Limit() {
		t.Fatal("failed growth changed accounting")
	}
	nested, nestedRelease, err := budget.AdmitMeasureContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if nestedLease, _ := querypkg.BudgetLeaseFromContext(nested); nestedLease != lease {
		t.Fatal("nested query replaced lease")
	}
	release()
	if budget.Reserved() != lease.Limit() {
		t.Fatal("nested owner must retain all spent charges")
	}
	nestedRelease()
	if budget.Reserved() != 0 {
		t.Fatal("last owner must release pool commitment")
	}
	if err = lease.Charge(1); !errors.Is(err, ErrQueryResourceExhausted) {
		t.Fatalf("released lease: %v", err)
	}
}

func TestMeasureAdmissionIncrementalPoolPressureRollsBackCharge(t *testing.T) {
	budget := NewQueryBudget(nil)
	var releases []func()
	defer func() {
		for _, release := range releases {
			release()
		}
	}()
	var last querypkg.BudgetLease
	for i := 0; i < 64; i++ {
		ctx, release, err := budget.AdmitMeasureContext(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		releases = append(releases, release)
		last, _ = querypkg.BudgetLeaseFromContext(ctx)
	}
	if err := last.Charge(1); !errors.Is(err, ErrQueryResourceExhausted) {
		t.Fatalf("pool must reject growth: %v", err)
	}
	if last.Used() != queryFixedOverhead || budget.Reserved() != budget.Limit() {
		t.Fatal("failed pool growth spent bytes")
	}
	if _, _, err := budget.AdmitMeasureContext(t.Context()); !errors.Is(err, ErrQueryResourceExhausted) {
		t.Fatalf("pool must reject admission: %v", err)
	}
}

func TestMeasureAdmissionTransportAndCancellationOwnCommitments(t *testing.T) {
	budget := NewQueryBudget(nil)
	ctx, transport := querypkg.NewTransportScope(t.Context())
	defer transport.Close()
	admitted, release, err := budget.AdmitMeasureContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	lease, _ := querypkg.BudgetLeaseFromContext(admitted)
	if err = lease.Charge(1024); err != nil {
		t.Fatal(err)
	}
	release()
	if budget.Reserved() != queryFixedOverhead+1024 {
		t.Fatal("transport lost its charged commitment")
	}
	transport.Close()
	if budget.Reserved() != 0 {
		t.Fatal("transport commitment leaked")
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err = budget.AdmitMeasureContext(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled admission: %v", err)
	}
	if budget.Reserved() != 0 {
		t.Fatal("canceled admission committed bytes")
	}
}

func TestMeasureAdmissionConcurrentGrowthAndRelease(t *testing.T) {
	budget := NewQueryBudget(nil)
	var workers sync.WaitGroup
	for i := 0; i < 128; i++ {
		workers.Go(func() {
			ctx, release, err := budget.AdmitMeasureContext(t.Context())
			if errors.Is(err, ErrQueryResourceExhausted) {
				return
			}
			if err != nil {
				t.Error(err)
				return
			}
			lease, _ := querypkg.BudgetLeaseFromContext(ctx)
			var owners sync.WaitGroup
			owners.Go(func() {
				chargeErr := lease.Charge(1024)
				if chargeErr != nil && !errors.Is(chargeErr, ErrQueryResourceExhausted) {
					t.Error(chargeErr)
				}
			})
			owners.Go(release)
			owners.Wait()
			release()
		})
	}
	workers.Wait()
	if budget.Reserved() != 0 {
		t.Fatalf("concurrent commitment leaked: %d", budget.Reserved())
	}
}

type measureRefreshingProtector struct {
	budgetProtector
	refreshes int
}

func (p *measureRefreshingProtector) RefreshUsage() { p.refreshes++ }

func TestMeasureAdmissionSamplesOnceAndGrowthChecksReportedPressure(t *testing.T) {
	memory := &measureRefreshingProtector{budgetProtector: budgetProtector{limit: 256 << 20, avail: 256 << 20}}
	budget := NewQueryBudget(memory)
	ctx, release, err := budget.AdmitMeasureContext(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	lease, _ := querypkg.BudgetLeaseFromContext(ctx)
	for i := 0; i < 10; i++ {
		if err = lease.Charge(1024); err != nil {
			t.Fatal(err)
		}
	}
	if memory.refreshes != 1 {
		t.Fatalf("growth sampled runtime usage: refreshes=%d", memory.refreshes)
	}
	before := lease.Used()
	memory.avail = 0
	if err = lease.Charge(0); err != nil {
		t.Fatalf("zero charge under pressure: %v", err)
	}
	if err = lease.Charge(1); !errors.Is(err, ErrQueryResourceExhausted) {
		t.Fatalf("reported pressure must reject growth: %v", err)
	}
	if lease.Used() != before || budget.Reserved() != before || memory.refreshes != 1 {
		t.Fatal("rejected growth spent bytes or sampled runtime usage")
	}
	memory.avail = 256 << 20
	_, legacyRelease, err := budget.AdmitScanContext(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer legacyRelease()
	if memory.refreshes != 2 {
		t.Fatal("legacy admission must retain fresh sampling")
	}
}

func TestQueryReservationRefund(t *testing.T) {
	b := NewQueryBudget(&budgetProtector{limit: 64 << 20, avail: 64 << 20})
	ctx, release, err := b.AdmitMeasureContext(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	lease, ok := querypkg.BudgetLeaseFromContext(ctx)
	if !ok {
		t.Fatal("no lease")
	}
	base := lease.Used()
	baseReserved := b.Reserved()
	if err = querypkg.Charge(ctx, 1000); err != nil {
		t.Fatal(err)
	}
	if lease.Used() != base+1000 || b.Reserved() != baseReserved+1000 {
		t.Fatalf("charge: used=%d reserved=%d", lease.Used(), b.Reserved())
	}
	querypkg.Refund(ctx, 400)
	if lease.Used() != base+600 || b.Reserved() != baseReserved+600 {
		t.Fatalf("refund: used=%d reserved=%d", lease.Used(), b.Reserved())
	}
	// A refunded allowance is chargeable again, and over-refunding clamps at zero.
	if err = querypkg.Charge(ctx, 400); err != nil {
		t.Fatal(err)
	}
	querypkg.Refund(ctx, 1<<40)
	if lease.Used() != 0 || b.Reserved() != 0 {
		t.Fatalf("over-refund: used=%d reserved=%d", lease.Used(), b.Reserved())
	}
}

func TestQueryReservationRefundKeepsResultCounterAndIsConcurrent(t *testing.T) {
	b := NewQueryBudget(&budgetProtector{limit: 64 << 20, avail: 64 << 20})
	ctx, release, err := b.AdmitContext(context.Background(), 10, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	reservation := mustReservation(ctx, t)
	if err = querypkg.ChargeResult(ctx, 100); err != nil {
		t.Fatal(err)
	}
	results := reservation.results
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if chargeErr := querypkg.Charge(ctx, 10); chargeErr == nil {
					querypkg.Refund(ctx, 10)
				}
			}
		}()
	}
	wg.Wait()
	if reservation.results != results {
		t.Fatalf("refund changed the result counter: %d -> %d", results, reservation.results)
	}
	if reservation.Used() < 100 || reservation.Used() > 100+queryFixedOverhead {
		t.Fatalf("unexpected used after balanced charge/refund: %d", reservation.Used())
	}
}

func mustReservation(ctx context.Context, t *testing.T) *QueryReservation {
	t.Helper()
	lease, ok := querypkg.BudgetLeaseFromContext(ctx)
	if !ok {
		t.Fatal("no lease")
	}
	reservation, ok := lease.(*QueryReservation)
	if !ok {
		t.Fatalf("unexpected lease type %T", lease)
	}
	return reservation
}

func TestQueryFailureCarriesResourceExhaustedStatus(t *testing.T) {
	exhausted := QueryFailure(fmt.Errorf("scan: %w", ErrQueryResourceExhausted), "execute %s: %v", "plan", ErrQueryResourceExhausted)
	if exhausted.Status() != modelv1.Status_STATUS_RESOURCE_EXHAUSTED {
		t.Fatalf("status %v", exhausted.Status())
	}
	for _, limit := range []error{vectorized.ErrMemoryBudgetExceeded, native.ErrQueryLimit} {
		if got := QueryFailure(fmt.Errorf("scan: %w", limit), "execute plan: %v", limit).Status(); got != modelv1.Status_STATUS_RESOURCE_EXHAUSTED {
			t.Fatalf("%v: status %v, want RESOURCE_EXHAUSTED", limit, got)
		}
	}
	failure := QueryFailure(errors.New("boom"), "execute %s: %v", "plan", "boom")
	if failure.Status() != modelv1.Status_STATUS_INTERNAL_ERROR {
		t.Fatalf("an ordinary failure must stay an internal error, got %v", failure.Status())
	}
	if want := "code: STATUS_INTERNAL_ERROR, msg: execute plan: boom"; failure.Error() != want {
		t.Fatalf("message: %q, want %q", failure.Error(), want)
	}
}

func TestExhaustionNamesTheAllowanceThatRanOut(t *testing.T) {
	b := NewQueryBudget(&Nop{})
	_, release, err := b.AdmitMeasureContext(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	reservation := &QueryReservation{owner: b, assigned: 1 << 20, refs: 1, incremental: true}
	if chargeErr := reservation.Charge(600 << 10); chargeErr != nil {
		t.Fatal(chargeErr)
	}
	chargeErr := reservation.Charge(600 << 10)
	if !errors.Is(chargeErr, ErrQueryResourceExhausted) {
		t.Fatalf("want ErrQueryResourceExhausted, got %v", chargeErr)
	}
	exhausted, ok := ExhaustionReason(chargeErr)
	if !ok || exhausted.Reason != ReasonPerQueryLimit || exhausted.Limit != 1<<20 || exhausted.Used != 600<<10 || exhausted.Requested != 600<<10 {
		t.Fatalf("want a per-query limit failure with its figures, got %+v", exhausted)
	}
	if reservation.Peak() != 600<<10 {
		t.Fatalf("peak = %d, want %d", reservation.Peak(), 600<<10)
	}
	reservation.Refund(600 << 10)
	if chargeErr = reservation.Charge(100 << 10); chargeErr != nil || reservation.Peak() != 600<<10 {
		t.Fatalf("peak must keep the high-water mark after a refund; err %v, peak %d", chargeErr, reservation.Peak())
	}
	pool := b.poolLimit()
	_, poolErr := b.Reserve(context.Background(), b.MaxQuery())
	if poolErr != nil {
		t.Fatal(poolErr)
	}
	for b.Reserved()+b.MaxQuery() <= pool {
		if _, err = b.Reserve(context.Background(), b.MaxQuery()); err != nil {
			t.Fatal(err)
		}
	}
	_, err = b.Reserve(context.Background(), b.MaxQuery())
	if exhausted, ok = ExhaustionReason(err); !ok || exhausted.Reason != ReasonSharedPool {
		t.Fatalf("want a shared pool failure, got %v", err)
	}
}

func TestExhaustedErrorNamesTheUnitOfItsFigures(t *testing.T) {
	for _, tt := range []struct {
		err  *ExhaustedError
		want string
	}{
		{
			err:  &ExhaustedError{Reason: ReasonPerQueryLimit, Limit: 1 << 20, Used: 600 << 10, Requested: 600 << 10},
			want: "query memory pool exhausted: per_query_limit (limit 1048576 bytes, used 614400, requested 614400)",
		},
		{
			err:  &ExhaustedError{Reason: ReasonResultWindow, Limit: queryAbsoluteWindow, Used: queryAbsoluteWindow, Requested: 1},
			want: "query memory pool exhausted: result_window (limit 100000 results, used 100000, requested 1)",
		},
		{
			err:  &ExhaustedError{Reason: ReasonReleased, Requested: 4096},
			want: "query memory pool exhausted: released (requested 4096 bytes)",
		},
	} {
		if got := tt.err.Error(); got != tt.want {
			t.Errorf("%s: got %q, want %q", tt.err.Reason, got, tt.want)
		}
	}
}

// A stream of any length is admitted at the fixed overhead and holds only what is in flight.
func TestStreamAdmissionFollowsWhatIsInFlight(t *testing.T) {
	b := NewQueryBudget(&budgetProtector{limit: 64 << 20, avail: 64 << 20})
	ctx, release, err := b.AdmitStreamContext(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	base := b.Reserved()
	for range 1000 {
		if err = querypkg.Charge(ctx, 1<<20); err != nil {
			t.Fatal(err)
		}
		querypkg.Refund(ctx, 1<<20)
	}
	if b.Reserved() != base {
		t.Fatalf("reserved %d after the stream, want %d", b.Reserved(), base)
	}
	release()
	if b.Reserved() != 0 {
		t.Fatalf("reserved %d after release", b.Reserved())
	}
}

// A query may count on its part of the memory that is left now. It shrinks with the pressure and with every other query, and
// comes back.
func TestQueryReservationHeadroom(t *testing.T) {
	memory := &budgetProtector{limit: 4000, avail: 4000}
	budget := NewQueryBudget(memory)
	for name, admit := range map[string]func(context.Context) (context.Context, func(), error){
		"fixed": budget.AdmitScanContext, "incremental": budget.AdmitStreamContext,
	} {
		budget.reserved.Store(0)
		memory.limit, memory.avail = 400<<20, 400<<20
		ctx, release, err := admit(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		headroom := func() uint64 {
			lease, _ := querypkg.BudgetLeaseFromContext(ctx)
			return lease.(*QueryReservation).Headroom()
		}
		alone := headroom()
		if alone < 98<<20 || alone > 100<<20 {
			t.Fatalf("%s: one query may count on the pool of 100 MiB, got %d", name, alone)
		}
		_, releaseOther, err := admit(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if got := headroom(); got > alone/2 {
			t.Fatalf("%s: two queries share %d bytes, each got %d", name, alone, got)
		}
		releaseOther()
		if got := headroom(); got != alone {
			t.Fatalf("%s: got %d after the other query, want %d", name, got, alone)
		}
		memory.avail = 50 << 20
		if got := headroom(); got != 10<<20 {
			t.Fatalf("%s: 50 MiB less the reserve of 40 MiB leave 10 MiB, got %d", name, got)
		}
		memory.avail = 0
		if got := headroom(); got != 0 {
			t.Fatalf("%s: got %d without memory", name, got)
		}
		memory.avail = 400 << 20
		if got := headroom(); got != alone {
			t.Fatalf("%s: got %d after the pressure, want %d", name, got, alone)
		}
		release()
	}
	if budget.active.Load() != 0 {
		t.Fatal("a released query still counts")
	}
}
