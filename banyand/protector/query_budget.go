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
	"math/bits"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shirou/gopsutil/v3/mem"

	"github.com/apache/skywalking-banyandb/api/common"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	querypkg "github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

const (
	queryPoolFraction           = 4
	queryMaxFraction            = 8
	queryHeadroomPercent        = 10
	queryFallbackPool    uint64 = 64 << 20
	// defaultAllowedPercent mirrors the default of the protector's --allowed-percent flag.
	defaultAllowedPercent = 75
)

var (
	// ErrQueryTooLarge indicates that a request exceeds the configured hard limit.
	ErrQueryTooLarge = errors.New("query memory request exceeds per-query limit")
	// ErrQueryResourceExhausted indicates exhaustion of a query allowance or the shared pool.
	ErrQueryResourceExhausted = errors.New("query memory pool exhausted")
)

// Admission does not estimate memory from the requested window: a limit says how
// many rows a caller will accept, not how many exist. Memory is bounded by the
// absolute window, capped preallocation and execution-time charges for data read.
const (
	queryFixedOverhead  uint64 = 1 << 20
	queryAbsoluteWindow uint64 = 100000
)

// QueryFailure builds the error response of a query. A query that ran out of its memory allowance carries
// STATUS_RESOURCE_EXHAUSTED, so the caller can tell it apart from an internal error and report
// RESOURCE_EXHAUSTED to the client. The message is formatted from format and args.
func QueryFailure(cause error, format string, args ...any) *common.Error {
	msg := fmt.Sprintf(format, args...)
	// The same limits the liaison's queryStatus reports as RESOURCE_EXHAUSTED.
	if errors.Is(cause, ErrQueryResourceExhausted) || errors.Is(cause, vectorized.ErrMemoryBudgetExceeded) || errors.Is(cause, native.ErrQueryLimit) {
		return common.NewErrorWithStatus(modelv1.Status_STATUS_RESOURCE_EXHAUSTED, msg)
	}
	return common.NewError("%s", msg)
}

// Reasons an allowance was exhausted, as carried by ExhaustedError.
const (
	// ReasonPerQueryLimit means the query's own assignment was used up.
	ReasonPerQueryLimit = "per_query_limit"
	// ReasonSharedPool means the finite pool shared by all queries had no room.
	ReasonSharedPool = "shared_pool"
	// ReasonNodeHeadroom means the protector's sampled available memory left no room.
	ReasonNodeHeadroom = "node_headroom"
	// ReasonResultWindow means the query retained the most results one query may.
	ReasonResultWindow = "result_window"
	// ReasonReleased means the reservation had already been released.
	ReasonReleased = "released"
)

// ExhaustedError says which allowance ran out and by how much. It matches
// ErrQueryResourceExhausted under errors.Is, so callers that test for exhaustion are unchanged.
// Limit, Used and Requested are bytes, except for ReasonResultWindow, where they count results;
// for ReasonReleased only Requested is set.
type ExhaustedError struct {
	Reason    string
	Limit     uint64
	Used      uint64
	Requested uint64
}

func (e *ExhaustedError) Error() string {
	switch e.Reason {
	case ReasonResultWindow:
		return fmt.Sprintf("%s: %s (limit %d results, used %d, requested %d)", ErrQueryResourceExhausted.Error(), e.Reason, e.Limit, e.Used, e.Requested)
	case ReasonReleased:
		return fmt.Sprintf("%s: %s (requested %d bytes)", ErrQueryResourceExhausted.Error(), e.Reason, e.Requested)
	default:
		return fmt.Sprintf("%s: %s (limit %d bytes, used %d, requested %d)", ErrQueryResourceExhausted.Error(), e.Reason, e.Limit, e.Used, e.Requested)
	}
}

// Unwrap reports ErrQueryResourceExhausted as the cause.
func (e *ExhaustedError) Unwrap() error { return ErrQueryResourceExhausted }

// ExhaustionReason returns the *ExhaustedError in err's chain, which names the allowance that ran out
// and its figures, or false when err carries none.
func ExhaustionReason(err error) (*ExhaustedError, bool) {
	var exhausted *ExhaustedError
	if errors.As(err, &exhausted) {
		return exhausted, true
	}
	return nil, false
}

// QueryBudget provides an atomic, finite reservation pool for one service.
// Reservations are estimates and must remain held until response materialization
// is complete. It intentionally does not modify Memory.AcquireResource semantics.
type QueryBudget struct {
	protector Memory
	queryBudgetMetrics
	reserved atomic.Uint64
	// active is the number of admitted queries that have not been released.
	active atomic.Int64
	// refreshed is when Headroom sampled the memory usage last, in nanoseconds.
	refreshed atomic.Int64
}

// QueryReservation tracks charged allocations and shared ownership of an admitted query.
type QueryReservation struct {
	owner       *QueryBudget
	assigned    uint64
	results     uint64
	used        atomic.Uint64
	peak        atomic.Uint64
	released    atomic.Bool
	mu          sync.Mutex
	refs        int32
	incremental bool
}

// Charge accounts bytes before allocation, rejecting charges beyond the assignment.
func (r *QueryReservation) Charge(bytes uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.chargeLocked(bytes)
}

// ChargeResult accounts one retained result and its bytes before allocation.
// Exhausting either allowance rejects the result without changing either counter.
func (r *QueryReservation) ChargeResult(bytes uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.results >= queryAbsoluteWindow {
		return &ExhaustedError{Reason: ReasonResultWindow, Limit: queryAbsoluteWindow, Used: r.results, Requested: 1}
	}
	if err := r.chargeLocked(bytes); err != nil {
		return err
	}
	r.results++
	return nil
}

func (r *QueryReservation) chargeLocked(bytes uint64) error {
	if r.released.Load() {
		return &ExhaustedError{Reason: ReasonReleased, Requested: bytes}
	}
	used := r.used.Load()
	if bytes > r.assigned-used {
		return &ExhaustedError{Reason: ReasonPerQueryLimit, Limit: r.assigned, Used: used, Requested: bytes}
	}
	if r.incremental && bytes > 0 {
		// Refresh at admission; growth uses the protector's sampled availability
		// and the atomic finite pool rather than sampling runtime on every charge.
		if err := r.owner.reserveBytes(bytes, used == 0); err != nil {
			return err
		}
	}
	r.used.Store(used + bytes)
	if used+bytes > r.peak.Load() {
		r.peak.Store(used + bytes)
	}
	return nil
}

// Refund returns bytes previously charged to the reservation, never taking its
// usage below zero. An incremental reservation also hands the bytes back to the
// shared pool. It does not affect the retained-result counter.
func (r *QueryReservation) Refund(bytes uint64) {
	if bytes == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.released.Load() {
		return
	}
	used := r.used.Load()
	if bytes > used {
		bytes = used
	}
	if bytes == 0 {
		return
	}
	r.used.Store(used - bytes)
	if r.incremental {
		r.owner.reserved.Add(^(bytes - 1))
	}
}

// Limit returns the reservation's assigned byte budget.
func (r *QueryReservation) Limit() uint64 { return r.assigned }

// Peak returns the most bytes the reservation has held at once.
func (r *QueryReservation) Peak() uint64 { return r.peak.Load() }

// Used returns the bytes currently charged to the reservation (charges minus refunds).
func (r *QueryReservation) Used() uint64 { return r.used.Load() }

// headroomRefresh is how old the sampled memory usage may be when a batch is sized.
const headroomRefresh = 10 * time.Millisecond

// Headroom returns the query's part of the memory that is left for queries now: that of the node, and for an incremental
// reservation that of the pool too. Every admitted query has an equal part, so they cannot all count on the same memory.
func (r *QueryReservation) Headroom() uint64 {
	b := r.owner
	now := time.Now().UnixNano()
	last := b.refreshed.Load()
	refresh := now-last >= int64(headroomRefresh) && b.refreshed.CompareAndSwap(last, now)
	left := b.availableSnapshot(refresh)
	if r.incremental {
		pool, reserved := b.poolLimit(), b.reserved.Load()
		if reserved >= pool {
			return 0
		}
		left = minUint64(left, pool-reserved)
	}
	return left / uint64(max(b.active.Load(), 1))
}

// Owner identifies the shared query pool owning this reservation.
func (r *QueryReservation) Owner() any { return r.owner }

func (r *QueryReservation) release() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.refs <= 0 {
		return
	}
	r.refs--
	if r.refs == 0 && r.released.CompareAndSwap(false, true) {
		r.owner.recordPeak(r)
		r.owner.active.Add(-1)
		reserved := r.assigned
		if r.incremental {
			reserved = r.used.Load()
		}
		if reserved > 0 {
			r.owner.reserved.Add(^(reserved - 1))
		}
	}
}

func (r *QueryReservation) retain() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.released.Load() || r.refs <= 0 {
		return false
	}
	r.refs++
	return true
}

var fallbackBudget struct {
	budget *QueryBudget
	sync.Once
}
var customBudgets sync.Map

type (
	queryBudgetProvider interface{ QueryBudget() *QueryBudget }
	usageRefresher      interface{ RefreshUsage() }
)

// QueryBudgetFor returns the process-wide budget associated with a protector.
// It avoids independent pools for the liaison's public services.
func QueryBudgetFor(pm Memory) *QueryBudget {
	if pm == nil {
		pm = &Nop{}
	}
	if provider, ok := pm.(queryBudgetProvider); ok {
		return provider.QueryBudget()
	}
	_, pointerNop := pm.(*Nop)
	_, valueNop := pm.(Nop)
	if !pointerNop && !valueNop && reflect.TypeOf(pm).Comparable() {
		budget := NewQueryBudget(pm)
		actual, _ := customBudgets.LoadOrStore(pm, budget)
		return actual.(*QueryBudget)
	}
	fallbackBudget.Do(func() { fallbackBudget.budget = NewQueryBudget(nil) })
	return fallbackBudget.budget
}

// NewQueryBudget derives a bounded query pool from the protector. A disabled or
// unavailable protector uses a finite fallback pool rather than becoming unlimited.
func NewQueryBudget(pm Memory) *QueryBudget {
	return &QueryBudget{protector: pm}
}

// Limit returns the finite pool size available to all admitted queries.
func (b *QueryBudget) Limit() uint64 { return b.poolLimit() }

// Reserved returns the current total of outstanding query reservations.
func (b *QueryBudget) Reserved() uint64 { return b.reserved.Load() }

// MaxQuery returns the hard per-query reservation limit.
func (b *QueryBudget) MaxQuery() uint64 { return b.poolLimit() / queryMaxFraction }

// Reserve atomically reserves bytes, returning a release function. It rejects
// oversized requests and pressure, and honors cancellation before admission.
func (b *QueryBudget) Reserve(ctx context.Context, bytes uint64) (func(), error) {
	if ctx == nil {
		return nil, errors.New("query reservation requires a context")
	}
	select {
	case <-ctx.Done():
		return nil, fmt.Errorf("query reservation canceled: %w", ctx.Err())
	default:
	}
	maxQuery := b.MaxQuery()
	if maxQuery == 0 {
		maxQuery = 1
	}
	if bytes > maxQuery {
		return nil, fmt.Errorf("requested %d bytes, maximum %d: %w", bytes, maxQuery, ErrQueryTooLarge)
	}
	if err := b.reserveBytes(bytes, true); err != nil {
		return nil, err
	}
	var released atomic.Bool
	return func() {
		if bytes > 0 && released.CompareAndSwap(false, true) {
			b.reserved.Add(^(bytes - 1))
		}
	}, nil
}

func (b *QueryBudget) reserveBytes(bytes uint64, refresh bool) error {
	for {
		pool := b.poolLimit()
		current := b.reserved.Load()
		if current > pool || bytes > pool-current {
			return &ExhaustedError{Reason: ReasonSharedPool, Limit: pool, Used: current, Requested: bytes}
		}
		available := b.availableSnapshot(refresh)
		if available < current || bytes > available-current {
			return &ExhaustedError{Reason: ReasonNodeHeadroom, Limit: available, Used: current, Requested: bytes}
		}
		if b.reserved.CompareAndSwap(current, current+bytes) {
			return nil
		}
	}
}

// AdmitStreamContext admits a query whose result is streamed. Only a fixed overhead is reserved. The pool commitment
// then follows the charges and refunds of what is in flight, up to the per-query limit.
func (b *QueryBudget) AdmitStreamContext(ctx context.Context) (context.Context, func(), error) {
	return b.AdmitMeasureContext(ctx)
}

// AdmitMeasureContext admits a measure scan with incremental shared-pool assignment.
// The hard per-query limit is unchanged; successful charges grow the pool commitment
// monotonically until the last query or transport owner releases it.
func (b *QueryBudget) AdmitMeasureContext(ctx context.Context) (context.Context, func(), error) {
	if ctx == nil {
		return nil, nil, errors.New("query admission requires a context")
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, fmt.Errorf("query admission canceled: %w", err)
	}
	if existing, ok := querypkg.BudgetLeaseFromContext(ctx); ok && existing.Owner() == b {
		reservation, reservationOK := existing.(*QueryReservation)
		if !reservationOK || !reservation.retain() {
			return nil, nil, ErrQueryResourceExhausted
		}
		return querypkg.WithBudgetLease(ctx, reservation), reservationReleaseForTransport(ctx, reservation), nil
	}
	reservation := &QueryReservation{owner: b, assigned: b.MaxQuery(), refs: 1, incremental: true}
	if chargeErr := reservation.Charge(queryFixedOverhead); chargeErr != nil {
		return nil, nil, chargeErr
	}
	b.active.Add(1)
	return querypkg.WithBudgetLease(ctx, reservation), reservationReleaseForTransport(ctx, reservation), nil
}

// Admit reserves the complete dynamic assignment for a query after deriving
// the assignment from current sampled memory and outstanding reservations.
func (b *QueryBudget) Admit(ctx context.Context, limit, offset, defaultLimit uint32) (func(), error) {
	_, release, err := b.AdmitContext(ctx, limit, offset, defaultLimit)
	return release, err
}

// AdmitScanContext admits an incremental scan without reserving from its requested limit.
// Callers must charge every retained result with query.ChargeResult before allocation.
func (b *QueryBudget) AdmitScanContext(ctx context.Context) (context.Context, func(), error) {
	return b.AdmitContext(ctx, 1, 0, 1)
}

// AdmitRequestContext admits a query window, treating MaxUint32 with zero offset as an unbounded scan.
func (b *QueryBudget) AdmitRequestContext(ctx context.Context, limit, offset, defaultLimit uint32) (context.Context, func(), error) {
	if limit == 0 {
		limit = defaultLimit
	}
	if querypkg.IsUnboundedLimit(limit, offset) {
		return b.AdmitScanContext(ctx)
	}
	return b.AdmitContext(ctx, limit, offset, defaultLimit)
}

// AdmitContext admits a query and attaches its chargeable reservation to ctx.
func (b *QueryBudget) AdmitContext(ctx context.Context, limit, offset, defaultLimit uint32) (context.Context, func(), error) {
	if ctx == nil {
		return nil, nil, errors.New("query admission requires a context")
	}
	if limit == 0 {
		limit = defaultLimit
	}
	window := uint64(limit) + uint64(offset)
	if window > uint64(^uint32(0)) || window > queryAbsoluteWindow {
		return nil, nil, ErrQueryTooLarge
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, fmt.Errorf("query admission canceled: %w", err)
	}
	if existing, ok := querypkg.BudgetLeaseFromContext(ctx); ok && existing.Owner() == b {
		reservation, reservationOk := existing.(*QueryReservation)
		if !reservationOk || reservation.released.Load() {
			return nil, nil, ErrQueryResourceExhausted
		}
		if !reservation.retain() {
			return nil, nil, ErrQueryResourceExhausted
		}
		return querypkg.WithBudgetLease(ctx, reservation), reservationReleaseForTransport(ctx, reservation), nil
	}
	pool := b.poolLimit()
	maxQuery := pool / queryMaxFraction
	if maxQuery == 0 {
		maxQuery = 1
	}
	for {
		select {
		case <-ctx.Done():
			return nil, nil, fmt.Errorf("query admission canceled: %w", ctx.Err())
		default:
		}
		current := b.reserved.Load()
		available := b.available()
		if current >= pool || current >= available {
			return nil, nil, ErrQueryResourceExhausted
		}
		assignment := minUint64(maxQuery, pool-current)
		assignment = minUint64(assignment, available-current)
		if assignment <= queryFixedOverhead {
			return nil, nil, ErrQueryResourceExhausted
		}
		if b.reserved.CompareAndSwap(current, current+assignment) {
			reservation := &QueryReservation{owner: b, assigned: assignment, refs: 1}
			if chargeErr := reservation.Charge(queryFixedOverhead); chargeErr != nil {
				b.reserved.Add(^(assignment - 1))
				return nil, nil, chargeErr
			}
			b.active.Add(1)
			return querypkg.WithBudgetLease(ctx, reservation), reservationReleaseForTransport(ctx, reservation), nil
		}
	}
}

func reservationRelease(reservation *QueryReservation) func() {
	var once sync.Once
	return func() { once.Do(reservation.release) }
}

func reservationReleaseForTransport(ctx context.Context, reservation *QueryReservation) func() {
	localRelease := reservationRelease(reservation)
	if _, scoped := querypkg.TransportScopeFromContext(ctx); !scoped {
		return localRelease
	}
	if reservation.retain() {
		querypkg.RegisterTransportRelease(ctx, reservationRelease(reservation))
	}
	return localRelease
}

func (b *QueryBudget) available() uint64 { return b.availableSnapshot(true) }

func (b *QueryBudget) availableSnapshot(refresh bool) uint64 {
	limit := uint64(0)
	if b.protector != nil {
		if refresher, ok := b.protector.(usageRefresher); refresh && ok {
			refresher.RefreshUsage()
		}
		limit = b.protector.GetLimit()
	}
	pool := b.poolLimit()
	if limit == 0 || b.protector == nil {
		return pool
	}
	available := b.protector.AvailableBytes()
	if available < 0 {
		return 0
	}
	headroom := limit / queryHeadroomPercent
	if uint64(available) <= headroom {
		return 0
	}
	return minUint64(pool, uint64(available)-headroom)
}

// allowedPercentProvider is implemented by the protector to report its --allowed-percent setting.
type allowedPercentProvider interface{ allowedPercentValue() int }

// hostMemory caches the host's total memory, which is read once per process.
var hostMemory struct {
	read  func() uint64
	total uint64
	done  bool
	sync.Mutex
}

// readHostMemoryTotal returns the host's total memory, or zero when it cannot be read.
func readHostMemoryTotal() uint64 {
	stat, err := mem.VirtualMemory()
	if err != nil || stat == nil {
		return 0
	}
	return stat.Total
}

func hostMemoryTotal() uint64 {
	hostMemory.Lock()
	defer hostMemory.Unlock()
	if !hostMemory.done {
		read := hostMemory.read
		if read == nil {
			read = readHostMemoryTotal
		}
		hostMemory.total, hostMemory.done = read(), true
	}
	return hostMemory.total
}

// unlimitedQueryLimit is the memory the query budget may use when the protector has no limit:
// the host's total memory times the protector's allowed percentage, or zero when the host memory is unknown.
func (b *QueryBudget) unlimitedQueryLimit() uint64 {
	total := hostMemoryTotal()
	if total == 0 {
		return 0
	}
	percent := defaultAllowedPercent
	if provider, ok := b.protector.(allowedPercentProvider); ok {
		if configured := provider.allowedPercentValue(); configured > 0 && configured <= 100 {
			percent = configured
		}
	}
	high, low := bits.Mul64(total, uint64(percent))
	quotient, _ := bits.Div64(high, low, 100) // high < 100 because percent <= 100
	return quotient
}

func (b *QueryBudget) poolLimit() uint64 {
	limit := uint64(0)
	if b.protector != nil {
		limit = b.protector.GetLimit()
	}
	if limit == 0 {
		// The protector is disabled: no --allowed-bytes and no container memory limit. The pool is then sized from
		// the host's memory, so a large machine is not held to a fixed 64 MiB. Only the query budget uses this
		// figure; the protector itself stays disabled.
		if limit = b.unlimitedQueryLimit(); limit == 0 {
			return queryFallbackPool
		}
	}
	pool := limit / queryPoolFraction
	if pool == 0 {
		return 1
	}
	return pool
}

func minUint64(left, right uint64) uint64 {
	if left < right {
		return left
	}
	return right
}
