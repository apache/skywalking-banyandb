// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package grpc

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/bydbql"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	"github.com/apache/skywalking-banyandb/pkg/query/ql"
)

func planQueryStatus(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, protector.ErrQueryTooLarge) || errors.Is(err, protector.ErrQueryResourceExhausted) || errors.Is(err, native.ErrQueryLimit) {
		return queryStatus(err)
	}
	if errors.Is(err, bydbql.ErrInvalidMeasureQuery) {
		return status.Errorf(codes.InvalidArgument, "failed to plan measure query: %v", err)
	}
	return status.Errorf(codes.Internal, "failed to transform to native request: %v", err)
}

const cachedBindingAttempts = 2

func (b *bydbQLService) planQueryWithCache(ctx context.Context, statement *bydbql.PreparedStatement, bound *bydbql.BoundQuery,
) (*bydbql.TransformResult, *ql.RawPlan, *compiledPlanHandle, string, error) {
	if b.planCache == nil || len(statement.MeasureSources()) == 0 {
		result, plan, err := b.planQuery(ctx, statement, bound)
		return result, plan, nil, "", err
	}
	var now time.Time
	captured := false
	// Try two schema snapshots and then compile once without the cache.
	for attempt := range cachedBindingAttempts + 1 {
		handle, outcome, err := b.planCache.acquireForBinding(ctx, statement, attempt)
		if err != nil {
			return nil, nil, nil, outcome, err
		}
		if handle == nil {
			continue
		}
		if !captured {
			now = ql.ExecutionNow()
			captured = true
		}
		execution, bindErr := handle.bindMeasure(bound, now, outcome)
		if bindErr != nil {
			return nil, nil, nil, outcome, bindErr
		}
		if execution != nil {
			result := &bydbql.TransformResult{Type: bydbql.QueryTypeMeasure, QueryRequest: execution.Request}
			return result, execution.Plan, handle, outcome, nil
		}
	}
	return nil, nil, nil, "bypass", errors.New("measure plan unavailable after uncached binding")
}

// A nil handle with no error asks the caller to retry with a fresh schema snapshot.
func (c *compiledPlanCache) acquireForBinding(
	ctx context.Context, statement *bydbql.PreparedStatement, attempt int,
) (*compiledPlanHandle, string, error) {
	// Continuous schema movement cannot pin cache lookup state or trigger retries forever.
	if attempt >= cachedBindingAttempts {
		return c.uncached(ctx, statement)
	}
	handle, outcome, err := c.acquire(ctx, statement.QueryText(), statement)
	if err != nil {
		return nil, outcome, err
	}
	if handle == nil {
		handle, outcome, err = c.uncached(ctx, statement)
		if err != nil {
			return nil, outcome, err
		}
	}
	if hook := bydbQLPlanCacheHooks().AfterAcquire; hook != nil {
		hook(ctx, statement.QueryText())
	}
	if err = ctx.Err(); err != nil {
		handle.Release()
		return nil, outcome, err
	}
	if outcome != "bypass" && !handle.valid() {
		handle.Release()
		return nil, outcome, nil
	}
	return handle, outcome, nil
}

// A stale binding releases the handle and asks the caller to retry with the original clock.
func (h *compiledPlanHandle) bindMeasure(bound *bydbql.BoundQuery, now time.Time, outcome string) (*bydbql.MeasureExecution, error) {
	started := time.Now()
	execution, err := h.cache.transformer.BindMeasure(h.template, bound, now)
	h.cache.observeDuration("instantiate", started)
	if err != nil {
		h.Release()
		return nil, err
	}
	if outcome != "bypass" && !h.valid() {
		h.Release()
		return nil, nil
	}
	return execution, nil
}
