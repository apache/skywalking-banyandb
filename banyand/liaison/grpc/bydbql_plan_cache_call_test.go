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
	"testing"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/bydbql"
	"github.com/apache/skywalking-banyandb/pkg/query/ql"
	"github.com/apache/skywalking-banyandb/pkg/query/ql/qltest"
)

func TestCompiledPlanCacheScalarCall(t *testing.T) {
	registry := qltest.Registry(t)
	repo := newEmptyEntityRepo()
	repo.OnAddOrUpdate(measureAddEvent(minimalMeasure("g", "m", 100)))
	source := &entityRepoSchemaSource{measures: repo}
	transformer := bydbql.NewTransformerWithSource(nil, source).WithFunctionRegistry(registry)
	cache := newCompiledPlanCache(defaultPlanCacheConfig(nil), source, transformer, nil)
	t.Cleanup(cache.Close)
	service := &bydbQLService{transformer: transformer, planCache: cache}
	const query = "SELECT FN_ALIAS(?) AS result FROM g.m"
	check := func(text, want string, n int64) *bydbql.MeasureTemplate {
		t.Helper()
		ps, err := bydbql.Prepare(text)
		require.NoError(t, err)
		var params []*modelv1.TagValue
		if ps.NumPlaceholders() > 0 {
			params = []*modelv1.TagValue{{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: n}}}}
		}
		bound, err := ps.Bind(params)
		require.NoError(t, err)
		_, plan, handle, outcome, err := service.planQueryWithCache(t.Context(), ps, bound)
		require.NoError(t, err)
		defer handle.Release()
		require.Equal(t, want, outcome)
		require.Same(t, registry, plan.Functions)
		root := plan.Expressions.Outputs[0].Expr
		require.Equal(t, ql.FunctionID("FN"), root.Function)
		require.Equal(t, n, root.Args[0].Literal.Int64)
		return handle.template
	}
	first := check(query, "miss", 1)
	size := first.EstimatedSize()
	require.Same(t, first, check(query, "hit", 2))
	require.Equal(t, size, first.EstimatedSize())
	require.NotSame(t, first, check("SELECT fn(?) AS result FROM g.m", "miss", 2))
	check("SELECT FN(2) AS result FROM g.m", "bypass", 2)
	repo.OnAddOrUpdate(measureAddEvent(minimalMeasure("g", "m", 101)))
	require.NotSame(t, first, check(query, "miss", 3))
	require.Zero(t, cache.snapshot().UncachedBytes)
	require.Zero(t, cache.snapshot().InFlight)
}

func TestCompiledPlanCacheMathString(t *testing.T) {
	invalid := []*modelv1.TagValue{bydbqlIntParam(16), bydbqlStrParam("/invalid")}
	checkScalarPlanReuse(t, "math_string", invalid, func(plan *ql.RawPlan, params []*modelv1.TagValue) {
		require.NotNil(t, plan.Expressions)
		require.Len(t, plan.Expressions.Outputs, 2)
		rounded := plan.Expressions.Outputs[0].Expr
		require.Equal(t, ql.FunctionID("ROUND"), rounded.Function)
		require.Equal(t, ql.FunctionID("ABS"), rounded.Args[0].Function)
		require.Equal(t, params[0].GetInt().GetValue(), rounded.Args[1].Literal.Int64)
		label := plan.Expressions.Outputs[1].Expr
		require.Equal(t, ql.FunctionID("CONCAT"), label.Function)
		require.Equal(t, ql.FunctionID("LOWER"), label.Args[0].Function)
		require.Equal(t, params[1].GetStr().GetValue(), label.Args[1].Literal.String)
	})
}

func TestCompiledPlanCacheDateTrunc(t *testing.T) {
	invalid := []*modelv1.TagValue{bydbqlStrParam("minute"), bydbqlStrParam("Local")}
	checkScalarPlanReuse(t, "date_trunc", invalid, func(plan *ql.RawPlan, params []*modelv1.TagValue) {
		require.NotNil(t, plan.Aggregate)
		require.NotNil(t, plan.Aggregate.GroupExpressions)
		require.Len(t, plan.Aggregate.GroupExpressions.Outputs, 1)
		key := plan.Aggregate.GroupExpressions.Outputs[0].Expr
		unit := params[0].GetStr().GetValue()
		if unit == "minute" {
			require.Equal(t, "time_bucket", key.Op)
			require.True(t, plan.Aggregate.SuppressBucketTimestamp)
			require.NotNil(t, plan.NativeAggregate)
			require.Len(t, plan.NativeAggregate.Leaves, 1)
			require.Equal(t, "1m", plan.NativeAggregate.Leaves[0].Request.GetGroupBy().GetTimeBucket().GetWidth())
			return
		}
		require.Equal(t, ql.FunctionID("DATE_TRUNC"), key.Function)
		require.Equal(t, unit, key.Args[0].Literal.String)
		require.Equal(t, params[1].GetStr().GetValue(), key.Args[2].Literal.String)
		require.Empty(t, plan.Aggregate.TimeBucketWidth)
		require.False(t, plan.Aggregate.SuppressBucketTimestamp)
		require.Nil(t, plan.NativeAggregate)
	})
}

func checkScalarPlanReuse(t *testing.T, shape string, invalid []*modelv1.TagValue, verify func(*ql.RawPlan, []*modelv1.TagValue)) {
	t.Helper()
	service, source := qlbT05PlanningService()
	service.planCache = newCompiledPlanCache(defaultPlanCacheConfig(nil), source, service.transformer, nil)
	t.Cleanup(service.planCache.Close)
	query, bindings := qlbT05PlanningQuery(shape)
	statement, err := bydbql.Prepare(query)
	require.NoError(t, err)
	check := func(params []*modelv1.TagValue, want string) *bydbql.MeasureTemplate {
		t.Helper()
		bound, bindErr := statement.Bind(params)
		require.NoError(t, bindErr)
		_, plan, handle, outcome, planErr := service.planQueryWithCache(t.Context(), statement, bound)
		require.NoError(t, planErr)
		defer handle.Release()
		require.Equal(t, want, outcome)
		verify(plan, params)
		return handle.template
	}
	first := check(bindings[0], "miss")
	size := first.EstimatedSize()
	bad, err := statement.Bind(invalid)
	require.NoError(t, err)
	_, _, handle, outcome, err := service.planQueryWithCache(t.Context(), statement, bad)
	require.ErrorIs(t, err, ql.ErrInvalidExpression)
	require.Nil(t, handle)
	require.Equal(t, "hit", outcome)
	require.Same(t, first, check(bindings[1], "hit"))
	require.Same(t, first, check(bindings[0], "hit"))
	require.Equal(t, size, first.EstimatedSize())
	require.Equal(t, uint64(1), service.planCache.snapshot().Compiles)
	require.Zero(t, service.planCache.snapshot().InFlight)
}

func TestCompiledPlanCacheRejectsMissingUncachedTemplate(t *testing.T) {
	source := &entityRepoSchemaSource{measures: newEmptyEntityRepo()}
	transformer := bydbql.NewTransformerWithSource(nil, source)
	cache := newCompiledPlanCache(defaultPlanCacheConfig(nil), source, transformer, nil)
	t.Cleanup(cache.Close)
	// CompileMeasure declines a non-measure statement without an error.
	ps, err := bydbql.Prepare("SELECT * FROM STREAM sw IN default")
	require.NoError(t, err)
	handle, outcome, err := cache.acquireForBinding(t.Context(), ps, cachedBindingAttempts)
	require.ErrorContains(t, err, "no template")
	require.Nil(t, handle)
	require.Equal(t, "bypass", outcome)
	require.Zero(t, cache.snapshot().CompileReservedBytes)
}

func TestCompiledPlanScalarCallWithoutCache(t *testing.T) {
	registry := qltest.Registry(t)
	repo := newEmptyEntityRepo()
	repo.OnAddOrUpdate(measureAddEvent(minimalMeasure("g", "m", 100)))
	source := &entityRepoSchemaSource{measures: repo}
	transformer := bydbql.NewTransformerWithSource(nil, source).WithFunctionRegistry(registry)
	service := &bydbQLService{transformer: transformer}
	ps, err := bydbql.Prepare("SELECT FN_ALIAS(?) AS result FROM g.m")
	require.NoError(t, err)
	bound, err := ps.Bind([]*modelv1.TagValue{{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: 42}}}})
	require.NoError(t, err)
	_, plan, handle, outcome, err := service.planQueryWithCache(t.Context(), ps, bound)
	require.NoError(t, err)
	require.Nil(t, handle)
	require.Empty(t, outcome)
	require.Same(t, registry, plan.Functions)
	root := plan.Expressions.Outputs[0].Expr
	require.Equal(t, ql.FunctionID("FN"), root.Function)
	require.EqualValues(t, 42, root.Args[0].Literal.Int64)
}
