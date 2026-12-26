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
