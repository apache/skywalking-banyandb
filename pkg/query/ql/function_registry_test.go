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
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

package ql

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func testCallRegistry(tb testing.TB) *FunctionRegistry {
	tb.Helper()
	r, err := NewFunctionRegistry(testCallDescriptors()...)
	require.NoError(tb, err)
	return r
}

// NUM is unary. The cross-package FN fixture in qltest also takes a static option.
func testCallDescriptors() []FunctionDescriptor {
	integer := FunctionParameter{Type: ExpressionInt}
	text := FunctionParameter{Type: ExpressionString}
	return []FunctionDescriptor{
		{
			ID: "NUM", Aliases: []string{"NUM_ALIAS"}, MinArgs: 1, MaxArgs: 1, Parameters: []FunctionParameter{{Type: ExpressionInt, Numeric: true}},
			Resolve: func(args []*Expression) (ExpressionType, error) { return args[0].Type, nil }, NewKernel: testIdentityKernel,
		},
		{
			ID: "FN_OPTION", MinArgs: 1, MaxArgs: 2, Parameters: []FunctionParameter{integer, integer}, Resolve: testResult(ExpressionInt),
			ValidateBind: testOptionBounds, NewKernel: testKernel(testOptionRow),
		},
		{ID: "FN_TEXT", MinArgs: 1, MaxArgs: 1, Parameters: []FunctionParameter{text}, Resolve: testResult(ExpressionString), NewKernel: testKernel(testTextRow)},
		{
			ID: "FN_STATIC", MinArgs: 2, MaxArgs: 2, Parameters: []FunctionParameter{integer, {Type: ExpressionString, Static: true}},
			Resolve: testResult(ExpressionBool), ValidateBind: checkStaticOption, NewKernel: testKernel(testPredicateRow),
		},
		{
			ID: "FN_VARIADIC", MinArgs: 2, MaxArgs: -1, Parameters: []FunctionParameter{integer}, Nulls: CustomNull,
			Resolve: testResult(ExpressionInt), NewKernel: testKernel(testCountRow),
		},
	}
}

func testKernel(kernel FunctionKernel) func(*Expression) (FunctionKernel, error) {
	return func(*Expression) (FunctionKernel, error) { return kernel, nil }
}

func testResult(typ ExpressionType) func([]*Expression) (ExpressionType, error) {
	return func([]*Expression) (ExpressionType, error) { return typ, nil }
}

func testIdentityKernel(expr *Expression) (FunctionKernel, error) {
	if expr.Type == ExpressionFloat {
		return func(_ context.Context, row FunctionRow) error { row.SetFloat64(row.Float64(0)); return nil }, nil
	}
	return func(_ context.Context, row FunctionRow) error { row.SetInt64(row.Int64(0)); return nil }, nil
}

func checkStaticOption(args []*Expression) error {
	if !args[1].Literal.Null && args[1].Literal.String != "positive" {
		return errors.New("unknown option")
	}
	return nil
}

func testPredicateRow(_ context.Context, row FunctionRow) error {
	row.SetBool(row.Int64(0) > 0)
	return nil
}

func testOptionBounds(args []*Expression) error {
	if len(args) < 2 {
		return nil
	}
	arg := args[1]
	if arg.Op == "negate" || arg.Op == "positive" {
		arg = arg.Args[0]
	}
	if arg.Op == "literal" && !arg.Literal.Null {
		return testBound(arg.Literal.Int64)
	}
	return nil
}

func testBound(v int64) error {
	if v < -15 || v > 15 {
		return errors.New("option outside bounds")
	}
	return nil
}

func testOptionRow(_ context.Context, row FunctionRow) error {
	var option int64
	if row.Len() == 2 {
		option = row.Int64(1)
	}
	if err := testBound(option); err != nil {
		return err
	}
	row.SetInt64(row.Int64(0) + option)
	return nil
}

func testTextRow(_ context.Context, row FunctionRow) error {
	value := row.StringAt(0)
	if err := row.ReserveString(len(value)); err != nil {
		return err
	}
	row.SetString(strings.Clone(value))
	return nil
}

func testFailRow(_ context.Context, row FunctionRow) error {
	if row.Int64(0) < 0 {
		return errors.New("negative value")
	}
	row.SetInt64(row.Int64(0))
	return nil
}

func testCountRow(_ context.Context, row FunctionRow) error {
	var count int64
	for i := 0; i < row.Len(); i++ {
		if !row.IsNull(i) {
			count++
		}
	}
	row.SetInt64(count)
	return nil
}

func TestFunctionRegistryInvalidDeclarations(t *testing.T) {
	d := testCallDescriptors()[0]
	for _, name := range []string{
		"", "9bad", "é", "ß", "a.b", "a-b", "a*b", "cast", "case", "now", "coalesce",
		"time_bucket", "decimal_from_scaled", "sum", "mean", "avg", "count", "min", "max", "extract",
	} {
		bad := d
		bad.ID = FunctionID(name)
		_, err := NewFunctionRegistry(bad)
		require.Error(t, err, name)
		bad = d
		bad.Aliases = []string{name}
		_, err = NewFunctionRegistry(bad)
		require.Error(t, err, name)
	}
	for _, aliases := range [][]string{{"num"}, {"alt", "ALT"}} {
		bad := d
		bad.Aliases = aliases
		_, err := NewFunctionRegistry(bad)
		require.Error(t, err)
	}
	for _, name := range []FunctionID{"num", "Num_alias", "other"} {
		other := d
		other.ID = name
		_, err := NewFunctionRegistry(d, other)
		require.Error(t, err)
	}
}

func TestFunctionRegistryInvalidSignatures(t *testing.T) {
	for _, invalid := range []func(*FunctionDescriptor){
		func(d *FunctionDescriptor) { d.MinArgs = 2 },
		func(d *FunctionDescriptor) { d.MaxArgs = -2 },
		func(d *FunctionDescriptor) { d.Parameters = nil },
		func(d *FunctionDescriptor) { d.Parameters[0] = FunctionParameter{Type: ExpressionBytes} },
		func(d *FunctionDescriptor) { d.Parameters[0].Type = ExpressionString },
		func(d *FunctionDescriptor) { d.Parameters[0].Static = true },
		func(d *FunctionDescriptor) { d.Nulls = 99 },
		func(d *FunctionDescriptor) { d.Resolve = nil },
		func(d *FunctionDescriptor) { d.NewKernel = nil },
	} {
		d := testCallDescriptors()[0]
		invalid(&d)
		_, err := NewFunctionRegistry(d)
		require.Error(t, err)
	}
}

func TestFunctionRegistryCopiesDeclarations(t *testing.T) {
	defs := testCallDescriptors()
	r, err := NewFunctionRegistry(defs...)
	require.NoError(t, err)
	defs[0].Aliases[0] = "other"
	defs[0].Parameters[0].Type = ExpressionString
	defs[0].NewKernel = nil
	id, ok := r.Lookup("Num_aLias")
	require.True(t, ok)
	require.Equal(t, FunctionID("NUM"), id)
	_, ok = r.Lookup("other")
	require.False(t, ok)
	_, ok = DefaultFunctionRegistry().Lookup("NUM_ALIAS")
	require.False(t, ok)
	for _, name := range []string{"DATE_TRUNC", "DATE_PART", "TZ"} {
		canonical, found := DefaultFunctionRegistry().Lookup(strings.ToLower(name))
		require.True(t, found)
		require.Equal(t, FunctionID(name), canonical)
	}
	_, err = ResolveExpressionWithRegistry(callExpr("num_alias", expressionInt(2)), r)
	require.NoError(t, err)
	_, err = ResolveExpression(callExpr("NUM", expressionInt(2)))
	require.ErrorIs(t, err, ErrInvalidExpression)
}

func TestFunctionRegistryRejectsUnsupportedResult(t *testing.T) {
	d := testCallDescriptors()[0]
	d.Resolve = testResult(ExpressionBytes)
	r, err := NewFunctionRegistry(d)
	require.NoError(t, err)
	_, err = ResolveExpressionWithRegistry(callExpr("NUM", expressionInt(1)), r)
	require.ErrorIs(t, err, ErrInvalidExpression)
}

func TestFunctionRegistryDefaultIsolation(t *testing.T) {
	handle := DefaultFunctionRegistry()
	*handle = *testCallRegistry(t)
	_, found := handle.Lookup("ABS")
	require.False(t, found)
	_, found = DefaultFunctionRegistry().Lookup("NUM")
	require.False(t, found)
	for name, want := range map[string]FunctionID{
		"aBs": "ABS", "ceil": "CEIL", "CeIlInG": "CEIL", "floor": "FLOOR",
		"ROUND": "ROUND", "power": "POWER", "pOw": "POWER", "SQRT": "SQRT",
		"lower": "LOWER", "Upper": "UPPER", "LENGTH": "LENGTH", "trim": "TRIM", "sUbStR": "SUBSTR", "concat": "CONCAT",
		"date_trunc": "DATE_TRUNC", "Date_Part": "DATE_PART", "tz": "TZ",
	} {
		id, ok := DefaultFunctionRegistry().Lookup(name)
		require.True(t, ok, name)
		require.Equal(t, want, id, name)
	}
}
