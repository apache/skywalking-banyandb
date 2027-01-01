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
	"math"
)

func mathFunctions() []FunctionDescriptor {
	number := FunctionParameter{Type: ExpressionInt, Numeric: true}
	double := FunctionParameter{Type: ExpressionFloat, Numeric: true}
	integer := FunctionParameter{Type: ExpressionInt}
	return []FunctionDescriptor{
		{ID: "ABS", MinArgs: 1, MaxArgs: 1, Parameters: []FunctionParameter{number}, Resolve: mathResult, NewKernel: unaryMathKernel(absIntRow, math.Abs)},
		{
			ID: "CEIL", Aliases: []string{"CEILING"}, MinArgs: 1, MaxArgs: 1, Parameters: []FunctionParameter{number},
			Resolve: mathResult, NewKernel: unaryMathKernel(copyIntRow, math.Ceil),
		},
		{ID: "FLOOR", MinArgs: 1, MaxArgs: 1, Parameters: []FunctionParameter{number}, Resolve: mathResult, NewKernel: unaryMathKernel(copyIntRow, math.Floor)},
		{
			ID: "ROUND", MinArgs: 1, MaxArgs: 2, Parameters: []FunctionParameter{number, integer},
			Resolve: mathResult, ValidateBind: validateRoundBind, NewKernel: newRoundKernel,
		},
		{
			ID: "POWER", Aliases: []string{"POW"}, MinArgs: 2, MaxArgs: 2, Parameters: []FunctionParameter{double, double},
			Resolve: mathResult, NewKernel: func(*Expression) (FunctionKernel, error) { return powerRow, nil },
		},
		{
			ID: "SQRT", MinArgs: 1, MaxArgs: 1, Parameters: []FunctionParameter{double},
			Resolve: mathResult, NewKernel: func(*Expression) (FunctionKernel, error) { return sqrtRow, nil },
		},
	}
}

// The resolver has already promoted the arguments of POWER and SQRT to DOUBLE.
func mathResult(args []*Expression) (ExpressionType, error) {
	return args[0].Type, nil
}

func unaryMathKernel(integer FunctionKernel, floating func(float64) float64) func(*Expression) (FunctionKernel, error) {
	return func(expr *Expression) (FunctionKernel, error) {
		if expr.Type == ExpressionInt {
			return integer, nil
		}
		return func(_ context.Context, row FunctionRow) error {
			row.SetFloat64(floating(row.Float64(0)))
			return nil
		}, nil
	}
}

func absIntRow(_ context.Context, row FunctionRow) error {
	value := row.Int64(0)
	if value == math.MinInt64 {
		return errors.New("integer overflow")
	}
	if value < 0 {
		value = -value
	}
	row.SetInt64(value)
	return nil
}

func copyIntRow(_ context.Context, row FunctionRow) error {
	row.SetInt64(row.Int64(0))
	return nil
}

func powerRow(_ context.Context, row FunctionRow) error {
	row.SetFloat64(math.Pow(row.Float64(0), row.Float64(1)))
	return nil
}

func sqrtRow(_ context.Context, row FunctionRow) error {
	row.SetFloat64(math.Sqrt(row.Float64(0)))
	return nil
}
