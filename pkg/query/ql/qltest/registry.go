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

// Package qltest supplies isolated fixtures for scalar expression tests.
package qltest

import (
	"context"
	"fmt"
	"testing"

	"github.com/apache/skywalking-banyandb/pkg/query/ql"
)

// Registry returns a fresh registry containing only a numeric identity and its alias.
func Registry(tb testing.TB) *ql.FunctionRegistry {
	tb.Helper()
	functions, err := ql.NewFunctionRegistry(ql.FunctionDescriptor{
		ID: "FN", Aliases: []string{"FN_ALIAS"}, MinArgs: 1, MaxArgs: 2,
		Parameters: []ql.FunctionParameter{{Type: ql.ExpressionInt, Numeric: true}, {Type: ql.ExpressionString, Static: true}},
		ValidateBind: func(args []*ql.Expression) error {
			if len(args) == 2 && !args[1].Literal.Null && args[1].Literal.String != "a" && args[1].Literal.String != "b" {
				return fmt.Errorf("invalid FN option")
			}
			return nil
		},
		Resolve: func(args []*ql.Expression) (ql.ExpressionType, error) {
			return args[0].Type, nil
		},
		NewKernel: identity,
	})
	if err != nil {
		tb.Fatal(err)
	}
	return functions
}

func identity(expr *ql.Expression) (ql.FunctionKernel, error) {
	if expr.Type == ql.ExpressionFloat {
		return func(_ context.Context, row ql.FunctionRow) error {
			row.SetFloat64(row.Float64(0))
			return nil
		}, nil
	}
	return func(_ context.Context, row ql.FunctionRow) error {
		row.SetInt64(row.Int64(0))
		return nil
	}, nil
}
