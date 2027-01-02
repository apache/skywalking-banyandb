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
	"fmt"

	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

func (r *FunctionRegistry) resolveCall(expr *Expression) error {
	if r == nil {
		r = &defaultFunctions
	}
	d := r.lookup(string(expr.Function))
	if d == nil {
		return expressionError("unknown function %q", expr.Function)
	}
	expr.Function = d.ID
	if err := d.checkArguments(expr.Args); err != nil {
		return err
	}
	typ, err := d.Resolve(expr.Args)
	if err != nil {
		return callError(d.ID, err)
	}
	if !validFunctionType(typ) {
		return expressionError("%s has invalid result type %d", d.ID, typ)
	}
	expr.Type = typ
	if d.ValidateBind != nil {
		if err = d.ValidateBind(expr.Args); err != nil {
			return callError(d.ID, err)
		}
	}
	return callError(d.ID, r.locations.bind(expr))
}

func (d *FunctionDescriptor) checkArguments(args []*Expression) error {
	if len(args) < d.MinArgs || d.MaxArgs >= 0 && len(args) > d.MaxArgs {
		return expressionError("%s: invalid argument count %d", d.ID, len(args))
	}
	for i, arg := range args {
		param := d.Parameters[min(i, len(d.Parameters)-1)]
		if param.Static && arg.Op != "literal" {
			return expressionError("%s argument %d must be a literal or bound parameter", d.ID, i+1)
		}
		target, ok := param.target(arg.Type)
		if !ok {
			return expressionError("%s argument %d has incompatible type %d", d.ID, i+1, arg.Type)
		}
		coerceExpressionArgs(args[i:i+1], target)
	}
	return nil
}

func (p FunctionParameter) target(actual ExpressionType) (ExpressionType, bool) {
	if actual == ExpressionNull || actual == p.Type {
		return p.Type, true
	}
	if p.Numeric && actual == ExpressionFloat {
		return actual, true
	}
	if p.Type == ExpressionFloat && actual == ExpressionInt {
		return ExpressionFloat, true
	}
	return ExpressionNull, false
}

func callError(id FunctionID, err error) error {
	if err == nil || errors.Is(err, ErrInvalidExpression) || errors.Is(err, vectorized.ErrMemoryBudgetExceeded) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if reservation, ok := errors.AsType[*callReservationError](err); ok {
		return reservation.error
	}
	return fmt.Errorf("%w: %s: %w", ErrInvalidExpression, id, err)
}
