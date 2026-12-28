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

	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
)

// FunctionRow is a borrowed view of one physical row in a call's vectors.
// Kernels must use the accessors matching the resolved argument types.
// Each accessor reads a constant or the value at the current physical row.
type FunctionRow struct {
	node  *expressionNode
	index int
}

// Len returns the actual arity, including explicit NULL arguments.
func (r FunctionRow) Len() int { return len(r.node.inputs) }

// IsNull reports whether argument i is null.
func (r FunctionRow) IsNull(i int) bool { return r.node.inputs[i].isNull(r.index) }

// Int64 reads an INT or TIMESTAMP argument.
func (r FunctionRow) Int64(i int) int64 { return r.node.inputs[i].intAt(r.index) }

// Float64 reads a DOUBLE argument.
func (r FunctionRow) Float64(i int) float64 { return r.node.inputs[i].floatAt(r.index) }

// StringAt reads a borrowed STRING argument.
func (r FunctionRow) StringAt(i int) string { return r.node.inputs[i].stringAt(r.index) }

// Bool reads a BOOLEAN argument.
func (r FunctionRow) Bool(i int) bool { return r.node.inputs[i].boolAt(r.index) }

// SetNull marks the output null.
func (r FunctionRow) SetNull() { r.node.value.nulls[r.index] = true }

// SetInt64 writes an INT or TIMESTAMP result.
func (r FunctionRow) SetInt64(v int64) { r.node.value.ints[r.index] = v }

// SetFloat64 writes a DOUBLE result.
func (r FunctionRow) SetFloat64(v float64) { r.node.value.floats[r.index] = v }

// SetBool writes a BOOLEAN result.
func (r FunctionRow) SetBool(v bool) { r.node.value.bools[r.index] = v }

// A lease can reject a reservation with its own error. Preserve its identity
// across the kernel boundary instead of reporting an invalid expression.
type callReservationError struct{ error }

func (e *callReservationError) Unwrap() error { return e.error }

// ReserveString charges a checked upper bound before building a string result.
func (r FunctionRow) ReserveString(size int) error {
	if size < 0 {
		return expressionError("string size overflow")
	}
	if err := r.node.op.reserve(int64(size)); err != nil {
		return &callReservationError{err}
	}
	r.node.op.payloadBytes += int64(size)
	return nil
}

// SetString writes a borrowed or previously reserved string result.
func (r FunctionRow) SetString(v string) { r.node.value.strings[r.index] = v }

func (r FunctionRow) hasNull() bool {
	for _, arg := range r.node.inputs {
		if arg.isNull(r.index) {
			return true
		}
	}
	return false
}

func (n *expressionNode) compileCall(expr *Expression) error {
	d := n.op.functions.lookup(string(expr.Function))
	if d == nil {
		return expressionError("unknown function %q", expr.Function)
	}
	// The node reservation covers child pointers. Reserve a separate exact
	// vector-pointer array for this call, reused on every batch.
	if err := n.op.reserve(int64(len(n.args)) * 8); err != nil {
		return err
	}
	n.inputs = make([]*expressionVector, len(n.args))
	kernel, err := d.NewKernel(expr)
	if err != nil {
		return callError(d.ID, err)
	}
	if kernel == nil {
		return expressionError("%s has no kernel", d.ID)
	}
	n.eval = func(ctx context.Context, batch *vectorized.RecordBatch, mask []uint16) (*expressionVector, error) {
		if err := n.evaluateInputs(ctx, batch, mask); err != nil {
			return nil, err
		}
		if err := n.buffer(batch.Len); err != nil {
			return nil, err
		}
		if err := n.evalCallRows(ctx, batch, mask, kernel, d.Nulls); err != nil {
			return nil, callError(d.ID, err)
		}
		return &n.value, nil
	}
	return nil
}

func (n *expressionNode) evaluateInputs(ctx context.Context, batch *vectorized.RecordBatch, mask []uint16) error {
	for i, arg := range n.args {
		if err := ctx.Err(); err != nil {
			return err
		}
		value, err := arg.eval(ctx, batch, mask)
		if err != nil {
			return err
		}
		n.inputs[i] = value
	}
	return nil
}

func (n *expressionNode) evalCallRows(ctx context.Context, batch *vectorized.RecordBatch, mask []uint16, kernel FunctionKernel, nulls NullPolicy) error {
	for pos := 0; pos < expressionRows(batch, mask); pos++ {
		if pos%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		row := FunctionRow{node: n, index: expressionRow(mask, pos)}
		if nulls == StrictNull && row.hasNull() {
			row.SetNull()
			continue
		}
		if err := kernel(ctx, row); err != nil {
			return err
		}
	}
	return ctx.Err()
}
