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
	"fmt"
	"slices"
	"strings"
	"time"
)

// FunctionID identifies a scalar function by its canonical ASCII name.
type FunctionID string

// NullPolicy determines whether the kernel receives rows containing NULL arguments.
type NullPolicy uint8

const (
	// StrictNull returns a typed NULL when any argument is NULL.
	StrictNull NullPolicy = iota
	// CustomNull delegates NULL handling to the kernel.
	CustomNull
)

// FunctionParameter constrains one argument. Numeric preserves INT or DOUBLE
// unless Type is ExpressionFloat, which requests promotion. Static accepts
// only STRING literals (including bound parameters) and NULL.
type FunctionParameter struct {
	Type    ExpressionType
	Numeric bool
	Static  bool
}

// FunctionKernel writes one active physical row of a typed output vector.
// It must not retain the row or any of its borrowed inputs.
type FunctionKernel func(context.Context, FunctionRow) error

// FunctionDescriptor describes a deterministic function. Callbacks must be
// safe for concurrent use and must not retain or modify their arguments.
// MaxArgs == -1 repeats the last parameter without an upper bound.
type FunctionDescriptor struct {
	Resolve          func([]*Expression) (ExpressionType, error)
	ValidateBind     func([]*Expression) error
	NewKernel        func(*Expression) (FunctionKernel, error)
	ID               FunctionID
	Aliases          []string
	Parameters       []FunctionParameter
	MinArgs, MaxArgs int
	Nulls            NullPolicy
}

// FunctionRegistry is a closed set of immutable scalar function signatures.
type FunctionRegistry struct {
	*functionCatalog
}

// Handles for the same catalog compare equal without inspecting function values.
type functionCatalog struct {
	entries   map[string]*FunctionDescriptor
	locations timeLocationResolver
}

var defaultFunctions = builtinFunctions(time.LoadLocation)

// DefaultFunctionRegistry returns the built-in production scalar function catalog.
func DefaultFunctionRegistry() *FunctionRegistry {
	// Return a private handle so assigning through it cannot replace the catalog.
	r := defaultFunctions
	return &r
}

// ReservedFunctionName protects dedicated syntax even outside its valid scope.
func ReservedFunctionName(name string) bool {
	switch strings.ToUpper(name) {
	case "CASE", "CAST", "COALESCE", "DECIMAL_FROM_SCALED", "TIME_BUCKET", "NOW", "INTERVAL", "EXTRACT",
		"SUM", "AVG", "MEAN", "COUNT", "MIN", "MAX", "TRUE", "FALSE", "NULL", "NOT", "AND", "OR", "IN", "IS", "LIKE", "ILIKE", "CONTAINS", "MATCH", "HAVING":
		return true
	default:
		return false
	}
}

// NewFunctionRegistry validates a complete catalog and copies its declarations.
func NewFunctionRegistry(definitions ...FunctionDescriptor) (*FunctionRegistry, error) {
	r := &FunctionRegistry{&functionCatalog{entries: make(map[string]*FunctionDescriptor)}}
	for _, d := range definitions {
		if err := d.validate(); err != nil {
			return nil, err
		}
		d.Parameters = slices.Clone(d.Parameters)
		d.Aliases = slices.Clone(d.Aliases)
		if err := r.insert(string(d.ID), &d); err != nil {
			return nil, err
		}
		d.ID = FunctionID(strings.ToUpper(string(d.ID)))
		for _, alias := range d.Aliases {
			if err := r.insert(alias, &d); err != nil {
				return nil, err
			}
		}
	}
	return r, nil
}

func (d FunctionDescriptor) validate() error {
	if d.Resolve == nil || d.NewKernel == nil || d.Nulls > CustomNull {
		return fmt.Errorf("invalid function descriptor %q", d.ID)
	}
	if !d.validArity() {
		return fmt.Errorf("invalid arity for %q", d.ID)
	}
	for _, param := range d.Parameters {
		if !param.valid() {
			return fmt.Errorf("invalid parameter for %q", d.ID)
		}
	}
	return nil
}

func (d FunctionDescriptor) validArity() bool {
	if d.MinArgs < 0 {
		return false
	}
	if d.MaxArgs == -1 {
		return len(d.Parameters) > 0 && d.MinArgs >= len(d.Parameters)-1
	}
	return d.MaxArgs >= d.MinArgs && len(d.Parameters) == d.MaxArgs
}

func (p FunctionParameter) valid() bool {
	if p.Static {
		return p.Type == ExpressionString && !p.Numeric
	}
	if p.Numeric {
		return p.Type == ExpressionInt || p.Type == ExpressionFloat
	}
	return validFunctionType(p.Type)
}

func validFunctionType(typ ExpressionType) bool {
	switch typ {
	case ExpressionInt, ExpressionFloat, ExpressionBool, ExpressionString, ExpressionTimestamp:
		return true
	default:
		return false
	}
}

// ValidFunctionName reports whether name has the ASCII syntax of a scalar function name.
// Reserved names and registry membership are checked separately.
func ValidFunctionName(name string) bool {
	for i, c := range name {
		if isFunctionLetter(c) || c == '_' {
			continue
		}
		if i == 0 || c < '0' || c > '9' {
			return false
		}
	}
	return name != ""
}

func isFunctionLetter(c rune) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

func (r *FunctionRegistry) insert(name string, d *FunctionDescriptor) error {
	if !ValidFunctionName(name) || ReservedFunctionName(name) {
		return fmt.Errorf("invalid or reserved function name %q", name)
	}
	key := strings.ToUpper(name)
	if r.entries[key] != nil {
		return fmt.Errorf("duplicate function name %q", name)
	}
	r.entries[key] = d
	return nil
}

func (r *FunctionRegistry) lookup(name string) *FunctionDescriptor {
	if r == nil {
		r = DefaultFunctionRegistry()
	}
	if r.functionCatalog == nil || !ValidFunctionName(name) {
		return nil
	}
	return r.entries[strings.ToUpper(name)]
}

// Lookup resolves a contextual function name or alias to its canonical ID.
// A nil receiver uses the production catalog.
func (r *FunctionRegistry) Lookup(name string) (FunctionID, bool) {
	if d := r.lookup(name); d != nil {
		return d.ID, true
	}
	return "", false
}
