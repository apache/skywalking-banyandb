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
	"math"
	"strings"
	"unicode"
	"unicode/utf8"
)

func stringFunctions() []FunctionDescriptor {
	text := FunctionParameter{Type: ExpressionString}
	integer := FunctionParameter{Type: ExpressionInt}
	return []FunctionDescriptor{
		{ID: "LOWER", MinArgs: 1, MaxArgs: 1, Parameters: []FunctionParameter{text}, Resolve: stringResult, NewKernel: stringKernel(mapCase(unicode.ToLower))},
		{ID: "UPPER", MinArgs: 1, MaxArgs: 1, Parameters: []FunctionParameter{text}, Resolve: stringResult, NewKernel: stringKernel(mapCase(unicode.ToUpper))},
		{
			ID: "LENGTH", MinArgs: 1, MaxArgs: 1, Parameters: []FunctionParameter{text}, NewKernel: stringKernel(stringLength),
			Resolve: func([]*Expression) (ExpressionType, error) { return ExpressionInt, nil },
		},
		{ID: "TRIM", MinArgs: 1, MaxArgs: 2, Parameters: []FunctionParameter{text, text}, Resolve: stringResult, NewKernel: stringKernel(stringTrim)},
		{
			ID: "SUBSTR", MinArgs: 2, MaxArgs: 3, Parameters: []FunctionParameter{text, integer, integer}, Resolve: stringResult,
			ValidateBind: validateSubstrLength, NewKernel: stringKernel(stringSubstr),
		},
		{
			ID: "CONCAT", MinArgs: 2, MaxArgs: -1, Parameters: []FunctionParameter{text}, Resolve: stringResult,
			Nulls: CustomNull, NewKernel: stringKernel(stringConcat),
		},
	}
}

func stringResult([]*Expression) (ExpressionType, error) {
	return ExpressionString, nil
}

func stringKernel(kernel FunctionKernel) func(*Expression) (FunctionKernel, error) {
	return func(*Expression) (FunctionKernel, error) { return kernel, nil }
}

const stringChunkSize = 4096

// Bound the lookback even on malformed input consisting only of continuation bytes.
func stringChunk(s string) string {
	if len(s) <= stringChunkSize {
		return s
	}
	end := stringChunkSize
	for end > stringChunkSize-utf8.UTFMax && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}

func validStringChunk(ctx context.Context, s string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	part := stringChunk(s)
	if !utf8.ValidString(part) {
		return "", expressionError("invalid UTF-8 string argument")
	}
	return part, nil
}

func validateText(ctx context.Context, s string) error {
	for len(s) > 0 {
		part, err := validStringChunk(ctx, s)
		if err != nil {
			return err
		}
		s = s[len(part):]
	}
	return nil
}

func stringLength(ctx context.Context, row FunctionRow) error {
	s := row.StringAt(0)
	var count int64
	for len(s) > 0 {
		part, err := validStringChunk(ctx, s)
		if err != nil {
			return err
		}
		count += int64(utf8.RuneCountInString(part))
		s = s[len(part):]
	}
	row.SetInt64(count)
	return nil
}

func checkedStringSize(size, extra int) (int, error) {
	if extra > math.MaxInt-size {
		return 0, expressionError("string size overflow")
	}
	return size + extra, nil
}

func mapCase(mapping func(rune) rune) FunctionKernel {
	return func(ctx context.Context, row FunctionRow) error {
		s := row.StringAt(0)
		size, changed, err := mappedStringSize(ctx, s, mapping)
		if err != nil {
			return err
		}
		if !changed {
			row.SetString(s)
			return nil
		}
		if err = row.ReserveString(size); err != nil {
			return err
		}
		var out strings.Builder
		out.Grow(size)
		for len(s) > 0 {
			if err = ctx.Err(); err != nil {
				return err
			}
			part := stringChunk(s)
			for _, r := range part {
				out.WriteRune(mapping(r))
			}
			s = s[len(part):]
		}
		row.SetString(out.String())
		return nil
	}
}

// Simple Unicode case mappings preserve the rune count but can change the encoded width.
func mappedStringSize(ctx context.Context, s string, mapping func(rune) rune) (int, bool, error) {
	var size int
	var changed bool
	for len(s) > 0 {
		part, err := validStringChunk(ctx, s)
		if err != nil {
			return 0, false, err
		}
		var width int
		for _, r := range part {
			mapped := mapping(r)
			changed = changed || mapped != r
			width += utf8.RuneLen(mapped)
		}
		size, err = checkedStringSize(size, width)
		if err != nil {
			return 0, false, err
		}
		s = s[len(part):]
	}
	return size, changed, nil
}

func concatSize(ctx context.Context, row FunctionRow) (int, error) {
	var size int
	for i := range row.Len() {
		if row.IsNull(i) {
			continue
		}
		s := row.StringAt(i)
		if err := validateText(ctx, s); err != nil {
			return 0, err
		}
		total, err := checkedStringSize(size, len(s))
		if err != nil {
			return 0, err
		}
		size = total
	}
	return size, nil
}

func stringConcat(ctx context.Context, row FunctionRow) error {
	size, err := concatSize(ctx, row)
	if err != nil {
		return err
	}
	if size == 0 {
		row.SetString("")
		return nil
	}
	if err = row.ReserveString(size); err != nil {
		return err
	}
	var out strings.Builder
	out.Grow(size)
	for i := range row.Len() {
		if !row.IsNull(i) {
			if err = writeStringChunks(ctx, &out, row.StringAt(i)); err != nil {
				return err
			}
		}
	}
	row.SetString(out.String())
	return nil
}

func writeStringChunks(ctx context.Context, out *strings.Builder, s string) error {
	for len(s) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		part := stringChunk(s)
		out.WriteString(part)
		s = s[len(part):]
	}
	return nil
}

// A proper substring must not keep a larger input buffer alive.
func setSubstring(ctx context.Context, row FunctionRow, s string) error {
	switch len(s) {
	case 0:
		row.SetString("")
		return nil
	case len(row.StringAt(0)):
		row.SetString(s)
		return nil
	}
	if err := row.ReserveString(len(s)); err != nil {
		return err
	}
	if len(s) <= stringChunkSize {
		row.SetString(strings.Clone(s))
		return nil
	}
	var out strings.Builder
	out.Grow(len(s))
	if err := writeStringChunks(ctx, &out, s); err != nil {
		return err
	}
	row.SetString(out.String())
	return nil
}
