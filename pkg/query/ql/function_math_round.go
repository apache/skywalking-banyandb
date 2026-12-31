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
	"bytes"
	"context"
	"errors"
	"math"
	"strconv"

	"github.com/apache/skywalking-banyandb/pkg/convert"
)

// Check signed literals and bound parameters even when the scan will be empty.
// Leave computed digits to the kernel so skipped branches never evaluate them.
func validateRoundBind(args []*Expression) error {
	if len(args) == 1 {
		return nil
	}
	option := args[1]
	// The interval is symmetric. Peeling signs without negating the literal
	// also rejects MinInt64 without overflowing.
	for option.Op == "negate" || option.Op == "positive" {
		option = option.Args[0]
	}
	if option.Op != "literal" || option.Literal.Null {
		return nil
	}
	return checkRoundDigits(option.Literal.Int64)
}

// Measure QL caps the rounding position at 15 places in either direction for
// both overloads. This matches the 15 significant decimal digits that can
// round-trip through a normal DOUBLE and keeps the largest INT unit (10^15)
// within int64. The number of accurate fractional digits depends on the value.
func checkRoundDigits(digits int64) error {
	if digits < -15 || digits > 15 {
		return errors.New("digits must be between -15 and 15")
	}
	return nil
}

func newRoundKernel(expr *Expression) (FunctionKernel, error) {
	if expr.Type == ExpressionInt {
		return roundIntRow, nil
	}
	return roundFloatRow, nil
}

func roundDigits(row FunctionRow) int64 {
	if row.Len() == 1 {
		return 0
	}
	return row.Int64(1)
}

func roundIntRow(_ context.Context, row FunctionRow) error {
	value, err := roundInt(row.Int64(0), roundDigits(row))
	if err != nil {
		return err
	}
	row.SetInt64(value)
	return nil
}

func roundFloatRow(_ context.Context, row FunctionRow) error {
	value, err := roundFloat(row.Float64(0), roundDigits(row))
	if err != nil {
		return err
	}
	row.SetFloat64(value)
	return nil
}

func roundInt(value, digits int64) (int64, error) {
	if err := checkRoundDigits(digits); err != nil {
		return 0, err
	}
	if digits >= 0 {
		return value, nil
	}
	unit := int64(1)
	for range -digits {
		unit *= 10
	}
	// Keep the remainder signed so that MinInt64 needs no absolute value.
	q, rem := value/unit, value%unit
	switch {
	case rem >= unit/2:
		q++
	case rem <= -unit/2:
		q--
	}
	if q > math.MaxInt64/unit || q < math.MinInt64/unit {
		return 0, errors.New("integer overflow")
	}
	return q * unit, nil
}

func roundFloat(value float64, digits int64) (float64, error) {
	if err := checkRoundDigits(digits); err != nil {
		return 0, err
	}
	if digits == 0 {
		return math.Round(value), nil
	}
	if value == 0 || math.IsInf(value, 0) || math.IsNaN(value) {
		return value, nil
	}

	rounded, err := roundDecimal(math.Abs(value), digits)
	return math.Copysign(rounded, value), err
}

func roundDecimal(value float64, digits int64) (float64, error) {
	// Scaling in binary can move a decimal tie across the rounding boundary.
	// The shortest binary64 decimal has at most 17 significant digits.
	var buf [32]byte
	text := strconv.AppendFloat(buf[:0], value, 'e', -1, 64)
	e := bytes.IndexByte(text, 'e')
	exponent, err := strconv.Atoi(convert.BytesToString(text[e+1:]))
	if err != nil {
		return 0, err
	}
	// Move the first digit over the decimal point, if present.
	mantissa := text[:e]
	if len(mantissa) > 1 {
		mantissa[1] = mantissa[0]
		mantissa = mantissa[1:]
	}
	keep := exponent + 1 + int(digits)
	if keep >= len(mantissa) {
		return value, nil
	}
	if keep < 0 {
		return 0, nil
	}
	return roundMantissa(mantissa, keep, digits)
}

// roundMantissa rounds an unsigned sequence of decimal digits and parses it
// as an integer coefficient times 10^-digits, including a possible new leading 1.
func roundMantissa(mantissa []byte, keep int, digits int64) (float64, error) {
	var buf [32]byte
	buf[0] = '0'
	coefficient := append(buf[:1], mantissa[:keep]...)
	if mantissa[keep] >= '5' {
		for i := keep; i >= 0; i-- {
			if coefficient[i] != '9' {
				coefficient[i]++
				break
			}
			coefficient[i] = '0'
		}
	}
	text := strconv.AppendInt(append(coefficient, 'e'), -digits, 10)
	return strconv.ParseFloat(convert.BytesToString(text), 64)
}
