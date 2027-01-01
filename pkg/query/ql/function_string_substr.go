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
)

// Only signs around a literal or bound parameter are known here. Other
// expressions retain their normal evaluation order, including skipped arms.
func validateSubstrLength(args []*Expression) error {
	if len(args) < 3 {
		return nil
	}
	arg := args[2]
	negate, hasMinus := false, false
	for arg.Op == "negate" || arg.Op == "positive" {
		if arg.Op == "negate" {
			negate = !negate
			hasMinus = true
		}
		arg = arg.Args[0]
	}
	if arg.Op != "literal" || arg.Literal.Null {
		return nil
	}
	return checkSignedLength(arg.Literal.Int64, negate, hasMinus)
}

func checkSignedLength(length int64, negate, hasMinus bool) error {
	// Even two negations overflow on the inner operation for MinInt64.
	if hasMinus && length == math.MinInt64 {
		return expressionError("SUBSTR length overflows INT")
	}
	if negate {
		length = -length
	}
	if length < 0 {
		return expressionError("SUBSTR length must not be negative")
	}
	return nil
}

func stringSubstr(ctx context.Context, row FunctionRow) error {
	s := row.StringAt(0)
	if err := validateText(ctx, s); err != nil {
		return err
	}
	start := row.Int64(1)
	length := int64(math.MaxInt64)
	if row.Len() == 3 {
		length = row.Int64(2)
		if length < 0 {
			return expressionError("SUBSTR length must not be negative")
		}
		// Only add a nonnegative length to a nonpositive start. For positive
		// starts consume the prefix and length separately to avoid overflow.
		if start <= 0 {
			length = max(start+length, 1) - 1
		}
	}
	if length == 0 {
		row.SetString("")
		return nil
	}
	offset, err := runeOffset(ctx, s, max(start, 1)-1)
	if err != nil {
		return err
	}
	s = s[offset:]
	end, err := runeOffset(ctx, s, length)
	if err != nil {
		return err
	}
	return setSubstring(ctx, row, s[:end])
}

// runeOffset returns the byte boundary after at most count code points.
func runeOffset(ctx context.Context, s string, count int64) (int, error) {
	if count >= int64(len(s)) {
		return len(s), nil
	}
	offset := 0
	for count > 0 && offset < len(s) {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		part := stringChunk(s[offset:])
		for i := range part {
			if count == 0 {
				return offset + i, nil
			}
			count--
		}
		offset += len(part)
	}
	return offset, nil
}
