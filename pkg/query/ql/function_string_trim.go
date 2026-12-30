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
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

type trimSet struct {
	overflow string
	ascii    [2]uint64
	other    [64]rune
	count    int
	space    bool
}

func (set *trimSet) load(ctx context.Context, chars string) error {
	for len(chars) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		part := stringChunk(chars)
		for i, r := range part {
			switch {
			case r < utf8.RuneSelf:
				set.ascii[r/64] |= 1 << (r % 64)
			case set.count < len(set.other):
				set.other[set.count] = r
				set.count++
			default:
				// Borrow the rest of a large cutset instead of allocating a map.
				set.overflow = chars[i:]
				return nil
			}
		}
		chars = chars[len(part):]
	}
	return nil
}

func (set *trimSet) contains(ctx context.Context, r rune) (bool, error) {
	switch {
	case set.space:
		return unicode.IsSpace(r), nil
	case r < utf8.RuneSelf:
		if set.ascii[r/64]&(1<<(r%64)) != 0 {
			return true, nil
		}
	case slices.Contains(set.other[:set.count], r):
		return true, nil
	}
	for rest := set.overflow; len(rest) > 0; {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		part := stringChunk(rest)
		if strings.ContainsRune(part, r) {
			return true, nil
		}
		rest = rest[len(part):]
	}
	return false, nil
}

func (set *trimSet) trimSide(ctx context.Context, s string, right bool) (string, error) {
	scanned := 0
	for len(s) > 0 {
		if scanned >= stringChunkSize {
			if err := ctx.Err(); err != nil {
				return "", err
			}
			scanned = 0
		}
		var r rune
		var width int
		if right {
			r, width = utf8.DecodeLastRuneInString(s)
		} else {
			r, width = utf8.DecodeRuneInString(s)
		}
		remove, err := set.contains(ctx, r)
		if err != nil || !remove {
			return s, err
		}
		if right {
			s = s[:len(s)-width]
		} else {
			s = s[width:]
		}
		scanned += width
	}
	return s, nil
}

func stringTrim(ctx context.Context, row FunctionRow) error {
	s := row.StringAt(0)
	if err := validateText(ctx, s); err != nil {
		return err
	}
	set := trimSet{space: row.Len() == 1}
	if !set.space {
		chars := row.StringAt(1)
		if err := validateText(ctx, chars); err != nil {
			return err
		}
		if err := set.load(ctx, chars); err != nil {
			return err
		}
	}
	s, err := set.trimSide(ctx, s, false)
	if err != nil {
		return err
	}
	s, err = set.trimSide(ctx, s, true)
	if err != nil {
		return err
	}
	return setSubstring(ctx, row, s)
}
