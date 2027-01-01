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
	"unicode"
	"unicode/utf8"
	"unsafe"
)

const trimBitmapWords = unicode.MaxRune/64 + 1

type trimSet struct {
	bitmap []uint64
	ascii  [2]uint64
	other  [64]rune
	count  int
	space  bool
}

// Each compiled call owns its scratch bitmap. Only expression constants can
// reuse the membership itself, since a ConstColumn can change between batches.
func newTrimKernel(expr *Expression) (FunctionKernel, error) {
	if len(expr.Args) == 1 {
		return func(ctx context.Context, row FunctionRow) error {
			set := trimSet{space: true}
			return set.trim(ctx, row)
		}, nil
	}
	if expressionConstant(expr.Args[1]) {
		var cached *trimSet
		return func(ctx context.Context, row FunctionRow) error {
			if cached == nil {
				if err := row.node.op.reserve(int64(unsafe.Sizeof(trimSet{}))); err != nil {
					return &callReservationError{err}
				}
				set := new(trimSet)
				if err := set.load(ctx, row.node.op, row.StringAt(1), nil); err != nil {
					return err
				}
				cached = set
			}
			return cached.trim(ctx, row)
		}, nil
	}
	var scratch []uint64
	return func(ctx context.Context, row FunctionRow) error {
		var set trimSet
		if err := set.load(ctx, row.node.op, row.StringAt(1), scratch); err != nil {
			return err
		}
		if set.bitmap != nil {
			scratch = set.bitmap
		}
		return set.trim(ctx, row)
	}, nil
}

func (set *trimSet) load(ctx context.Context, op *expressionOperator, chars string, scratch []uint64) error {
	for len(chars) > 0 {
		part, err := validStringChunk(ctx, chars)
		if err != nil {
			return err
		}
		for _, r := range part {
			if err = set.add(op, r, scratch); err != nil {
				return err
			}
		}
		chars = chars[len(part):]
	}
	return nil
}

func (set *trimSet) add(op *expressionOperator, r rune, scratch []uint64) error {
	switch {
	case r < utf8.RuneSelf:
		set.ascii[r/64] |= 1 << (r % 64)
	case set.bitmap != nil:
		set.bitmap[r/64] |= 1 << (r % 64)
	case slices.Contains(set.other[:set.count], r):
		return nil
	case set.count < len(set.other):
		set.other[set.count] = r
		set.count++
	default:
		if err := set.promote(op, scratch); err != nil {
			return err
		}
		set.bitmap[r/64] |= 1 << (r % 64)
	}
	return nil
}

func (set *trimSet) promote(op *expressionOperator, scratch []uint64) error {
	if scratch == nil {
		// Operator scratch stays charged until Close, outside batch payloads.
		if err := op.reserve(trimBitmapWords * 8); err != nil {
			return &callReservationError{err}
		}
		scratch = make([]uint64, trimBitmapWords)
	} else {
		clear(scratch)
	}
	set.bitmap = scratch
	for _, r := range set.other {
		set.bitmap[r/64] |= 1 << (r % 64)
	}
	return nil
}

func (set *trimSet) contains(r rune) bool {
	switch {
	case set.space:
		return unicode.IsSpace(r)
	case r < utf8.RuneSelf:
		return set.ascii[r/64]&(1<<(r%64)) != 0
	case set.bitmap != nil:
		return set.bitmap[r/64]&(1<<(r%64)) != 0
	default:
		return slices.Contains(set.other[:set.count], r)
	}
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
		if !set.contains(r) {
			return s, nil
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

func (set *trimSet) trim(ctx context.Context, row FunctionRow) error {
	s := row.StringAt(0)
	if err := validateText(ctx, s); err != nil {
		return err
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
