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

package native

import (
	"bytes"
	"context"
	"fmt"

	"github.com/apache/skywalking-banyandb/pkg/index/internal/nativeice"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

// sortPostingCache bounds reusable membership posting cursors across the whole
// orderedSortCursor so multi-segment queries keep posting memory O(1) instead
// of multiplying four posting cursors by every live segment.
type sortPostingCache struct {
	postings    [4]sortMembershipPosting
	nextPosting int
}

// sortMembership evaluates postings through its owner's bounded cursor cache.
// Expansion frontiers grow with query operands, never with matching documents.
type sortMembership struct {
	segment    *memorySegment
	cache      *sortPostingCache
	expansions map[*TermSetRequest]*sortExpansion
}
type sortExpansion struct {
	last  [][]byte
	seen  []bool
	count uint64
}

func newSortMembership(segment *memorySegment, cache *sortPostingCache) *sortMembership {
	return &sortMembership{segment: segment, cache: cache}
}

type sortMembershipPosting struct {
	segment *memorySegment
	cursor  *nativeice.TermPostingCursor
	field   string
	term    []byte
}

func (m *sortMembership) contains(ctx context.Context, field string, term []byte, number uint64) (bool, error) {
	return m.cache.contains(ctx, m.segment, field, term, number)
}

func (c *sortPostingCache) contains(ctx context.Context, segment *memorySegment, field string, term []byte, number uint64) (bool, error) {
	for i := range c.postings {
		slot := &c.postings[i]
		if slot.cursor != nil && slot.segment == segment && slot.field == field && bytes.Equal(slot.term, term) {
			return slot.cursor.Contains(ctx, number)
		}
	}
	slot := &c.postings[c.nextPosting]
	c.nextPosting = (c.nextPosting + 1) % len(c.postings)
	if err := query.ReserveAllocationOnce(ctx, slot, uint64(max(cap(slot.term), len(term)))*2+128); err != nil {
		return false, err
	}
	var err error
	if slot.cursor == nil {
		slot.cursor, err = segment.handle.reader.NewTermPostingCursor(ctx, field, term)
	} else {
		err = slot.cursor.ResetReader(ctx, segment.handle.reader, field, term)
	}
	if err != nil {
		slot.segment = nil
		slot.field = ""
		return false, err
	}
	slot.segment, slot.field, slot.term = segment, field, append(slot.term[:0], term...)
	return slot.cursor.Contains(ctx, number)
}

func (m *sortMembership) matches(
	ctx context.Context, request *SortCursorRequest, patterns compiledTermPatterns, filter *compiledPostingFilter, number uint64,
) (bool, error) {
	var matched bool
	var err error
	switch {
	case request.Range != nil:
		matched, err = m.matchRange(ctx, request.Range, number)
	case termSetRequestEmpty(request.Selection):
		matched = true
	default:
		matched, err = m.matchTerms(ctx, &request.Selection, patterns, number)
	}
	if err != nil || !matched {
		return matched, err
	}
	matched, err = m.matchScope(ctx, request.Selection.Scope, number)
	if err != nil || !matched {
		return matched, err
	}
	return m.matchFilter(ctx, filter, number)
}

func (m *sortMembership) matchScope(ctx context.Context, scope QueryScope, number uint64) (bool, error) {
	if scope.SeriesField == "" {
		return true, nil
	}
	series := scope.SeriesIDs
	if len(series) == 0 {
		series = [][]byte{scope.SeriesID}
	}
	for _, id := range series {
		found, err := m.contains(ctx, scope.SeriesField, id, number)
		if err != nil || found {
			return found, err
		}
	}
	return false, nil
}

func (m *sortMembership) matchFilter(ctx context.Context, filter *compiledPostingFilter, number uint64) (bool, error) {
	if filter == nil {
		return true, nil
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	switch filter.filter.kind {
	case filterAll:
		return true, nil
	case filterNone:
		return false, nil
	case filterTerms:
		return m.matchTerms(ctx, &filter.filter.terms, filter.patterns, number)
	case filterRange:
		return m.matchRange(ctx, &filter.filter.rng, number)
	case filterAnd:
		for _, child := range filter.children {
			found, err := m.matchFilter(ctx, child, number)
			if err != nil || !found {
				return found, err
			}
		}
		return true, nil
	case filterOr:
		for _, child := range filter.children {
			found, err := m.matchFilter(ctx, child, number)
			if err != nil || found {
				return found, err
			}
		}
		return false, nil
	case filterNot:
		if len(filter.children) != 1 {
			return false, fmt.Errorf("negation requires one child: %w", ErrInvalidQuery)
		}
		found, err := m.matchFilter(ctx, filter.children[0], number)
		return !found, err
	}
	return false, ErrInvalidQuery
}

func (m *sortMembership) matchTerms(ctx context.Context, request *TermSetRequest, patterns compiledTermPatterns, number uint64) (bool, error) {
	if termSetRequestEmpty(*request) {
		return false, nil
	}
	all := request.Mode == MatchAllTerms
	matched := all
	combine := func(found bool) bool {
		if all {
			matched = matched && found
		} else {
			matched = matched || found
		}
		return matched != all
	}
	for _, term := range request.Terms {
		found, err := m.contains(ctx, request.Field, term, number)
		if err != nil {
			return false, err
		}
		if combine(found) {
			return m.finishTerms(ctx, request.Scope, number, matched)
		}
	}
	operands := len(request.Prefix) + len(patterns)
	state, expansionErr := m.expansion(ctx, request, operands)
	if expansionErr != nil {
		return false, expansionErr
	}
	for operand := 0; operand < operands; operand++ {
		var prefix []byte
		var automaton nativeice.DictionaryAutomaton
		var pattern *wildcardAutomaton
		if operand < len(request.Prefix) {
			prefix = request.Prefix[operand]
		} else {
			pattern = patterns[operand-len(request.Prefix)]
			prefix, automaton = pattern.program.prefix, pattern
		}
		iterator, err := m.segment.handle.reader.NewDictionaryTermIterator(request.Field, automaton, prefix, successor(prefix))
		if err != nil {
			return false, err
		}
		found, walkErr := func() (bool, error) {
			defer func() { _ = iterator.Close() }()
			for {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				term, present, err := iterator.NextKey()
				if pattern != nil && pattern.err != nil {
					return false, pattern.err
				}
				if err != nil || !present {
					return false, err
				}
				if !state.seen[operand] || bytes.Compare(term, state.last[operand]) > 0 {
					if pattern != nil {
						if budgetErr := pattern.expand(&state.count, request.MaxTerms); budgetErr != nil {
							return false, budgetErr
						}
					} else {
						state.count++
						if request.MaxTerms != 0 && state.count > request.MaxTerms {
							return false, ErrQueryLimit
						}
					}
					if reserveErr := query.ReserveAllocationOnce(ctx, &state.last[operand], uint64(max(cap(state.last[operand]), len(term)))*2); reserveErr != nil {
						return false, reserveErr
					}
					state.last[operand] = append(state.last[operand][:0], term...)
					state.seen[operand] = true
				}
				found, err := m.contains(ctx, request.Field, term, number)
				if err != nil || found {
					return found, err
				}
			}
		}()
		if walkErr != nil {
			return false, walkErr
		}
		if combine(found) {
			return m.finishTerms(ctx, request.Scope, number, matched)
		}
	}
	return m.finishTerms(ctx, request.Scope, number, matched)
}

func (m *sortMembership) expansion(ctx context.Context, request *TermSetRequest, operands int) (*sortExpansion, error) {
	if operands == 0 {
		return nil, nil
	}
	if state := m.expansions[request]; state != nil {
		return state, nil
	}
	if err := query.ReserveAllocationOnce(ctx, request, uint64(operands)*32+64); err != nil {
		return nil, err
	}
	if m.expansions == nil {
		m.expansions = make(map[*TermSetRequest]*sortExpansion)
	}
	state := &sortExpansion{last: make([][]byte, operands), seen: make([]bool, operands)}
	m.expansions[request] = state
	return state, nil
}

func (m *sortMembership) finishTerms(ctx context.Context, scope QueryScope, number uint64, matched bool) (bool, error) {
	if !matched {
		return false, nil
	}
	return m.matchScope(ctx, scope, number)
}

func (m *sortMembership) matchRange(ctx context.Context, request *RangeRequest, number uint64) (bool, error) {
	iterator, err := m.segment.handle.reader.NewDictionaryTermIterator(request.Field, nil, request.Lower, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = iterator.Close() }()
	var count uint64
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		term, present, err := iterator.NextKey()
		if err != nil || !present {
			return false, err
		}
		if request.Lower != nil && bytes.Equal(term, request.Lower) && !request.IncludesLower {
			continue
		}
		if request.Upper != nil {
			cmp := bytes.Compare(term, request.Upper)
			if cmp > 0 || (cmp == 0 && !request.IncludesUpper) {
				return false, nil
			}
		}
		count++
		if count > request.MaxTerms {
			return false, ErrQueryLimit
		}
		found, err := m.contains(ctx, request.Field, term, number)
		if err != nil {
			return false, err
		}
		if found {
			return m.matchScope(ctx, request.Scope, number)
		}
	}
}

func (c *sortPostingCache) retainedBytes() uint64 {
	var total uint64
	for _, slot := range c.postings {
		if slot.cursor != nil {
			total += slot.cursor.RetainedBytes() + uint64(cap(slot.term)) + 128
		}
	}
	return total
}

func (c *sortPostingCache) close() error {
	var result error
	for i := range c.postings {
		if c.postings[i].cursor != nil {
			if err := c.postings[i].cursor.Close(); err != nil {
				result = err
			}
			c.postings[i] = sortMembershipPosting{}
		}
	}
	return result
}

func (m *sortMembership) retainedBytes() uint64 {
	var total uint64
	for _, state := range m.expansions {
		total += uint64(cap(state.last))*24 + uint64(cap(state.seen)) + 64
		for _, term := range state.last {
			total += uint64(cap(term))
		}
	}
	return total
}

func (m *sortMembership) close() {
	m.expansions = nil
}
