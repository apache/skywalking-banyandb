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
	"errors"
	"math"
	"sync/atomic"

	"github.com/apache/skywalking-banyandb/pkg/index/internal/nativeice"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

// SortReadHook observes the next ordered dictionary run before reading its postings.
type (
	SortReadHook       func(context.Context, uint64, uint64) error
	sortReadHookHolder struct{ fn SortReadHook }
)

var sortReadHook atomic.Pointer[sortReadHookHolder]

// SetSortReadHookForTest installs a serialized test observer. Ordinals start at zero per segment.
func SetSortReadHookForTest(fn SortReadHook) func() {
	var next *sortReadHookHolder
	if fn != nil {
		next = &sortReadHookHolder{fn: fn}
	}
	previous := sortReadHook.Swap(next)
	return func() { sortReadHook.Store(previous) }
}

type orderedSortCursor struct {
	cursor   *SortCursor
	posting  *nativeice.TermPostingCursor
	sources  []*orderedSortSource
	postings sortPostingCache
}

type orderedSortSource struct {
	owner       *orderedSortCursor
	segment     *sortCursorSegment
	reverse     *nativeice.ReverseDictionaryTermIterator
	membership  *sortMembership
	run         []sortableHit
	position    int
	ordinal     uint64
	termsDone   bool
	missingDone bool
}

func newOrderedSortCursor(cursor *SortCursor) *orderedSortCursor {
	return &orderedSortCursor{cursor: cursor, sources: make([]*orderedSortSource, len(cursor.segments))}
}

func (o *orderedSortCursor) nextPage(ctx context.Context) ([]SortedHit, error) {
	c := o.cursor
	if err := query.ReserveAllocation(ctx, uint64(c.pageSize)*128); err != nil {
		return nil, err
	}
	result := make([]SortedHit, 0, c.pageSize)
	for len(result) < c.pageSize {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := c.ctx.Err(); err != nil {
			return nil, err
		}
		best := -1
		for i := range o.sources {
			seg := &c.segments[i]
			if seg.exhausted {
				o.sources[i] = nil
				continue
			}
			if c.sortField == timestampField && best >= 0 {
				current := o.sources[best].head()
				if !current.missing && topTimeSegmentCannotBeat(seg.segment.handle, current.hit.Timestamp, c.desc) {
					break
				}
			}
			source := o.sources[i]
			if source == nil {
				if h := sortSegmentHook.Load(); h != nil && h.fn != nil {
					if err := h.fn(ctx, i, seg.segmentID, o.retainedBytes()); err != nil {
						return nil, err
					}
				}
				if err := query.ReserveAllocationOnce(ctx, seg, 512); err != nil {
					return nil, err
				}
				source = &orderedSortSource{owner: o, segment: seg, membership: newSortMembership(seg.segment, &o.postings)}
				o.sources[i] = source
				seg.loaded = true
			}
			if err := source.ensureHead(ctx); err != nil {
				return nil, err
			}
			if seg.exhausted {
				continue
			}
			if best < 0 || source.head().less(o.sources[best].head()) {
				best = i
			}
		}
		if best < 0 {
			if err := o.closePostings(); err != nil {
				return nil, err
			}
			break
		}
		source := o.sources[best]
		item := source.run[source.position]
		source.run[source.position] = sortableHit{}
		source.position++
		result = append(result, SortedHit{QueryHit: item.hit, SortValue: item.value, Missing: item.missing})
	}
	return result, nil
}

func (s *orderedSortSource) head() sortableHit { return s.run[s.position] }

func (s *orderedSortSource) ensureHead(ctx context.Context) error {
	if s.position < len(s.run) || s.segment.exhausted {
		return nil
	}
	s.run = s.run[:0]
	s.position = 0
	c := s.owner.cursor
	for !s.termsDone {
		term, present, err := s.nextTerm(ctx)
		if err != nil {
			return err
		}
		if !present {
			s.termsDone = true
			break
		}
		if h := sortReadHook.Load(); h != nil && h.fn != nil {
			if err = h.fn(ctx, s.segment.segmentID, s.ordinal); err != nil {
				return err
			}
		}
		s.ordinal++
		// Share one sort-term posting cursor across segments because ensureHead
		// drains a term's postings completely before advancing another source.
		if s.owner.posting == nil {
			s.owner.posting, err = s.segment.segment.handle.reader.NewTermPostingCursor(ctx, c.sortField, term)
		} else {
			err = s.owner.posting.ResetReader(ctx, s.segment.segment.handle.reader, c.sortField, term)
		}
		if err != nil {
			return err
		}
		for {
			number, ok, nextErr := s.owner.posting.Next(ctx)
			if nextErr != nil {
				return nextErr
			}
			if !ok {
				break
			}
			if err = s.offer(ctx, number, term, false); err != nil {
				return err
			}
		}
		if len(s.run) > 0 {
			sortSortableHits(s.run)
			return nil
		}
	}
	if !s.missingDone {
		s.missingDone = true
		// Missing sort values form one final equal-key run. A timestamp range excludes it outright.
		if c.sortField != timestampField || c.timeRange == nil {
			for number := uint64(0); number < s.segment.segment.handle.count; number++ {
				if err := s.offer(ctx, number, nil, true); err != nil {
					return err
				}
			}
		}
		if len(s.run) > 0 {
			sortSortableHits(s.run)
			return nil
		}
	}
	s.segment.exhausted = true
	return s.close()
}

func (s *orderedSortSource) offer(ctx context.Context, number uint64, term []byte, missing bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, deleted := s.segment.segment.deleted[number]; deleted {
		return nil
	}
	c := s.owner.cursor
	if missing {
		present, presenceErr := s.segment.segment.handle.reader.DocumentHasValuesContext(ctx, c.sortField, number)
		if presenceErr != nil || present {
			return presenceErr
		}
	}
	matches, err := s.membership.matches(ctx, &c.request, c.patterns, c.filter, number)
	if err != nil || !matches {
		return err
	}
	hit, value, isMissing, err := c.project(ctx, s.segment.segmentID, s.segment.segment, number, false)
	if errors.Is(err, errSkipSortCandidate) {
		return nil
	}
	if err != nil {
		return err
	}
	if isMissing != missing || (!missing && !bytes.Equal(term, value)) {
		return nil
	}
	if len(s.run) == cap(s.run) {
		capacity := max(8, 2*cap(s.run))
		if err = query.ReserveAllocationOnce(ctx, &s.run, uint64(capacity)*256); err != nil {
			return err
		}
		grown := make([]sortableHit, len(s.run), capacity)
		copy(grown, s.run)
		s.run = grown
	}
	s.run = append(s.run, sortableHit{hit: hit, value: value, missing: isMissing, desc: c.desc})
	return nil
}

func (s *orderedSortSource) nextTerm(ctx context.Context) ([]byte, bool, error) {
	c := s.owner.cursor
	var lower, upper []byte
	if len(c.request.SortValuePrefix) > 0 {
		lower = c.request.SortValuePrefix
		upper = successor(lower)
	}
	if c.sortField == timestampField {
		lower = nativeice.EncodePrefixCodedInt64(math.MinInt64)
		upper = []byte{0x21}
		if c.timeRange != nil {
			lower = nativeice.EncodePrefixCodedInt64(c.timeRange.Lower)
			upper = successor(nativeice.EncodePrefixCodedInt64(c.timeRange.Upper))
		}
	}

	if s.reverse == nil {
		iterator, err := s.segment.segment.handle.reader.NewOrderedDictionaryTermIterator(ctx, c.sortField, lower, upper, c.desc)
		if err != nil {
			return nil, false, err
		}
		s.reverse = iterator
	}
	return s.reverse.NextKey(ctx)
}

func (o *orderedSortCursor) retainedBytes() uint64 {
	bytes := uint64(cap(o.sources))*8 + uint64(cap(o.cursor.segments))*96 + uint64(len(o.cursor.segIndexByID))*32
	if o.posting != nil {
		bytes += o.posting.RetainedBytes()
	}
	bytes += o.postings.retainedBytes()
	for _, s := range o.sources {
		if s == nil || s.segment.exhausted {
			continue
		}
		bytes += 512 + uint64(cap(s.run))*128
		bytes += s.membership.retainedBytes()
		if s.reverse != nil {
			bytes += s.reverse.RetainedBytes()
		}
		for _, item := range s.run {
			bytes += uint64(len(item.value) + len(item.hit.Identifier) + len(item.hit.SeriesID))
		}
	}
	return bytes
}

func (s *orderedSortSource) close() error {
	s.run = nil
	var errs []error
	if s.reverse != nil {
		errs = append(errs, s.reverse.Close())
		s.reverse = nil
	}
	if s.membership != nil {
		s.membership.close()
	}
	return errors.Join(errs...)
}

func (o *orderedSortCursor) closePostings() error {
	var errs []error
	if o.posting != nil {
		errs = append(errs, o.posting.Close())
		o.posting = nil
	}
	errs = append(errs, o.postings.close())
	return errors.Join(errs...)
}

func (o *orderedSortCursor) close() error {
	var errs []error
	for _, s := range o.sources {
		if s != nil {
			errs = append(errs, s.close())
		}
	}
	errs = append(errs, o.closePostings())
	o.sources = nil
	return errors.Join(errs...)
}
