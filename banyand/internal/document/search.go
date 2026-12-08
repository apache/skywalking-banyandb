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

package document

import (
	"context"
	"sort"

	"github.com/apache/skywalking-banyandb/api/common"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

// indexSegmentSearch is the state of one index-mode query's search over its segments, newest first.
// It decides which segment the search can skip and when it can stop, for the two kinds of limit
// that let it: a time-ordered limit prunes the segments that lie beyond the rows already kept, and
// a limit without an order stops once the newer segments hold enough.
type indexSegmentSearch struct {
	order *index.OrderBy
	// kept holds the timestamps of the rows the time-limited searches kept: they are final, since newer segments already
	// dropped what they shadow.
	kept []int64
	// limit is the query's limit, 0 when it has none.
	limit int
	// unorderedRows counts the rows the unordered limited searches kept so far.
	unorderedRows int
	// timeLimited is a limit ordered by time: only a time order ranks by the rows' timestamps, which is what lets a segment's
	// time range prune it, where an index order ranks by a tag value that a segment's time range says nothing about.
	timeLimited bool
	// unordered is a limit without an order, which accepts any rows.
	unordered bool
}

func newIndexSegmentSearch(limit int, order *index.OrderBy) *indexSegmentSearch {
	limited := limit > 0
	return &indexSegmentSearch{
		order:       order,
		limit:       limit,
		timeLimited: limited && order != nil && order.Type == index.OrderByTypeTime,
		unordered:   limited && order == nil,
	}
}

// skips reports that no row of a segment spanning rng can rank inside the rows already kept, so it need not be searched.
func (s *indexSegmentSearch) skips(rng timestamp.TimeRange) bool {
	return s.timeLimited && segmentCannotBeatKept(rng, s.kept, s.limit, s.order.Sort == modelv1.Sort_SORT_DESC)
}

// record notes the rows one segment's search kept, and reports that the segments older than it need not be searched: an
// unordered limit accepts any rows, every row kept so far is unshadowed, and an older segment can only add rows.
func (s *indexSegmentSearch) record(sr *SegResult) (done bool) {
	if !sr.LimitApplied {
		return false
	}
	if s.timeLimited {
		s.kept = append(s.kept, sr.Timestamps...)
	}
	if s.unordered {
		s.unorderedRows += len(sr.SeriesList)
		return s.unorderedRows >= s.limit
	}
	return false
}

// limitFor is the limit to ask the next segment for. An ordered limit asks every segment for its own first rows, which the
// merge then ranks; an unordered limit accepts any rows, so a segment only has to supply what the newer ones left missing.
func (s *indexSegmentSearch) limitFor() int {
	if s.unordered {
		return s.limit - s.unorderedRows
	}
	return s.limit
}

// SearchIndexSegments searches the segments of an index-mode query, newest first, and returns the rows of each segment
// that kept any. A query with a limit asks each segment for only its first rows that no newer segment shadows; a query
// without one asks for every row and drops the series a newer segment already returned.
func SearchIndexSegments[T storage.TSTable, O any](ctx context.Context, segments []storage.Segment[T, O],
	limit int, order *index.OrderBy, opts storage.IndexSearchOpts,
) ([]*SegResult, error) {
	seriesFilter := make(map[common.SeriesID]struct{})
	limited := limit > 0
	search := newIndexSegmentSearch(limit, order)
	existing := opts // what a newer segment is asked: the same subject, time range, criteria and patterns
	var results []*SegResult
	for i := range segments {
		if search.skips(segments[i].GetTimeRange()) {
			continue
		}
		segOpts := opts
		if limited {
			// The search returns only the first Limit rows that no newer segment shadows, in the query's order, so a
			// series a newer segment holds cannot take a place in the limit.
			segOpts.Limit = search.limitFor()
			segOpts.IsShadowed = shadowedByNewer(segments[:i], existing)
		}
		sr := &SegResult{}
		var err error
		sr.SeriesData, sr.SortedValues, err = segments[i].IndexDB().SearchWithoutSeries(ctx, segOpts)
		if err != nil {
			return nil, err
		}
		for j := 0; j < len(sr.SeriesList) && !sr.LimitApplied; j++ {
			if _, seen := seriesFilter[sr.SeriesList[j].ID]; seen {
				sr.Remove(j)
				j--
				continue
			}
			seriesFilter[sr.SeriesList[j].ID] = struct{}{}
		}
		if len(sr.SeriesList) < 1 {
			continue
		}
		results = append(results, sr)
		if search.record(sr) {
			break
		}
	}
	return results, nil
}

// shadowedByNewer returns the check an index-mode search runs on its candidates: which identifiers a newer segment
// already holds for the same query, so that the segment's row is the one that stands and the older one is dropped.
func shadowedByNewer[T storage.TSTable, O any](newer []storage.Segment[T, O],
	opts storage.IndexSearchOpts,
) func(context.Context, [][]byte) (map[string]struct{}, error) {
	return func(ctx context.Context, identifiers [][]byte) (map[string]struct{}, error) {
		shadowed := make(map[string]struct{})
		remaining := identifiers
		for i := range newer {
			if len(remaining) == 0 {
				break
			}
			found, err := newer[i].IndexDB().ExistingIdentifiers(ctx, remaining, opts)
			if err != nil {
				return nil, err
			}
			if len(found) == 0 {
				continue
			}
			next := remaining[:0:0]
			for _, id := range remaining {
				if _, ok := found[string(id)]; ok {
					shadowed[string(id)] = struct{}{}
				} else {
					next = append(next, id)
				}
			}
			remaining = next
		}
		return shadowed, nil
	}
}

// segmentCannotBeatKept reports that no row of a segment spanning rng can rank inside the first limit of the kept
// timestamps: they are final (newer segments already dropped what they shadow), and a segment lies entirely beyond the
// limit-th one. A tie at the limit-th timestamp may still displace it, so only a strictly worse range is pruned.
func segmentCannotBeatKept(rng timestamp.TimeRange, kept []int64, limit int, desc bool) bool {
	if len(kept) < limit {
		return false
	}
	sorted := make([]int64, len(kept))
	copy(sorted, kept)
	sort.Slice(sorted, func(i, j int) bool {
		if desc {
			return sorted[i] > sorted[j]
		}
		return sorted[i] < sorted[j]
	})
	threshold := sorted[limit-1]
	if desc {
		return rng.End.UnixNano() <= threshold
	}
	return rng.Start.UnixNano() > threshold
}
