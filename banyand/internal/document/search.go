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

// indexSegmentSearch is the state of one index-mode query's search over its segments, which the
// caller must supply newest first (see SearchIndexSegments for the full contract).
// It decides which segment the search can skip and when it can stop, for the two kinds of limit
// that let it: a time-ordered limit prunes the segments that lie beyond the rows already kept, and
// a limit without an order stops once the newer segments hold enough.
type indexSegmentSearch struct {
	order *index.OrderBy
	// kept holds the timestamps of the rows the time-limited searches kept: they are final because each came from a
	// segment search that applied shadowing against every newer segment.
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

// newIndexSegmentSearch returns the limit state for a query with limit (0 means unlimited) and order.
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
// It applies only to time-ordered limited searches: kept must hold timestamps of final rows from newer segments (their
// searches applied shadowing), and rng must be the segment's half-open [Start, End) time range. Skipping a segment only
// skips searching its rows; shadowedByNewer still checks it for older segments through segments[:i].
func (s *indexSegmentSearch) skips(rng timestamp.TimeRange) bool {
	return s.timeLimited && segmentCannotBeatKept(rng, s.kept, s.limit, s.order.Sort == modelv1.Sort_SORT_DESC)
}

// record notes the rows one segment's search kept when that search applied Limit and IsShadowed, and reports that the
// segments older than it need not be searched. For an unordered limit every kept row is unshadowed, so once newer
// segments have supplied limit rows an older segment can only add rows beyond the limit. It always returns false for
// searches that did not apply the limit and for ordered limits, where an older segment may still hold better-ranked
// rows.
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
// It is called only for limited searches; unorderedRows stays below limit because record stops the loop at the limit.
func (s *indexSegmentSearch) limitFor() int {
	if s.unordered {
		return s.limit - s.unorderedRows
	}
	return s.limit
}

// SearchIndexSegments searches the segments of an index-mode document query and returns the
// per-segment rows for the caller to merge in query order. It is host-neutral apart from the
// legacy index-mode identity and subject layout, and callers must satisfy this contract:
//
//   - Segment order: segments must be ordered newest first, with every segment in segments[:i]
//     newer than segments[i], as storage.TSDB.SelectSegments returns them. The helpers never sort
//     the slice. If an older segment precedes a newer one, the older copy shadows the newer copy
//     instead of the reverse, and time-ordered pruning may skip a segment that can still rank.
//   - Identity: a row's document identity is its series identifier: SeriesList[j].ID in results
//     and the serialized identifier bytes (_id) passed to shadowedByNewer, which for an
//     index-mode measure is the marshaled subject plus entity values. A segment holds at most one
//     live document per identity (native upsert is last-writer-wins); the same identity may exist
//     in several segments, where the newer segment's copy shadows the older one.
//   - Query scope and shadowing: order must equal opts.Order (nil when unordered); it decides the
//     limit and pruning state while opts.Order is passed to the segment search. opts carries the
//     subject (opts.Subject, matched on the legacy subject field), TimeRange, Criteria, Fields,
//     PatternRequests, projection and order used for every segment, without a per-segment Limit or
//     IsShadowed; this function sets those fields on the per-segment copies when limit > 0. With
//     limit <= 0 each segment returns every matching row and this function drops rows whose
//     Series.ID was already returned by a newer segment. With limit > 0 each segment receives
//     Limit and an IsShadowed check that asks every
//     newer segment (segments[:i]) via ExistingIdentifiers, so the engine returns at most that
//     many rows that no newer segment returns for the same query scope: a newer segment's copy
//     shadows an older copy only when it matches the same subject/time range/criteria/patterns.
//     The shadow check includes newer segments skipped by time pruning, because a skipped segment
//     still shadows older segments. When the engine does not apply its limited strategy (for
//     example an order shape without a supported limited strategy), LimitApplied is false and
//     this function falls back to dropping rows whose Series.ID a newer segment returned, just
//     like the unlimited path. Shadowing compares identities only and never timestamps or
//     versions.
//   - Limits and time-range pruning: with a time-ordered limit, rows kept from newer segments are
//     final and older segments whose half-open time range cannot beat the limit-th kept timestamp
//     are skipped (segmentCannotBeatKept); with a limit and no order, the search stops once newer
//     segments have supplied limit unshadowed rows. When the engine applies an ordered limit,
//     each segment supplies its own first limit surviving rows; this function does not apply the
//     final global limit or offset, and the caller merges and ranks the per-segment results.
//   - Result ordering: results contains one *SegResult per searched segment that kept at least
//     one row, in the input newest-first segment order, with SegResult.I at 0. Rows within a
//     SegResult are in the segment search's order (query order when order is set and supported by
//     the engine, otherwise storage order), and SortedValues, when non-nil, is aligned row by row
//     with SeriesList as the key SegResultHeap uses to merge across segments. This function does
//     not globally sort or merge rows itself.
//   - Versions: these helpers do not compare versions. Each row's Timestamps, Versions,
//     TimestampSet and VersionSet are carried through untouched from storage. The legacy
//     index-mode host resolves duplicates across segments by newer-segment shadowing (the newer
//     segment wins regardless of version) and within a segment by last-writer-wins upsert. The
//     future DocumentIndex host must apply the design's higher-version-wins rule for the same
//     document ID and timestamp in its own read-side result merge, when combining the per-segment
//     results and, for distributed queries, the merged shard results into documents (the
//     DocumentIndex counterpart of measure's scan merge, which compares versions for duplicate
//     series/timestamp rows): for duplicate rows of one identity at the same timestamp, keep the
//     row with the greater Version. That rule belongs to the host's merge, not to these helpers
//     (see docs/design/0.13.0/document-index/README.md sections 3, 4.3 and 4.4).
//
// On success only segments with at least one surviving row appear, in the input order. Callers
// own any segment references and are responsible for merging the results and releasing them.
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

// shadowedByNewer returns the check an index-mode search runs on its candidates: which identifiers a
// newer segment already returns for the same query, so the segment's row is the one that stands
// and the older one is dropped.
//
// newer must contain only segments newer than the one being searched (newest first, whether or not
// they were searched, since a skipped segment still shadows older ones). opts must be the query
// options carrying the same TimeRange, Criteria, Fields and PatternRequests as the segment being
// searched; ExistingIdentifiers matches the exact identifier bytes, in which the legacy layout
// encodes the subject, within that query scope. A copy a newer segment holds but the query
// excludes does not shadow. The check compares identity only; it does not compare timestamps or
// versions (see SearchIndexSegments for where a DocumentIndex host applies higher-version-wins).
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
// timestamps. kept holds timestamps of final rows from newer segments (their searches applied shadowing), so an older
// duplicate cannot displace them, and desc selects descending (largest first) time order. rng must be the segment's
// half-open [Start, End) time range, so every row timestamp t it holds satisfies Start <= t < End; a timestamp equal to
// the limit-th threshold may still displace that row, so only a strictly worse range is pruned. It compares timestamps
// only and does not consider versions.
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
