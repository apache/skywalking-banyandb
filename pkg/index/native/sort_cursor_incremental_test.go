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
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/convert"
)

func seedIncrementalSortOwner(t *testing.T, segments, docsPerSeg int, merge bool) (*Owner, int64, int64) {
	t.Helper()
	const base = int64(1_700_000_000_000_000_000)
	owner := newTestOwner(t, nil)
	var minTS, maxTS int64
	for segIdx := range segments {
		docs := make([]Document, 0, docsPerSeg)
		for i := range docsPerSeg {
			ordinal := segIdx*docsPerSeg + i
			ts := base + int64(ordinal)*1_000_000
			if minTS == 0 || ts < minTS {
				minTS = ts
			}
			if ts > maxTS {
				maxTS = ts
			}
			status := "skip"
			if ordinal%2 == 0 {
				status = "ok"
			}
			score := int64(ordinal * 7)
			docs = append(docs, Document{
				Identifier: convert.Uint64ToBytes(uint64(ordinal + 1)),
				Timestamp:  ts,
				Fields: []Field{
					{Name: "_series_id", Value: convert.Uint64ToBytes(1), Store: true, Index: true},
					{Name: "status", Value: []byte(status), Index: true},
					{Name: "score", Value: convert.Int64ToBytes(score), Index: true, Sort: true, Ladder: true, LadderKey: score},
				},
			})
		}
		require.NoError(t, owner.Batch(context.Background(), Batch{Documents: docs}))
	}
	if merge && segments > 1 {
		require.NoError(t, owner.forceMergeAll(context.Background()))
	}
	return owner, minTS, maxTS
}

func TestSortCursorFilteredLazySegmentsAndBarrier(t *testing.T) {
	owner, minTS, maxTS := seedIncrementalSortOwner(t, 4, 400, false)
	view, err := owner.Acquire(context.Background())
	require.NoError(t, err)
	defer func() { require.NoError(t, view.Close()) }()
	require.Len(t, view.root.segments, 4)

	tr := &TimeRange{Lower: minTS, Upper: maxTS, IncludesLower: true, IncludesUpper: true}
	for _, desc := range []bool{false, true} {
		t.Run(fmt.Sprintf("timestamp-desc=%t", desc), func(t *testing.T) {
			gate := make(chan struct{})
			var loads []int
			restore := SetSortSegmentHookForTest(func(ctx context.Context, segOrder int, _ uint64, _ uint64) error {
				loads = append(loads, segOrder)
				if segOrder >= 1 {
					select {
					case <-gate:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			})
			defer restore()

			filter := FilterTerms(TermSetRequest{Field: "status", Terms: [][]byte{[]byte("ok")}, Mode: MatchAnyTerm})
			req := SortCursorRequest{
				Selection: TermSetRequest{Scope: QueryScope{SeriesField: "_series_id", SeriesID: convert.Uint64ToBytes(1), TimeRange: tr}},
				Filter:    filter,
				SortField: timestampField,
				Desc:      desc,
				PageSize:  50,
			}
			cursor, cursorErr := view.NewSortCursor(context.Background(), req)
			require.NoError(t, cursorErr)
			defer func() { require.NoError(t, cursor.Close()) }()

			// NewSortCursor must stay lazy and load zero segments upfront.
			require.Empty(t, loads)
			require.Less(t, cursor.RetainedBytes(), uint64(4096), "unopened cursor holds only segment descriptors")

			// First page must return from segment 0 while segments 1..3 stay blocked behind gate.
			page1, pageErr := cursor.NextPage(context.Background())
			require.NoError(t, pageErr)
			require.Len(t, page1, 50)
			require.Equal(t, []int{0}, loads, "later segments must not be activated for page 1")

			// Verify cancellation unblocks a waiter on the later-segment barrier cleanly.
			// Drain the rest of segment 0 (200 matches total = 4 pages of 50), then hit seg 1 with canceled ctx.
			all := append([]SortedHit(nil), page1...)
			for range 3 {
				p, err := cursor.NextPage(context.Background())
				require.NoError(t, err)
				require.Len(t, p, 50)
				all = append(all, p...)
			}
			require.Equal(t, []int{0}, loads, "all 4 pages of segment 0 must finish without touching segment 1")
			require.Empty(t, cursor.ordered.sources[0].run[cursor.ordered.sources[0].position:], "the final returned run must release its rows")
			require.Nil(t, cursor.segments[0].candidates)

			canceledCtx, cancel := context.WithCancel(context.Background())
			cancel()
			_, cancelErr := cursor.NextPage(canceledCtx)
			require.ErrorIs(t, cancelErr, context.Canceled)

			// Release barrier and drain the remaining 3 segments, verifying exact parity.
			close(gate)
			for {
				p, err := cursor.NextPage(context.Background())
				require.NoError(t, err)
				if len(p) == 0 {
					break
				}
				all = append(all, p...)
			}
			require.Equal(t, []int{0, 1, 2, 3}, loads)

			wantHits, err := view.MatchTermsSet(context.Background(), TermSetRequest{
				Field: "status", Terms: [][]byte{[]byte("ok")}, Mode: MatchAnyTerm,
				Scope: QueryScope{SeriesField: "_series_id", SeriesID: convert.Uint64ToBytes(1), TimeRange: tr},
			})
			require.NoError(t, err)
			wantSorted, err := view.SortHits(context.Background(), wantHits, SortRequest{Field: timestampField, Desc: desc})
			require.NoError(t, err)
			require.Len(t, all, len(wantSorted))
			for i := range wantSorted {
				require.Equal(t, wantSorted[i].Identifier, all[i].Identifier, "row %d", i)
				require.Equal(t, wantSorted[i].Timestamp, all[i].Timestamp, "row %d", i)
			}
			require.NoError(t, cursor.Close())
			require.Zero(t, cursor.RetainedBytes())
		})
	}
}

func TestSortCursorMultiPageTrieDescentBoundsVisits(t *testing.T) {
	owner, minTS, maxTS := seedIncrementalSortOwner(t, 4, 1000, true)
	view, err := owner.Acquire(context.Background())
	require.NoError(t, err)
	defer func() { require.NoError(t, view.Close()) }()
	require.Len(t, view.root.segments, 1, "merged fixture must have one segment")

	seg, err := view.segmentAt(0)
	require.NoError(t, err)
	tr := &TimeRange{Lower: minTS, Upper: maxTS, IncludesLower: true, IncludesUpper: true}

	for _, sortField := range []string{timestampField, "score"} {
		for _, desc := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s-desc=%t", sortField, desc), func(t *testing.T) {
				filter := FilterTerms(TermSetRequest{Field: "status", Terms: [][]byte{[]byte("ok")}, Mode: MatchAnyTerm})
				cursor, cursorErr := view.NewSortCursor(context.Background(), SortCursorRequest{
					Selection: TermSetRequest{Scope: QueryScope{SeriesField: "_series_id", SeriesID: convert.Uint64ToBytes(1), TimeRange: tr}},
					Filter:    filter,
					SortField: sortField,
					Desc:      desc,
					PageSize:  20,
				})
				require.NoError(t, cursorErr)
				defer func() { require.NoError(t, cursor.Close()) }()

				for pageNum := range 3 {
					before := seg.handle.reader.VisitDocumentCalls()
					page, pageErr := cursor.NextPage(context.Background())
					require.NoError(t, pageErr)
					require.Len(t, page, 20)
					visits := seg.handle.reader.VisitDocumentCalls() - before
					// 2000 matching docs live in the segment; multi-page trie/ladder
					// descent must decode only a small multiple of pageSize per page.
					require.LessOrEqual(t, visits, int64(120), "page %d visited %d docs instead of using trie descent", pageNum+1, visits)
				}
			})
		}
	}
}

func TestSortCursorCardinalityScalingRetainedState(t *testing.T) {
	scales := []int{4, 16, 40} // 2,000 -> 8,000 -> 20,000 matching docs across segments
	const docsPerSeg = 1000
	peaks := make([]uint64, len(scales))
	for idx, segCount := range scales {
		owner, minTS, maxTS := seedIncrementalSortOwner(t, segCount, docsPerSeg, false)
		view, err := owner.Acquire(context.Background())
		require.NoError(t, err)
		tr := &TimeRange{Lower: minTS, Upper: maxTS, IncludesLower: true, IncludesUpper: true}
		filter := FilterTerms(TermSetRequest{Field: "status", Terms: [][]byte{[]byte("ok")}, Mode: MatchAnyTerm})
		cursor, err := view.NewSortCursor(context.Background(), SortCursorRequest{
			Selection: TermSetRequest{Scope: QueryScope{SeriesField: "_series_id", SeriesID: convert.Uint64ToBytes(1), TimeRange: tr}},
			Filter:    filter,
			SortField: timestampField,
			PageSize:  64,
		})
		require.NoError(t, err)

		var total int
		var peak uint64
		for {
			page, pageErr := cursor.NextPage(context.Background())
			require.NoError(t, pageErr)
			if r := cursor.RetainedBytes(); r > peak {
				peak = r
			}
			if len(page) == 0 {
				break
			}
			total += len(page)
		}
		require.Equal(t, segCount*docsPerSeg/2, total)
		require.NoError(t, cursor.Close())
		require.Zero(t, cursor.RetainedBytes())
		require.NoError(t, view.Close())
		peaks[idx] = peak
		t.Logf("segments=%d matches=%d peak_retained_bytes=%d", segCount, total, peak)
	}
	// A 10x increase in matching cardinality must keep retained cursor state flat
	// (only one active segment bitmap at a time).
	require.LessOrEqual(t, peaks[2], peaks[0]*2+256, "retained cursor state grew linearly with cardinality: %v", peaks)
}
