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
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/index/internal/nativeice"
	"github.com/apache/skywalking-banyandb/pkg/query"
)

func TestIndexedSortCursorBoundedFirstPage(t *testing.T) {
	// The smallest population sets each ordering's retained-bytes baseline for the larger ones.
	baselines := make(map[string]uint64)
	for _, rows := range []int{1000, 10000, 100000} {
		t.Run(fmt.Sprintf("rows=%d", rows), func(t *testing.T) {
			// Cursors only read, so every ordering shares one seeded owner.
			owner, begin, end := seedIncrementalSortOwner(t, 1, rows, false)
			for _, field := range []string{"score", timestampField} {
				for _, desc := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/desc=%v", field, desc), func(t *testing.T) {
						view, err := owner.Acquire(context.Background())
						require.NoError(t, err)
						defer func() { require.NoError(t, view.Close()) }()
						request := SortCursorRequest{
							Selection: TermSetRequest{Scope: QueryScope{TimeRange: &TimeRange{Lower: begin, Upper: end, IncludesLower: true, IncludesUpper: true}}},
							Filter:    FilterTerms(TermSetRequest{Field: "status", Terms: [][]byte{[]byte("ok")}, Mode: MatchAnyTerm}),
							SortField: field, IndexedSortValues: true, Desc: desc, PageSize: 64,
						}
						cursor, err := view.NewSortCursor(context.Background(), request)
						require.NoError(t, err)
						defer func() { require.NoError(t, cursor.Close()) }()
						visits := uint64(0)
						stop := SetSortReadHookForTest(func(_ context.Context, _ uint64, ordinal uint64) error {
							visits++
							if ordinal >= 128 {
								return fmt.Errorf("next posting run crossed first-page barrier")
							}
							return nil
						})
						page, err := cursor.NextPage(context.Background())
						stop()
						require.NoError(t, err)
						require.Len(t, page, 64)
						require.LessOrEqual(t, visits, uint64(128))
						expected := 0
						if desc {
							expected = rows - 2
						}
						for _, hit := range page {
							require.Equal(t, convert.Uint64ToBytes(uint64(expected+1)), hit.Identifier)
							if desc {
								expected -= 2
							} else {
								expected += 2
							}
						}
						retained := cursor.RetainedBytes()
						baselineKey := fmt.Sprintf("%s/desc=%v", field, desc)
						if baselines[baselineKey] == 0 {
							baselines[baselineKey] = retained
						}
						require.LessOrEqual(t, retained, baselines[baselineKey]+(32<<10), "fixed source count must not retain matching population")
						for _, seg := range cursor.segments {
							require.Nil(t, seg.candidates)
						}
					})
				}
			}
		})
	}
}

func TestIndexedSortCursorTieRepeatMissingAndBooleanFilter(t *testing.T) {
	owner := newTestOwner(t, nil)
	const base = int64(1700000000000000000)
	for segment := range 3 {
		var docs []Document
		for i := range 80 {
			ordinal := segment*80 + i
			fields := []Field{{Name: "status", Value: []byte(fmt.Sprintf("%d", ordinal%3)), Index: true}}
			if ordinal%7 != 0 {
				fields = append(fields, Field{Name: "score", Value: []byte(fmt.Sprintf("%02d", ordinal%11)), Index: true, Sort: true})
				if ordinal%2 == 0 {
					fields = append(fields, Field{Name: "score", Value: []byte("99"), Index: true, Sort: true})
				}
			}
			docs = append(docs, Document{Identifier: []byte(fmt.Sprintf("id-%03d", 239-ordinal)), Timestamp: base + int64(ordinal), Fields: fields})
		}
		require.NoError(t, owner.Batch(context.Background(), Batch{Documents: docs}))
	}
	view, err := owner.Acquire(context.Background())
	require.NoError(t, err)
	defer func() { require.NoError(t, view.Close()) }()
	filter := AnyOf(FilterTerms(TermSetRequest{Field: "status", Terms: [][]byte{[]byte("1")}, Mode: MatchAnyTerm}), NotOf(
		FilterTerms(TermSetRequest{Field: "status", Terms: [][]byte{[]byte("0"), []byte("1")}, Mode: MatchAnyTerm})))
	for _, desc := range []bool{false, true} {
		request := SortCursorRequest{SortField: "score", Filter: filter, Desc: desc, PageSize: 13}
		want := drainCursor(t, view, request, 100)
		request.IndexedSortValues = true
		got := drainCursor(t, view, request, 100)
		requireSameSortedHits(t, want, got, fmt.Sprintf("desc=%v", desc))
		require.Len(t, got, 160)
	}
}

func TestIndexedSortCursorCancellationAtNextRun(t *testing.T) {
	owner, begin, end := seedIncrementalSortOwner(t, 1, 2000, false)
	view, err := owner.Acquire(context.Background())
	require.NoError(t, err)
	defer func() { require.NoError(t, view.Close()) }()
	cursor, err := view.NewSortCursor(context.Background(), SortCursorRequest{
		Selection: TermSetRequest{Scope: QueryScope{TimeRange: &TimeRange{Lower: begin, Upper: end, IncludesLower: true, IncludesUpper: true}}},
		SortField: "score", IndexedSortValues: true, PageSize: 64,
	})
	require.NoError(t, err)
	reached := make(chan struct{})
	stop := SetSortReadHookForTest(func(ctx context.Context, _ uint64, ordinal uint64) error {
		if ordinal == 64 {
			close(reached)
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	})
	defer stop()
	page, err := cursor.NextPage(context.Background())
	require.NoError(t, err)
	require.Len(t, page, 64)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, nextErr := cursor.NextPage(ctx); done <- nextErr }()
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("next run was not reached")
	}
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.NoError(t, cursor.Close())
	require.Zero(t, cursor.RetainedBytes())
}

func TestIndexedSortCursorNumericPrefixAndPredicateParity(t *testing.T) {
	owner := newTestOwner(t, nil)
	var docs []Document
	for i := 0; i < 40; i++ {
		fields := []Field{{Name: "status", Value: []byte(fmt.Sprintf("status-%d", i%4)), Index: true}}
		if i%7 != 0 {
			for _, value := range []int64{int64(i%11) - 7, int64(i%11) + 30} {
				terms := []Term{{Value: []byte(fmt.Sprintf("%d", value)), Frequency: 1}}
				for shift := uint(0); shift <= 60; shift += 4 {
					terms = append(terms, Term{Value: nativeice.EncodePrefixCodedInt64Shift(value, shift), Frequency: 1})
				}
				fields = append(fields, Field{Name: "score", Value: nativeice.EncodePrefixCodedInt64(value), Terms: terms, Index: true, Sort: true})
			}
		}
		docs = append(docs, Document{Identifier: []byte(fmt.Sprintf("id-%03d", 39-i)), Timestamp: int64(1700000000000000000 + i), Fields: fields})
	}
	require.NoError(t, owner.Batch(context.Background(), Batch{Documents: docs}))
	view, err := owner.Acquire(context.Background())
	require.NoError(t, err)
	defer func() { require.NoError(t, view.Close()) }()
	filters := []*PostingFilter{
		MatchAll(),
		FilterTerms(TermSetRequest{Field: "status", Prefix: [][]byte{[]byte("status-1"), []byte("status-2")}, Mode: MatchAnyTerm, MaxTerms: 8}),
		FilterTerms(TermSetRequest{Field: "status", Wildcard: [][]byte{[]byte("status-?")}, Mode: MatchAnyTerm, MaxTerms: 8}),
		FilterRanges(RangeRequest{Field: "status", Lower: []byte("status-1"), Upper: []byte("status-3"), IncludesLower: false, IncludesUpper: true, MaxTerms: 8}),
	}
	for i, filter := range filters {
		for _, desc := range []bool{false, true} {
			request := SortCursorRequest{SortField: "score", Filter: filter, Desc: desc, PageSize: 3}
			want := drainCursor(t, view, request, 100)
			request.IndexedSortValues = true
			request.SortValuePrefix = []byte{0x20}
			got := drainCursor(t, view, request, 100)
			requireSameSortedHits(t, want, got, fmt.Sprintf("filter=%d desc=%v", i, desc))
		}
	}
}

func TestIndexedSortCursorFullDrainFixedBudget(t *testing.T) {
	t.Parallel()
	const rows = 100000
	owner, _, _ := seedIncrementalSortOwner(t, 1, rows, false)
	view, err := owner.Acquire(context.Background())
	require.NoError(t, err)
	defer func() { require.NoError(t, view.Close()) }()
	for _, descending := range []bool{false, true} {
		t.Run(fmt.Sprintf("descending=%v", descending), func(t *testing.T) {
			cursor, openErr := view.NewSortCursor(context.Background(), SortCursorRequest{
				SortField: "score", IndexedSortValues: true, Desc: descending, PageSize: 64,
			})
			require.NoError(t, openErr)
			defer func() { require.NoError(t, cursor.Close()) }()
			total := 0
			for {
				var charged int64
				ctx, scope := query.WithAllocationScope(context.Background(), func(size int64) error {
					if charged+size > 2<<20 {
						return fmt.Errorf("fixed pull budget exceeded: %d", charged+size)
					}
					charged += size
					return nil
				}, func(size int64) { charged -= size })
				page, pageErr := cursor.NextPage(ctx)
				require.NoError(t, scope.Close())
				require.Zero(t, charged)
				require.NoError(t, pageErr, "after %d rows", total)
				for _, hit := range page {
					ordinal := total
					if descending {
						ordinal = rows - 1 - total
					}
					require.Equal(t, convert.Uint64ToBytes(uint64(ordinal+1)), hit.Identifier)
					total++
				}
				if len(page) == 0 {
					break
				}
			}
			require.Equal(t, rows, total)
		})
	}
}

func TestIndexedSortCursorManySegmentsBoundedRetainedBytes(t *testing.T) {
	const (
		segments       = 32
		docsPerSegment = 128
		seriesCount    = 17
		baseTS         = int64(1700000000000000000)
	)
	owner, err := NewOwner(OwnerOptions{Lease: testLease{}, Path: t.TempDir(), CompactionThreshold: -1})
	require.NoError(t, err)
	defer func() { require.NoError(t, owner.Close()) }()

	seriesIDs := make([][]byte, seriesCount)
	for i := range seriesIDs {
		seriesIDs[i] = convert.Uint64ToBytes(uint64(i + 1))
	}
	for seg := range segments {
		docs := make([]Document, docsPerSegment)
		for i := range docsPerSegment {
			ordinal := seg*docsPerSegment + i
			score := nativeice.EncodePrefixCodedInt64(int64(ordinal))
			docs[i] = Document{
				Identifier: convert.Uint64ToBytes(uint64(ordinal + 1)),
				Timestamp:  baseTS + int64(ordinal),
				Fields: []Field{
					{Name: "_series_id", Value: seriesIDs[ordinal%seriesCount], Index: true, Store: true},
					{Name: "duration", Value: score, Index: true, Sort: true},
				},
			}
		}
		require.NoError(t, owner.Batch(context.Background(), Batch{Documents: docs}))
	}

	view, err := owner.Acquire(context.Background())
	require.NoError(t, err)
	defer func() { require.NoError(t, view.Close()) }()

	cursor, err := view.NewSortCursor(context.Background(), SortCursorRequest{
		Selection: TermSetRequest{
			Scope: QueryScope{
				SeriesField: "_series_id",
				SeriesIDs:   seriesIDs,
				TimeRange:   &TimeRange{Lower: baseTS, Upper: baseTS + segments*docsPerSegment, IncludesLower: true, IncludesUpper: true},
			},
		},
		SortField:         "duration",
		IndexedSortValues: true,
		SortValuePrefix:   []byte{0x20},
		PageSize:          256,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, cursor.Close()) }()

	var (
		total        int
		peakRetained uint64
	)
	for {
		page, pageErr := cursor.NextPage(context.Background())
		require.NoError(t, pageErr)
		peakRetained = max(peakRetained, cursor.RetainedBytes())
		if len(page) == 0 {
			break
		}
		for _, hit := range page {
			require.Equal(t, convert.Uint64ToBytes(uint64(total+1)), hit.Identifier)
			total++
		}
	}
	t.Logf("segments=%d series=%d total=%d peak_retained=%d", segments, seriesCount, total, peakRetained)
	require.Equal(t, segments*docsPerSegment, total)
	// Before sharing posting cursors and shrinking FST frames, 32 segments retained ~4 MiB.
	require.Less(t, peakRetained, uint64(512<<10))
}
