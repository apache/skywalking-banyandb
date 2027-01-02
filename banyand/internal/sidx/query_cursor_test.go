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

package sidx

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// blockLease counts the blocks a cursor reads: each one is charged once.
type blockLease struct {
	refundLease
	blocks int
}

func (l *blockLease) Charge(bytes uint64) error {
	l.blocks++
	return l.refundLease.Charge(bytes)
}

func openTestCursor(ctx context.Context, req QueryRequest, instances ...SIDX) *QueryCursor {
	var snapshots []*Snapshot
	for _, instance := range instances {
		snapshots = append(snapshots, instance.CurrentSnapshot())
	}
	return NewQueryCursor(ctx, req, snapshots, protector.Nop{}, logger.GetLogger("test"))
}

func closeSIDX(t *testing.T, instances ...SIDX) {
	for _, instance := range instances {
		require.NoError(t, instance.Close())
	}
}

// A cursor over two indexes with 100 blocks that follow each other reads a block only when its keys are next, and it does
// not open the parts behind it either.
func TestQueryCursorReadsWithItsConsumer(t *testing.T) {
	first, second := createTestSIDX(t), createTestSIDX(t)
	defer closeSIDX(t, first, second)
	const blocks, rows = 100, 10
	for i := range blocks {
		var reqs []WriteRequest
		for row := range rows {
			reqs = append(reqs, createTestWriteRequest(1, int64(i*rows+row), fmt.Sprintf("data-%d-%d", i, row)))
		}
		instance := first
		if i%2 == 1 {
			instance = second
		}
		writeTestData(t, instance, reqs, 44, uint64(i+1))
	}
	for _, sort := range []modelv1.Sort{modelv1.Sort_SORT_ASC, modelv1.Sort_SORT_DESC} {
		t.Run(sort.String(), func(t *testing.T) {
			req := createTestQueryRequest(1)
			req.Order = &index.OrderBy{Sort: sort}
			lease := &blockLease{}
			ctx := query.WithBudgetLease(context.Background(), lease)
			cursor := openTestCursor(ctx, req, first, second)
			require.Zero(t, lease.blocks, "opening a cursor reads nothing")
			for n := range blocks * rows {
				row, ok, err := cursor.Next(ctx)
				require.NoError(t, err)
				require.True(t, ok)
				want := int64(n)
				if sort == modelv1.Sort_SORT_DESC {
					want = blocks*rows - 1 - want
				}
				require.Equal(t, want, row.Key)
				require.LessOrEqual(t, lease.blocks, n/rows+2, "row %d needs the blocks up to its own", n)
				require.LessOrEqual(t, len(cursor.it.partIters), 2, "parts that were read or are far ahead stay closed")
				require.LessOrEqual(t, cursor.heap.Len(), 2)
			}
			_, ok, err := cursor.Next(ctx)
			require.NoError(t, err)
			require.False(t, ok)
			cursor.Close()
			require.Zero(t, lease.Used())
		})
	}
}

// The rows of overlapping blocks in many parts of several indexes come in key order, whatever the direction.
func TestQueryCursorOrdersOverlappingBlocks(t *testing.T) {
	random := rand.New(rand.NewSource(14296)) //nolint:gosec // a reproducible sequence
	for round := range 20 {
		instances := []SIDX{createTestSIDX(t), createTestSIDX(t), createTestSIDX(t)}
		var want []QueryRow
		partID := uint64(0)
		for _, instance := range instances {
			for range 1 + random.Intn(8) {
				partID++
				start, width := int64(random.Intn(300)), 1+random.Intn(150)
				var reqs []WriteRequest
				for range 1 + random.Intn(40) {
					series, key := common.SeriesID(1+random.Intn(4)), start+int64(random.Intn(width))
					data := fmt.Sprintf("%d-%d", partID, len(want))
					reqs = append(reqs, createTestWriteRequest(series, key, data))
					want = append(want, QueryRow{Key: key, SeriesID: series, PartID: partID, Data: []byte(data)})
				}
				writeTestData(t, instance, reqs, 44, partID)
			}
		}
		minKey, maxKey := int64(50), int64(350)
		want = slices.DeleteFunc(want, func(row QueryRow) bool { return row.Key < minKey || row.Key > maxKey })
		for _, desc := range []bool{false, true} {
			req := createTestQueryRequest(1, 2, 3, 4)
			req.MinKey, req.MaxKey = &minKey, &maxKey
			req.Order = &index.OrderBy{Sort: modelv1.Sort_SORT_ASC}
			if desc {
				req.Order.Sort = modelv1.Sort_SORT_DESC
			}
			lease := &blockLease{}
			ctx := query.WithBudgetLease(context.Background(), lease)
			cursor := openTestCursor(ctx, req, instances...)
			var got []QueryRow
			for {
				row, ok, err := cursor.Next(ctx)
				require.NoError(t, err)
				if !ok {
					break
				}
				got = append(got, row)
			}
			cursor.Close()
			require.Zero(t, lease.Used())
			require.True(t, slices.IsSortedFunc(got, func(a, b QueryRow) int {
				if desc {
					return cmp.Compare(b.Key, a.Key)
				}
				return cmp.Compare(a.Key, b.Key)
			}), "round %d desc %t", round, desc)
			require.ElementsMatch(t, want, got)
		}
		closeSIDX(t, instances...)
	}
}

// Closing a cursor before its end gives back the charges and the snapshots, and so does closing it twice.
func TestQueryCursorCloseReleasesEverything(t *testing.T) {
	s := createTestSIDX(t)
	defer closeSIDX(t, s)
	for i := range 5 {
		writeTestData(t, s, []WriteRequest{
			createTestWriteRequest(1, int64(i), fmt.Sprintf("a%d", i)), createTestWriteRequest(1, int64(100+i), fmt.Sprintf("b%d", i)),
		}, 44, uint64(i+1))
	}
	snapshot := s.CurrentSnapshot()
	defer snapshot.DecRef()
	refs := snapshot.refCount()
	lease := &blockLease{}
	ctx := query.WithBudgetLease(context.Background(), lease)
	cursor := openTestCursor(ctx, createTestQueryRequest(1), s)
	require.Equal(t, refs+1, snapshot.refCount())
	_, ok, err := cursor.Next(ctx)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotZero(t, lease.Used())
	cursor.Close()
	cursor.Close()
	require.Zero(t, lease.Used())
	require.Equal(t, refs, snapshot.refCount())
	_, ok, err = cursor.Next(ctx)
	require.NoError(t, err)
	require.False(t, ok)
}

// A failure while the cursor is under way is reported, again and again, and never looks like the end of the rows.
func TestQueryCursorReportsLateFailures(t *testing.T) {
	s := createTestSIDX(t)
	defer closeSIDX(t, s)
	for i := range 3 {
		writeTestData(t, s, []WriteRequest{createTestWriteRequest(1, int64(i), fmt.Sprintf("data%d", i))}, 44, uint64(i+1))
	}
	t.Run("part", func(t *testing.T) {
		filter := &mockBlockFilter{}
		req := createTestQueryRequest(1)
		req.Filter = filter
		ctx := context.Background()
		cursor := openTestCursor(ctx, req, s)
		defer cursor.Close()
		_, ok, err := cursor.Next(ctx)
		require.NoError(t, err)
		require.True(t, ok)
		filter.err = errors.New("broken part")
		for range 2 {
			_, ok, err = cursor.Next(ctx)
			require.ErrorContains(t, err, "broken part")
			require.False(t, ok)
		}
	})
	t.Run("cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cursor := openTestCursor(ctx, createTestQueryRequest(1), s)
		defer cursor.Close()
		_, ok, err := cursor.Next(ctx)
		require.NoError(t, err)
		require.True(t, ok)
		cancel()
		_, ok, err = cursor.Next(ctx)
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, ok)
	})
}

// A block that holds the same data more than once returns the row the query meets first in its direction: the smallest key
// ascending and the largest one descending, among the rows the tag filter matches.
func TestQueriesKeepTheFirstRowOfRepeatedData(t *testing.T) {
	s := createTestSIDX(t)
	defer closeSIDX(t, s)
	// One part, so the rows of the series are in one block.
	writeTestData(t, s, []WriteRequest{
		createTestWriteRequest(1, 1, "a", createTestTag("span", "outer")),
		createTestWriteRequest(1, 2, "b", createTestTag("span", "inner")),
		createTestWriteRequest(1, 3, "a", createTestTag("span", "inner")),
		createTestWriteRequest(1, 4, "a", createTestTag("span", "inner")),
		createTestWriteRequest(1, 5, "a", createTestTag("span", "outer")),
	}, 1, 1)

	// inner matches the rows tagged "inner" only, so it rejects both ends of "a".
	inner := &mockTagFilterMatcher{decoder: testTagValueDecoder, matchFunc: func(tags []*modelv1.Tag) (bool, error) {
		return len(tags) == 1 && tags[0].GetValue().GetStr().GetValue() == "inner", nil
	}}
	for _, tc := range []struct {
		filter *mockTagFilterMatcher
		name   string
		data   []string
		keys   []int64
		sort   modelv1.Sort
	}{
		{name: "ascending", sort: modelv1.Sort_SORT_ASC, data: []string{"a", "b"}, keys: []int64{1, 2}},
		{name: "descending", sort: modelv1.Sort_SORT_DESC, data: []string{"a", "b"}, keys: []int64{5, 2}},
		{name: "ascending filtered", sort: modelv1.Sort_SORT_ASC, filter: inner, data: []string{"b", "a"}, keys: []int64{2, 3}},
		{name: "descending filtered", sort: modelv1.Sort_SORT_DESC, filter: inner, data: []string{"a", "b"}, keys: []int64{4, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			req := createTestQueryRequest(1)
			req.Order = &index.OrderBy{Sort: tc.sort}
			req.MaxBatchSize = 10
			if tc.filter != nil {
				req.TagFilter = tc.filter
				req.TagProjection = []model.TagProjection{{Names: []string{"span"}}}
			}
			requireRows := func(responses []*QueryResponse) {
				var data []string
				var keys []int64
				for _, response := range responses {
					for _, d := range response.Data {
						data = append(data, string(d))
					}
					keys = append(keys, response.Keys...)
				}
				require.Equal(t, tc.data, data)
				require.Equal(t, tc.keys, keys)
			}

			synced, err := s.QuerySync(ctx, req)
			require.NoError(t, err)
			requireRows(synced)

			results, errs := s.StreamingQuery(ctx, req)
			var streamed []*QueryResponse
			for response := range results {
				require.NoError(t, response.Error)
				streamed = append(streamed, response)
			}
			require.NoError(t, <-errs)
			requireRows(streamed)

			// The cursor returns every row its blocks keep, so each data comes once from a single block.
			cursor := openTestCursor(ctx, req, s)
			defer cursor.Close()
			rows := &QueryResponse{}
			for {
				row, ok, nextErr := cursor.Next(ctx)
				require.NoError(t, nextErr)
				if !ok {
					break
				}
				rows.Data = append(rows.Data, row.Data)
				rows.Keys = append(rows.Keys, row.Key)
			}
			requireRows([]*QueryResponse{rows})
		})
	}
}

// A failure of the tag filter leaves the rows of its block out, and ends the cursor only when it was asked to report it.
func TestQueryCursorReportsFilterErrorsOnRequest(t *testing.T) {
	instance := createTestSIDX(t)
	defer closeSIDX(t, instance)
	writeTestData(t, instance, []WriteRequest{createTestWriteRequest(1, 1, "data")}, 44, 1)
	errFilter := errors.New("the filter cannot match the row")
	req := createTestQueryRequest(1)
	req.TagFilter = &mockTagFilterMatcher{decoder: testTagValueDecoder, matchFunc: func([]*modelv1.Tag) (bool, error) {
		return false, errFilter
	}}
	for _, report := range []bool{false, true} {
		t.Run(fmt.Sprintf("report=%t", report), func(t *testing.T) {
			lease := &blockLease{}
			ctx := query.WithBudgetLease(context.Background(), lease)
			cursor := openTestCursor(ctx, req, instance)
			defer cursor.Close()
			if report {
				cursor.ReportFilterErrors()
			}
			for range 2 {
				_, ok, err := cursor.Next(ctx)
				require.False(t, ok)
				if report {
					require.ErrorIs(t, err, errFilter)
				} else {
					require.NoError(t, err)
				}
			}
			cursor.Close()
			require.Zero(t, lease.Used())
		})
	}
}

// A cursor that was not told to report failures gives the filter no row outside the key range, so a row the filter would fail
// on there does not take the rows of its block with it.
func TestQueryCursorFiltersOnlyTheKeyRange(t *testing.T) {
	instance := createTestSIDX(t)
	defer closeSIDX(t, instance)
	writeTestData(t, instance, []WriteRequest{
		createTestWriteRequest(1, 1, "below", createTestTag("state", "bad")),
		createTestWriteRequest(1, 2, "low", createTestTag("state", "good")),
		createTestWriteRequest(1, 3, "high", createTestTag("state", "good")),
		createTestWriteRequest(1, 4, "above", createTestTag("state", "bad")),
	}, 44, 1)
	req := createTestQueryRequest(1)
	minKey, maxKey := int64(2), int64(3)
	req.MinKey, req.MaxKey = &minKey, &maxKey
	req.TagFilter = &mockTagFilterMatcher{decoder: testTagValueDecoder, matchFunc: func(tags []*modelv1.Tag) (bool, error) {
		for _, tag := range tags {
			if tag.GetValue().GetStr().GetValue() == "bad" {
				return false, errors.New("the filter cannot match the row")
			}
		}
		return true, nil
	}}
	cursor := openTestCursor(context.Background(), req, instance)
	defer cursor.Close()
	var got []string
	for {
		row, ok, err := cursor.Next(context.Background())
		require.NoError(t, err)
		if !ok {
			break
		}
		got = append(got, string(row.Data))
	}
	require.Equal(t, []string{"low", "high"}, got)
}
