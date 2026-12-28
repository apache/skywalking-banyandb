// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package stream

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	"github.com/apache/skywalking-banyandb/pkg/pool"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
)

type indexedPipelineRow struct {
	timestamp int64
	score     int64
	id        uint64
}

func indexedPipelineOracle(timestamps []int64, first int64, score func(int) int64, desc bool) []indexedPipelineRow {
	rows := make([]indexedPipelineRow, len(timestamps))
	for i, ts := range timestamps {
		ordinal := int((ts - first) / int64(time.Millisecond))
		rows[i] = indexedPipelineRow{timestamp: ts, score: score(ordinal), id: convert.HashStr(fmt.Sprintf("inc-%d", ordinal))}
	}
	sort.Slice(rows, func(i, j int) bool {
		if desc {
			return rows[i].score > rows[j].score
		}
		return rows[i].score < rows[j].score
	})
	return rows
}

func appendIndexedPipelineRows(rows []indexedPipelineRow, batch *vectorized.RecordBatch) []indexedPipelineRow {
	defer batch.ReleaseOwners()
	ts := batch.Columns[batch.Schema.TimestampIndex()].(*vectorized.TypedColumn[int64]).Data()
	ids := batch.Columns[batch.Schema.ElementIDIndex()].(*vectorized.TypedColumn[int64]).Data()
	scoreIndex, _ := batch.Schema.TagIndex("benchmark-family", "score")
	scores := batch.Columns[scoreIndex].(*vectorized.TypedColumn[*modelv1.TagValue]).Data()
	for active := range batch.ActiveLen() {
		row := active
		if batch.Selection != nil {
			row = int(batch.Selection[active])
		}
		rows = append(rows, indexedPipelineRow{timestamp: ts[row], score: scores[row].GetInt().GetValue(), id: vstream.ColumnToElementID(ids[row])})
	}
	return rows
}

// installIndexPostingBarrier leaves every segment's initial merge head available.
// Only later dictionary/posting work is blocked: a source can read 512 runs before
// it reaches the gate, comfortably beyond the first 64-row page of this fixture.
func installIndexPostingBarrier(t *testing.T) (func(), <-chan struct{}, *atomic.Uint64) {
	t.Helper()
	gate := make(chan struct{})
	reached := make(chan struct{}, 1)
	var once sync.Once
	calls := &atomic.Uint64{}
	release := func() { once.Do(func() { close(gate) }) }
	restore := native.SetSortReadHookForTest(func(ctx context.Context, _ uint64, runOrdinal uint64) error {
		calls.Add(1)
		if runOrdinal >= 512 {
			select {
			case reached <- struct{}{}:
			default:
			}
			select {
			case <-gate:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	t.Cleanup(func() { release(); restore() })
	return release, reached, calls
}

func TestStreamIndexedPipelineBarrierLimitAndCancel(t *testing.T) {
	const segments, rowsPerSegment = 4, 1600
	score := func(ordinal int) int64 { return int64((ordinal*97)%(segments*rowsPerSegment)) * 10 }
	s, tr, entities, filter, rule, matches := buildSingleTableMultiNativeSegStreamWithScores(t, segments, rowsPerSegment, score)
	projection := []model.TagProjection{{Family: "benchmark-family", Names: []string{entityTagName, "status", "score"}}}
	for _, direction := range []modelv1.Sort{modelv1.Sort_SORT_ASC, modelv1.Sort_SORT_DESC} {
		want := indexedPipelineOracle(matches, tr.Start.UnixNano(), score, direction == modelv1.Sort_SORT_DESC)
		for _, action := range []string{"drain", "cancel", "limit"} {
			t.Run(direction.String()+"/"+action, func(t *testing.T) {
				releaseBarrier, reached, reads := installIndexPostingBarrier(t)
				admitted, lease, releaseLease := admitBudgetLease(t)
				defer releaseLease()
				base, pins := lease.Used(), vectorized.OutstandingOwnerPins()
				cursors := pool.AllRefsCount()["stream-blockCursor"]
				ctx, cancel := context.WithTimeout(admitted, 20*time.Second)
				defer cancel()
				opts := model.StreamQueryOptions{
					Name: "single-table-index", TimeRange: &tr, Entities: entities,
					TagProjection: projection, InvertedFilter: filter, Order: &index.OrderBy{Index: rule, Sort: direction},
				}
				if action == "limit" {
					opts.MaxElementSize = 32
				}
				src, err := s.queryVectorized(ctx, opts)
				require.NoError(t, err)
				defer src.Release()
				if action == "limit" {
					pipeline, pipeErr := vstream.BuildOrderedStreamPipeline(&testVecSource{src: src, schema: src.Schema()}, src.Schema(), 0, 32, true)
					require.NoError(t, pipeErr)
					require.NoError(t, pipeline.Init(ctx))
					var rows []indexedPipelineRow
					for {
						batch, nextErr := pipeline.Next(ctx)
						require.NoError(t, nextErr)
						if batch == nil {
							break
						}
						rows = appendIndexedPipelineRows(rows, batch)
					}
					require.NoError(t, pipeline.Close())
					require.Equal(t, want[:32], rows)
					require.Positive(t, reads.Load(), "must exercise indexed posting traversal")
					select {
					case <-reached:
						t.Fatal("LIMIT read past the bounded prefix")
					default:
					}
				} else {
					first, nextErr := src.NextBatch(ctx)
					require.NoError(t, nextErr)
					require.NotNil(t, first)
					rows := appendIndexedPipelineRows(nil, first)
					require.Equal(t, want[:len(rows)], rows)
					require.Positive(t, reads.Load(), "must exercise indexed posting traversal")
					t.Logf("first_batch_rows=%d posting_runs_before_first_batch=%d", len(rows), reads.Load())
					select {
					case <-reached:
						t.Fatal("first batch waited on later postings")
					default:
					}
					type outcome struct {
						err  error
						rows []indexedPipelineRow
					}
					result := make(chan outcome, 1)
					done := make(chan struct{})
					go func() {
						defer close(done)
						for {
							batch, readErr := src.NextBatch(ctx)
							if readErr != nil {
								result <- outcome{rows: rows, err: readErr}
								return
							}
							if batch == nil {
								result <- outcome{rows: rows}
								return
							}
							rows = appendIndexedPipelineRows(rows, batch)
						}
					}()
					defer func() { cancel(); <-done }()
					select {
					case <-reached:
					case got := <-result:
						t.Fatalf("query finished before reading remaining posting runs: %v", got.err)
					case <-ctx.Done():
						t.Fatal("query did not reach the posting barrier")
					}
					if action == "cancel" {
						cancel()
					} else {
						releaseBarrier()
					}
					select {
					case got := <-result:
						if action == "cancel" {
							require.ErrorIs(t, got.err, context.Canceled)
						} else {
							require.NoError(t, got.err)
							require.Equal(t, want, got.rows, "draining preserves every matching ID and score in index order")
						}
					case <-time.After(5 * time.Second):
						t.Fatal("posting traversal did not unblock promptly")
					}
				}
				src.Release()
				require.LessOrEqual(t, lease.Used(), base+lease.lookup.Load(), "only query-lifetime series lookup charges may remain")
				require.Equal(t, pins, vectorized.OutstandingOwnerPins())
				require.Equal(t, cursors, pool.AllRefsCount()["stream-blockCursor"])
			})
		}
	}
}

func TestStreamIndexedPipelineFixedSegmentMemory(t *testing.T) {
	const segments = 4
	type measurement struct{ index, lease uint64 }
	for _, direction := range []modelv1.Sort{modelv1.Sort_SORT_ASC, modelv1.Sort_SORT_DESC} {
		t.Run(direction.String(), func(t *testing.T) {
			var measures []measurement
			for _, rowsPerSegment := range []int{400, 4000} {
				t.Run(fmt.Sprintf("rows-%d", rowsPerSegment), func(t *testing.T) {
					score := func(ordinal int) int64 { return int64((ordinal*97)%(segments*rowsPerSegment)) * 10 }
					s, tr, entities, filter, rule, matches := buildSingleTableMultiNativeSegStreamWithScores(t, segments, rowsPerSegment, score)
					want := indexedPipelineOracle(matches, tr.Start.UnixNano(), score, direction == modelv1.Sort_SORT_DESC)
					admitted, lease, release := admitBudgetLease(t)
					defer release()
					ctx, cancel := context.WithTimeout(admitted, time.Minute)
					defer cancel()
					base, pins := lease.Used(), vectorized.OutstandingOwnerPins()
					src, err := s.queryVectorized(ctx, model.StreamQueryOptions{
						Name: "single-table-index", TimeRange: &tr, Entities: entities,
						TagProjection:  []model.TagProjection{{Family: "benchmark-family", Names: []string{entityTagName, "status", "score"}}},
						InvertedFilter: filter, Order: &index.OrderBy{Index: rule, Sort: direction},
					})
					require.NoError(t, err)
					defer src.Release()
					indexed, ok := src.(*orderedIndexVecScan)
					require.True(t, ok)
					var observed measurement
					var rows []indexedPipelineRow
					for {
						batch, nextErr := src.NextBatch(ctx)
						require.NoError(t, nextErr)
						observed.index = max(observed.index, indexed.retainedIndexBytes())
						if batch == nil {
							break
						}
						rows = appendIndexedPipelineRows(rows, batch)
					}
					src.Release()
					require.Equal(t, want, rows)
					require.LessOrEqual(t, lease.Used(), base+lease.lookup.Load())
					require.Equal(t, pins, vectorized.OutstandingOwnerPins())
					observed.lease = lease.peak.Load() - base
					measures = append(measures, observed)
					t.Logf("segments=%d rows=%d index_peak=%d server_lease_peak=%d", segments, segments*rowsPerSegment, observed.index, observed.lease)
				})
			}
			require.Len(t, measures, 2)
			require.LessOrEqual(t, measures[1].index, 2*measures[0].index+4096,
				"fixed segment/page count must not retain a matching population ten times larger")
			require.LessOrEqual(t, measures[1].lease, 2*measures[0].lease+256<<10,
				"server headroom may cover bounded storage blocks, not the whole matching result")
		})
	}
}
