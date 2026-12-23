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
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/index/posting"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/pool"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

type barrierSkippingFilter struct {
	gate       <-chan struct{}
	tagName    string
	blockedVal string
	blocked    atomic.Int32
}

func (f *barrierSkippingFilter) Execute(index.GetSearcher, common.SeriesID, *index.RangeOpts) (posting.List, posting.List, error) {
	return nil, nil, nil
}

func (f *barrierSkippingFilter) String() string { return "barrierSkippingFilter" }

func (f *barrierSkippingFilter) ShouldSkip(op index.FilterOp) (bool, error) {
	if op.Eq(f.tagName, f.blockedVal) {
		f.blocked.Add(1)
		<-f.gate
	}
	return false, nil
}

// buildOrderedBarrierStream creates a two-segment stream where segment 0 holds
// older timestamps and lower sort ranks (0..rowsPerSeg-1) and segment 1 holds
// newer timestamps and higher sort ranks (rowsPerSeg..2*rowsPerSeg-1). Each
// segment carries its own distinct entity tag value so a SkippingFilter can
// block reads of the later segment in either ASC or DESC direction.
func buildOrderedBarrierStream(t *testing.T, rowsPerSeg int) (*stream, timestamp.TimeRange, [][]*modelv1.TagValue, []budgetRow) {
	t.Helper()
	require.NoError(t, logger.Init(logger.Logging{Env: "dev", Level: flags.LogLevel}))
	base := time.Now().Add(-48 * time.Hour).Truncate(time.Hour)
	db := openDatabaseWithTTLDays(t, t.TempDir(), 7)
	t.Cleanup(func() { _ = db.Close() })

	var entities [][]*modelv1.TagValue
	var rows []budgetRow
	var minTS, maxTS int64
	for segIdx := range 2 {
		segBase := base.Add(time.Duration(segIdx) * 24 * time.Hour).UnixNano()
		entityVal := fmt.Sprintf("seg-%d", segIdx)
		series := &pbv1.Series{
			Subject:      "ordered-barrier",
			EntityValues: []*modelv1.TagValue{{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: entityVal}}}},
		}
		require.NoError(t, series.Marshal())
		entities = append(entities, series.EntityValues)

		elems := &elements{}
		var sortDocs index.Documents
		for j := range rowsPerSeg {
			ts := segBase + int64(j)*int64(time.Millisecond)
			if minTS == 0 || ts < minTS {
				minTS = ts
			}
			if ts > maxTS {
				maxTS = ts
			}
			// Within each segment reverse rank relative to ts so index order != ts order,
			// while keeping segment 0's ranks strictly below segment 1's ranks.
			rankVal := segIdx*rowsPerSeg + (rowsPerSeg - 1 - j)
			rank := fmt.Sprintf("%06d", rankVal)
			elementID := convert.HashStr(fmt.Sprintf("ordered-%d-%d", segIdx, j))

			elems.seriesIDs = append(elems.seriesIDs, series.ID)
			elems.timestamps = append(elems.timestamps, ts)
			elems.elementIDs = append(elems.elementIDs, elementID)
			elems.tagFamilies = append(elems.tagFamilies, []tagValues{{
				tag: "benchmark-family",
				values: []*tagValue{
					{tag: entityTagName, value: []byte(entityVal), valueType: pbv1.ValueTypeStr},
					{tag: "filter-tag", value: []byte(rank), valueType: pbv1.ValueTypeStr},
				},
			}})
			sortDocs = append(sortDocs, index.Document{
				DocID:     elementID,
				Timestamp: ts,
				Fields: []index.Field{
					index.NewBytesField(index.FieldKey{IndexRuleID: indexOrderRuleID, SeriesID: series.ID}, []byte(rank)),
				},
			})
			rows = append(rows, budgetRow{elementID: elementID, ts: ts, rank: rank})
		}

		seg, err := db.CreateSegmentIfNotExist(time.Unix(0, segBase))
		require.NoError(t, err)
		require.NoError(t, seg.IndexDB().Insert(index.Documents{{DocID: uint64(series.ID), EntityValues: series.Buffer}}))
		tst, err := seg.CreateTSTableIfNotExist(common.ShardID(0))
		require.NoError(t, err)
		tst.mustAddElements(elems)
		require.NoError(t, tst.Index().Write(sortDocs))
		seg.DecRef()
	}

	schema := &databasev1.Stream{
		Metadata: &commonv1.Metadata{Name: "ordered-barrier", Group: "test"},
		Entity:   &databasev1.Entity{TagNames: []string{entityTagName}},
		TagFamilies: []*databasev1.TagFamilySpec{{
			Name: "benchmark-family",
			Tags: []*databasev1.TagSpec{
				{Name: entityTagName, Type: databasev1.TagType_TAG_TYPE_STRING},
				{Name: "filter-tag", Type: databasev1.TagType_TAG_TYPE_STRING},
			},
		}},
	}
	s := &stream{
		schema:     schema,
		l:          logger.GetLogger("test-ordered-barrier"),
		pm:         protector.Nop{},
		vectorized: vstream.DefaultConfig(),
	}
	s.name, s.group = "ordered-barrier", "test"
	var is indexSchema
	is.parse(schema)
	s.indexSchema.Store(is)
	s.tsdb.Store(db)
	return s, timestamp.NewInclusiveTimeRange(time.Unix(0, minTS), time.Unix(0, maxTS)), entities, rows
}

func TestOrderedVecScan_ProgressiveBarrier(t *testing.T) {
	// Use more than firstIndexWindow (256) rows per segment so index-ordered scans
	// fill their first page entirely from the leading segment before touching the gated one.
	const rowsPerSeg = 300
	s, tr, entities, rows := buildOrderedBarrierStream(t, rowsPerSeg)
	invertedRule := &databasev1.IndexRule{
		Metadata: &commonv1.Metadata{Name: "filter-idx", Id: indexOrderRuleID},
		Tags:     []string{"filter-tag"},
		Type:     databasev1.IndexRule_TYPE_INVERTED,
	}

	cases := []struct {
		order      *index.OrderBy
		name       string
		blockedSeg string
		byRank     bool
		desc       bool
	}{
		{name: "ts-asc", order: &index.OrderBy{Sort: modelv1.Sort_SORT_ASC}, blockedSeg: "seg-1"},
		{name: "ts-desc", order: &index.OrderBy{Sort: modelv1.Sort_SORT_DESC}, blockedSeg: "seg-0", desc: true},
		{name: "index-asc", order: &index.OrderBy{Index: invertedRule, Sort: modelv1.Sort_SORT_ASC}, blockedSeg: "seg-1", byRank: true},
		{name: "index-desc", order: &index.OrderBy{Index: invertedRule, Sort: modelv1.Sort_SORT_DESC}, blockedSeg: "seg-0", byRank: true, desc: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gate := make(chan struct{})
			filter := &barrierSkippingFilter{
				gate:       gate,
				tagName:    entityTagName,
				blockedVal: tc.blockedSeg,
			}
			sqo := model.StreamQueryOptions{
				Name:           "ordered-barrier",
				TimeRange:      &tr,
				Entities:       entities,
				TagProjection:  []model.TagProjection{{Family: "benchmark-family", Names: []string{entityTagName, "filter-tag"}}},
				Order:          tc.order,
				SkippingFilter: filter,
				MaxElementSize: 2 * rowsPerSeg,
			}
			ctx, lease, release := admitBudgetLease(t)
			defer release()
			base := lease.Used()
			cursors := pool.AllRefsCount()["stream-blockCursor"]

			src, err := s.queryVectorized(ctx, sqo)
			require.NoError(t, err)
			orderedSrc, isOrdered := src.(executor.OrderedStreamVecScanSource)
			require.True(t, isOrdered && orderedSrc.Ordered(), "scan must advertise progressive global order")

			pipeline, err := vstream.BuildOrderedStreamPipeline(&testVecSource{src: src, schema: src.Schema()}, src.Schema(), 0, 2*rowsPerSeg, true)
			require.NoError(t, err)
			require.NoError(t, pipeline.Init(ctx))
			defer func() {
				require.NoError(t, pipeline.Close())
				require.Equal(t, base+lease.lookup.Load(), lease.Used(), "every scan charge must be refunded")
				require.Equal(t, cursors, pool.AllRefsCount()["stream-blockCursor"], "cursors leaked")
			}()

			// First batch MUST arrive while the trailing segment's storage input is still gated.
			first, err := pipeline.Next(ctx)
			require.NoError(t, err)
			require.NotNil(t, first)
			require.Positive(t, first.ActiveLen())
			require.Zero(t, filter.blocked.Load(), "trailing segment was touched before first batch emitted")

			// Release the gate and drain the remaining rows.
			close(gate)
			batches := []*vectorized.RecordBatch{first}
			for {
				b, nextErr := pipeline.Next(ctx)
				require.NoError(t, nextErr)
				if b == nil {
					break
				}
				batches = append(batches, b)
			}
			require.Positive(t, filter.blocked.Load(), "barrier must have gated the trailing segment")

			elems, err := BuildElementsFromBatches(batches, sqo.TagProjection)
			require.NoError(t, err)
			require.Len(t, elems, 2*rowsPerSeg)

			sorted := append([]budgetRow(nil), rows...)
			sort.Slice(sorted, func(i, j int) bool {
				less := sorted[i].ts < sorted[j].ts
				if tc.byRank {
					less = sorted[i].rank < sorted[j].rank
				}
				if tc.desc {
					return !less
				}
				return less
			})
			for i, want := range sorted {
				require.Equal(t, want.ts, elems[i].Timestamp.AsTime().UnixNano(), "row %d timestamp mismatch", i)
			}
		})
	}
}

func TestOrderedVecScan_ReleaseAndCancelLeaveNothingHeld(t *testing.T) {
	const rowsPerSeg = 300
	s, tr, entities, _ := buildOrderedBarrierStream(t, rowsPerSeg)
	invertedRule := &databasev1.IndexRule{
		Metadata: &commonv1.Metadata{Name: "filter-idx", Id: indexOrderRuleID},
		Tags:     []string{"filter-tag"},
		Type:     databasev1.IndexRule_TYPE_INVERTED,
	}

	orders := []struct {
		order *index.OrderBy
		name  string
	}{
		{name: "ts-asc", order: &index.OrderBy{Sort: modelv1.Sort_SORT_ASC}},
		{name: "index-asc", order: &index.OrderBy{Index: invertedRule, Sort: modelv1.Sort_SORT_ASC}},
	}
	for _, ord := range orders {
		for _, batchesBeforeRelease := range []int{0, 1} {
			t.Run(ord.name+"/release-after-"+strconv.Itoa(batchesBeforeRelease), func(t *testing.T) {
				ctx, lease, release := admitBudgetLease(t)
				defer release()
				base := lease.Used()
				cursors := pool.AllRefsCount()["stream-blockCursor"]

				src, err := s.queryVectorized(ctx, model.StreamQueryOptions{
					Name:           "ordered-barrier",
					TimeRange:      &tr,
					Entities:       entities,
					TagProjection:  []model.TagProjection{{Family: "benchmark-family", Names: []string{entityTagName, "filter-tag"}}},
					Order:          ord.order,
					MaxElementSize: 2 * rowsPerSeg,
				})
				require.NoError(t, err)
				for range batchesBeforeRelease {
					batch, nextErr := src.NextBatch(ctx)
					require.NoError(t, nextErr)
					require.NotNil(t, batch)
				}
				src.Release()
				src.Release()
				require.Equal(t, base+lease.lookup.Load(), lease.Used(), "lease charge leaked on release")
				require.Equal(t, cursors, pool.AllRefsCount()["stream-blockCursor"], "cursors leaked on release")
			})
		}

		t.Run(ord.name+"/cancel", func(t *testing.T) {
			admitted, lease, release := admitBudgetLease(t)
			defer release()
			base := lease.Used()
			cursors := pool.AllRefsCount()["stream-blockCursor"]
			ctx, cancel := context.WithCancel(admitted)
			defer cancel()

			src, err := s.queryVectorized(ctx, model.StreamQueryOptions{
				Name:           "ordered-barrier",
				TimeRange:      &tr,
				Entities:       entities,
				TagProjection:  []model.TagProjection{{Family: "benchmark-family", Names: []string{entityTagName, "filter-tag"}}},
				Order:          ord.order,
				MaxElementSize: 2 * rowsPerSeg,
			})
			require.NoError(t, err)
			batch, err := src.NextBatch(ctx)
			require.NoError(t, err)
			require.NotNil(t, batch)
			cancel()
			_, err = src.NextBatch(ctx)
			require.ErrorIs(t, err, context.Canceled)
			src.Release()
			require.Equal(t, base+lease.lookup.Load(), lease.Used(), "lease charge leaked on cancel")
			require.Equal(t, cursors, pool.AllRefsCount()["stream-blockCursor"], "cursors leaked on cancel")
		})
	}
}
