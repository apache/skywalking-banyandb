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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/pool"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/logical"
	logicalstream "github.com/apache/skywalking-banyandb/pkg/query/logical/stream"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

type captureStreamExec struct {
	got model.StreamQueryOptions
}

func (c *captureStreamExec) QueryVectorized(_ context.Context, opts model.StreamQueryOptions) (executor.StreamVecScanSource, error) {
	c.got = opts
	return nil, nil
}

func (c *captureStreamExec) VectorizedConfig() vstream.VectorizedConfig {
	return vstream.DefaultConfig()
}

// buildSingleTableMultiNativeSegStream writes nativeSegs separate index batches
// into ONE single tsTable (one TSDB segment, one shard), producing distinct
// native index segments with non-overlapping timestamp intervals inside that
// same table. Every even row matches status="ok"; every odd row has status="skip".
func buildSingleTableMultiNativeSegStream(
	t *testing.T, nativeSegs, rowsPerSeg int,
) (*stream, timestamp.TimeRange, [][]*modelv1.TagValue, index.Filter, *databasev1.IndexRule, []int64) {
	t.Helper()
	return buildSingleTableMultiNativeSegStreamWithScores(t, nativeSegs, rowsPerSeg, func(ordinal int) int64 { return int64(ordinal * 10) })
}

func buildSingleTableMultiNativeSegStreamWithScores(
	t *testing.T, nativeSegs, rowsPerSeg int, scoreForOrdinal func(int) int64,
) (*stream, timestamp.TimeRange, [][]*modelv1.TagValue, index.Filter, *databasev1.IndexRule, []int64) {
	t.Helper()
	require.NoError(t, logger.Init(logger.Logging{Env: "dev", Level: flags.LogLevel}))
	base := time.Now().Add(-2 * time.Hour).Truncate(time.Hour)
	db := openDatabaseWithTTLDays(t, t.TempDir(), 7)
	t.Cleanup(func() { _ = db.Close() })

	const statusRuleID = uint32(71)
	const scoreRuleID = uint32(72)
	statusRule := &databasev1.IndexRule{
		Metadata: &commonv1.Metadata{Name: "status-idx", Group: "test", Id: statusRuleID},
		Tags:     []string{"status"},
		Type:     databasev1.IndexRule_TYPE_INVERTED,
	}
	scoreRule := &databasev1.IndexRule{
		Metadata: &commonv1.Metadata{Name: "score-idx", Group: "test", Id: scoreRuleID},
		Tags:     []string{"score"},
		Type:     databasev1.IndexRule_TYPE_INVERTED,
	}
	schema := &databasev1.Stream{
		Metadata: &commonv1.Metadata{Name: "single-table-index", Group: "test"},
		Entity:   &databasev1.Entity{TagNames: []string{entityTagName}},
		TagFamilies: []*databasev1.TagFamilySpec{{
			Name: "benchmark-family",
			Tags: []*databasev1.TagSpec{
				{Name: entityTagName, Type: databasev1.TagType_TAG_TYPE_STRING},
				{Name: "status", Type: databasev1.TagType_TAG_TYPE_STRING},
				{Name: "score", Type: databasev1.TagType_TAG_TYPE_INT},
			},
		}},
	}
	vecCfg := vstream.DefaultConfig()
	vecCfg.BatchSize = 64
	s := &stream{
		schema:     schema,
		pm:         protector.Nop{},
		l:          logger.GetLogger("stream-index-incremental-test"),
		vectorized: vecCfg,
	}
	var is indexSchema
	is.parse(schema)
	s.indexSchema.Store(is)
	s.tsdb.Store(db)

	seg, err := db.CreateSegmentIfNotExist(base)
	require.NoError(t, err)
	defer seg.DecRef()

	tst, err := seg.CreateTSTableIfNotExist(common.ShardID(0))
	require.NoError(t, err)

	var (
		entities    [][]*modelv1.TagValue
		entityDocs  index.Documents
		minTS       int64
		maxTS       int64
		wantMatchTS []int64
	)
	for ns := range nativeSegs {
		entVal := fmt.Sprintf("svc-%02d", ns)
		series := &pbv1.Series{
			Subject:      "single-table-index",
			EntityValues: []*modelv1.TagValue{{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: entVal}}}},
		}
		require.NoError(t, series.Marshal())
		entities = append(entities, series.EntityValues)
		entityDocs = append(entityDocs, index.Document{DocID: uint64(series.ID), EntityValues: series.Buffer})

		elems := &elements{}
		var idxDocs index.Documents
		for j := range rowsPerSeg {
			ordinal := ns*rowsPerSeg + j
			ts := base.UnixNano() + int64(ordinal)*int64(time.Millisecond)
			if minTS == 0 || ts < minTS {
				minTS = ts
			}
			if ts > maxTS {
				maxTS = ts
			}
			status := "skip"
			if ordinal%2 == 0 {
				status = "ok"
				wantMatchTS = append(wantMatchTS, ts)
			}
			score := scoreForOrdinal(ordinal)
			elemID := convert.HashStr(fmt.Sprintf("inc-%d", ordinal))
			elems.seriesIDs = append(elems.seriesIDs, series.ID)
			elems.timestamps = append(elems.timestamps, ts)
			elems.elementIDs = append(elems.elementIDs, elemID)
			elems.tagFamilies = append(elems.tagFamilies, []tagValues{{
				tag: "benchmark-family",
				values: []*tagValue{
					{tag: entityTagName, value: []byte(entVal), valueType: pbv1.ValueTypeStr},
					{tag: "status", value: []byte(status), valueType: pbv1.ValueTypeStr},
					{tag: "score", value: convert.Int64ToBytes(score), valueType: pbv1.ValueTypeInt64},
				},
			}})

			scoreField := index.NewIntField(index.FieldKey{IndexRuleID: scoreRuleID, SeriesID: series.ID}, score)
			scoreField.Numeric = true
			scoreField.NumericKey = score
			idxDocs = append(idxDocs, index.Document{
				DocID:     elemID,
				Timestamp: ts,
				Fields: []index.Field{
					index.NewStringField(index.FieldKey{IndexRuleID: statusRuleID, SeriesID: series.ID}, status),
					scoreField,
				},
			})
		}
		tst.mustAddElements(elems)
		require.NoError(t, tst.Index().Write(idxDocs))
	}
	require.NoError(t, seg.IndexDB().Insert(entityDocs))

	// Build the production logical InvertedFilter (status = "ok") via Analyze.
	ls, err := logicalstream.BuildSchema(schema, []*databasev1.IndexRule{statusRule, scoreRule})
	require.NoError(t, err)
	capExec := &captureStreamExec{}
	plan, err := logicalstream.Analyze(&streamv1.QueryRequest{
		Groups: []string{"test"},
		Name:   "single-table-index",
		TimeRange: &modelv1.TimeRange{
			Begin: timestamppb.New(time.Unix(0, minTS)),
			End:   timestamppb.New(time.Unix(0, maxTS)),
		},
		Criteria: &modelv1.Criteria{
			Exp: &modelv1.Criteria_Condition{
				Condition: &modelv1.Condition{
					Name:  "status",
					Op:    modelv1.Condition_BINARY_OP_EQ,
					Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "ok"}}},
				},
			},
		},
		Projection: &modelv1.TagProjection{
			TagFamilies: []*modelv1.TagProjection_TagFamily{{Name: "benchmark-family", Tags: []string{entityTagName, "status", "score"}}},
		},
	}, []*commonv1.Metadata{schema.Metadata}, []logical.Schema{ls}, []executor.StreamExecutionContext{capExec})
	require.NoError(t, err)
	var scanExec executor.StreamVecExecutable
	for cur := plan; cur != nil; {
		if se, ok := cur.(executor.StreamVecExecutable); ok {
			scanExec = se
			break
		}
		children := cur.Children()
		if len(children) == 0 {
			break
		}
		cur = children[0]
	}
	require.NotNil(t, scanExec)
	_, _, err = scanExec.OpenVectorized(context.Background())
	require.NoError(t, err)
	invFilter := capExec.got.InvertedFilter
	require.NotNil(t, invFilter)

	tr := timestamp.NewInclusiveTimeRange(time.Unix(0, minTS), time.Unix(0, maxTS))
	return s, tr, entities, invFilter, scoreRule, wantMatchTS
}

// installSegmentBarrier blocks native SortCursor from activating segment 1+
// within the table until release is called (or ctx is canceled).
func installSegmentBarrier(t *testing.T) (release func(), hits *atomic.Int32) {
	t.Helper()
	gate := make(chan struct{})
	var closed atomic.Bool
	release = func() {
		if closed.CompareAndSwap(false, true) {
			close(gate)
		}
	}
	hits = &atomic.Int32{}
	restore := native.SetSortSegmentHookForTest(func(ctx context.Context, segOrder int, _ uint64, _ uint64) error {
		if segOrder >= 1 {
			hits.Add(1)
			select {
			case <-gate:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	t.Cleanup(func() {
		release()
		restore()
	})
	return release, hits
}

func TestStreamIncrementalIndexFilter_SameTableBarrierLimitAndCancel(t *testing.T) {
	// 4 native segments inside ONE tsTable: 400 rows/seg = 200 matches/seg = 800 matches total.
	s, tr, entities, invFilter, scoreRule, wantAscTS := buildSingleTableMultiNativeSegStream(t, 4, 400)
	wantDescTS := make([]int64, len(wantAscTS))
	for i := range wantAscTS {
		wantDescTS[i] = wantAscTS[len(wantAscTS)-1-i]
	}

	proj := []model.TagProjection{{Family: "benchmark-family", Names: []string{entityTagName, "status", "score"}}}

	for _, tc := range []struct {
		name   string
		wantTS []int64
		sort   modelv1.Sort
	}{
		{name: "timestamp-asc", sort: modelv1.Sort_SORT_ASC, wantTS: wantAscTS},
		{name: "timestamp-desc", sort: modelv1.Sort_SORT_DESC, wantTS: wantDescTS},
	} {
		t.Run(tc.name+"/first-batch-before-barrier", func(t *testing.T) {
			releaseBarrier, barrierHits := installSegmentBarrier(t)

			ctx, lease, release := admitBudgetLease(t)
			defer release()
			base := lease.Used()

			src, err := s.queryVectorized(ctx, model.StreamQueryOptions{
				Name:           "single-table-index",
				TimeRange:      &tr,
				Entities:       entities,
				TagProjection:  proj,
				InvertedFilter: invFilter,
				Order:          &index.OrderBy{Sort: tc.sort},
			})
			require.NoError(t, err)
			defer src.Release()

			// First ordered batch must arrive while later matches in the SAME table remain blocked.
			first, err := src.NextBatch(ctx)
			require.NoError(t, err)
			require.NotNil(t, first)
			require.Positive(t, first.Len)
			require.Zero(t, barrierHits.Load(), "later native segments in the same table must not be read before first batch")

			var gotTS []int64
			appendBatchTS := func(b *vectorized.RecordBatch) {
				tsCol := b.Columns[b.Schema.TimestampIndex()].(*vectorized.TypedColumn[int64]).Data()[:b.Len]
				gotTS = append(gotTS, tsCol...)
				b.ReleaseOwners()
			}
			appendBatchTS(first)

			// Release barrier and drain the remaining batches.
			releaseBarrier()
			for {
				b, nextErr := src.NextBatch(ctx)
				require.NoError(t, nextErr)
				if b == nil {
					break
				}
				appendBatchTS(b)
			}
			src.Release()

			require.Equal(t, int32(3), barrierHits.Load(), "remaining 3 segments must have crossed the barrier")
			require.Equal(t, tc.wantTS, gotTS)
			require.Equal(t, base+lease.lookup.Load(), lease.Used(), "lease charge leaked")
			require.Zero(t, vectorized.OutstandingOwnerPins(), "owner pins leaked")
		})

		t.Run(tc.name+"/limit-stops-index-work", func(t *testing.T) {
			_, barrierHits := installSegmentBarrier(t)

			ctx, lease, release := admitBudgetLease(t)
			defer release()
			base := lease.Used()
			cursors := pool.AllRefsCount()["stream-blockCursor"]

			const limit = 32
			src, err := s.queryVectorized(ctx, model.StreamQueryOptions{
				Name:           "single-table-index",
				TimeRange:      &tr,
				Entities:       entities,
				TagProjection:  proj,
				InvertedFilter: invFilter,
				Order:          &index.OrderBy{Sort: tc.sort},
				MaxElementSize: limit,
			})
			require.NoError(t, err)
			pipe, err := vstream.BuildOrderedStreamPipeline(&testVecSource{src: src, schema: src.Schema()}, src.Schema(), 0, limit, true)
			require.NoError(t, err)
			require.NoError(t, pipe.Init(ctx))
			var gotTS []int64
			for {
				b, nextErr := pipe.Next(ctx)
				require.NoError(t, nextErr)
				if b == nil {
					break
				}
				tsCol := b.Columns[b.Schema.TimestampIndex()].(*vectorized.TypedColumn[int64]).Data()[:b.Len]
				gotTS = append(gotTS, tsCol...)
				b.ReleaseOwners()
			}
			require.NoError(t, pipe.Close())

			require.Zero(t, barrierHits.Load(), "LIMIT must stop before activating later index segments in the same table")
			require.Equal(t, tc.wantTS[:limit], gotTS)
			require.Equal(t, base+lease.lookup.Load(), lease.Used(), "lease charge leaked on LIMIT")
			require.Equal(t, cursors, pool.AllRefsCount()["stream-blockCursor"], "block cursors leaked on LIMIT")
			require.Zero(t, vectorized.OutstandingOwnerPins(), "owner pins leaked on LIMIT")
		})

		t.Run(tc.name+"/cancel-stops-index-work", func(t *testing.T) {
			_, barrierHits := installSegmentBarrier(t)

			admitted, lease, release := admitBudgetLease(t)
			defer release()
			base := lease.Used()
			cursors := pool.AllRefsCount()["stream-blockCursor"]

			ctx, cancel := context.WithCancel(admitted)
			src, err := s.queryVectorized(ctx, model.StreamQueryOptions{
				Name:           "single-table-index",
				TimeRange:      &tr,
				Entities:       entities,
				TagProjection:  proj,
				InvertedFilter: invFilter,
				Order:          &index.OrderBy{Sort: tc.sort},
			})
			require.NoError(t, err)

			first, err := src.NextBatch(ctx)
			require.NoError(t, err)
			require.NotNil(t, first)
			first.ReleaseOwners()
			require.Zero(t, barrierHits.Load())

			cancel()
			_, err = src.NextBatch(ctx)
			require.ErrorIs(t, err, context.Canceled)
			src.Release()

			require.Zero(t, barrierHits.Load(), "cancellation after chunk 1 must stop before later segments")
			require.Equal(t, base+lease.lookup.Load(), lease.Used(), "lease charge leaked on cancel")
			require.Equal(t, cursors, pool.AllRefsCount()["stream-blockCursor"], "block cursors leaked on cancel")
			require.Zero(t, vectorized.OutstandingOwnerPins(), "owner pins leaked on cancel")
		})
	}

	t.Run("index-ordered-with-filter", func(t *testing.T) {
		ctx, lease, release := admitBudgetLease(t)
		defer release()
		base := lease.Used()

		src, err := s.queryVectorized(ctx, model.StreamQueryOptions{
			Name:           "single-table-index",
			TimeRange:      &tr,
			Entities:       entities,
			TagProjection:  proj,
			InvertedFilter: invFilter,
			Order:          &index.OrderBy{Index: scoreRule, Sort: modelv1.Sort_SORT_DESC},
			MaxElementSize: 25,
		})
		require.NoError(t, err)
		pipe, err := vstream.BuildOrderedStreamPipeline(&testVecSource{src: src, schema: src.Schema()}, src.Schema(), 0, 25, true)
		require.NoError(t, err)
		require.NoError(t, pipe.Init(ctx))
		var gotTS []int64
		for {
			b, nextErr := pipe.Next(ctx)
			require.NoError(t, nextErr)
			if b == nil {
				break
			}
			tsCol := b.Columns[b.Schema.TimestampIndex()].(*vectorized.TypedColumn[int64]).Data()[:b.Len]
			gotTS = append(gotTS, tsCol...)
			b.ReleaseOwners()
		}
		require.NoError(t, pipe.Close())

		require.Equal(t, wantDescTS[:25], gotTS)
		require.Equal(t, base+lease.lookup.Load(), lease.Used(), "lease charge leaked on filtered index order")
		require.Zero(t, vectorized.OutstandingOwnerPins(), "owner pins leaked on filtered index order")
	})
}

func TestStreamIncrementalIndexFilter_CardinalityScalingMemoryAndIndexState(t *testing.T) {
	// Keep batchSize fixed at 64 while scaling matching cardinality 10x inside one table.
	scales := []int{2, 8, 20} // 1,000 -> 4,000 -> 10,000 matching rows in one tsTable
	const rowsPerSeg = 1000
	proj := []model.TagProjection{{Family: "benchmark-family", Names: []string{entityTagName, "status", "score"}}}

	type scaleMeasurement struct {
		matches         int
		peakRetainedIdx uint64
		peakServerLease uint64
	}
	results := make([]scaleMeasurement, len(scales))

	for idx, nativeSegs := range scales {
		s, tr, entities, invFilter, _, wantTS := buildSingleTableMultiNativeSegStream(t, nativeSegs, rowsPerSeg)

		var peakRetained atomic.Uint64
		restore := native.SetSortSegmentHookForTest(func(_ context.Context, _ int, _ uint64, retained uint64) error {
			for cur := peakRetained.Load(); retained > cur; cur = peakRetained.Load() {
				if peakRetained.CompareAndSwap(cur, retained) {
					break
				}
			}
			return nil
		})

		ctx, lease, release := admitBudgetLease(t)
		base := lease.Used()

		src, err := s.queryVectorized(ctx, model.StreamQueryOptions{
			Name:           "single-table-index",
			TimeRange:      &tr,
			Entities:       entities,
			TagProjection:  proj,
			InvertedFilter: invFilter,
			Order:          &index.OrderBy{Sort: modelv1.Sort_SORT_ASC},
		})
		require.NoError(t, err)

		idxScan, ok := src.(*orderedIndexVecScan)
		require.True(t, ok, "filtered timestamp scan must use incremental index scan")

		var count int
		for {
			b, nextErr := src.NextBatch(ctx)
			require.NoError(t, nextErr)
			if r := idxScan.retainedIndexBytes(); r > peakRetained.Load() {
				peakRetained.Store(r)
			}
			if b == nil {
				break
			}
			count += b.Len
			b.ReleaseOwners()
		}
		src.Release()
		restore()

		require.Equal(t, len(wantTS), count)
		require.Equal(t, base+lease.lookup.Load(), lease.Used(), "lease charge leaked at scale %d", len(wantTS))
		require.Zero(t, vectorized.OutstandingOwnerPins(), "owner pins leaked at scale %d", len(wantTS))
		peakLeaseDelta := lease.peak.Load() - base
		release()

		results[idx] = scaleMeasurement{
			matches:         count,
			peakRetainedIdx: peakRetained.Load(),
			peakServerLease: peakLeaseDelta,
		}
		t.Logf("scale=%d matches=%d peak_retained_index_bytes=%d peak_server_lease_bytes=%d",
			idx, count, results[idx].peakRetainedIdx, results[idx].peakServerLease)
	}

	// Across a 10x increase in matching cardinality at fixed batch size,
	// retained index state and peak server lease must stay bounded, not scale linearly.
	require.LessOrEqual(t, results[2].peakRetainedIdx, results[0].peakRetainedIdx*2+4096,
		"retained index state scaled linearly with cardinality: %+v", results)
	require.LessOrEqual(t, results[2].peakServerLease, results[0].peakServerLease*2+64<<10,
		"server lease memory scaled linearly with cardinality: %+v", results)
}
