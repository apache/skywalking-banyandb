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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/index/posting"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/pool"
	"github.com/apache/skywalking-banyandb/pkg/query"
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
			for _, b := range batches {
				b.ReleaseOwners()
			}
			require.NoError(t, err)
			require.Len(t, elems, 2*rowsPerSeg)
			require.Zero(t, vectorized.OutstandingOwnerPins(), "owner pins leaked")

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
					batch.ReleaseOwners()
				}
				src.Release()
				src.Release()
				require.Equal(t, base+lease.lookup.Load(), lease.Used(), "lease charge leaked on release")
				require.Equal(t, cursors, pool.AllRefsCount()["stream-blockCursor"], "cursors leaked on release")
				require.Zero(t, vectorized.OutstandingOwnerPins(), "owner pins leaked on release")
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
			batch.ReleaseOwners()
			cancel()
			_, err = src.NextBatch(ctx)
			require.ErrorIs(t, err, context.Canceled)
			src.Release()
			require.Equal(t, base+lease.lookup.Load(), lease.Used(), "lease charge leaked on cancel")
			require.Equal(t, cursors, pool.AllRefsCount()["stream-blockCursor"], "cursors leaked on cancel")
			require.Zero(t, vectorized.OutstandingOwnerPins(), "owner pins leaked on cancel")
		})
	}
}

type countingFSReader struct {
	fs.Reader
	reads atomic.Int32
}

func (r *countingFSReader) Read(offset int64, buffer []byte) (int, error) {
	r.reads.Add(1)
	return r.Reader.Read(offset, buffer)
}

type cappedBudgetLease struct {
	query.BudgetLease
	limit uint64
}

func (l *cappedBudgetLease) Charge(bytes uint64) error {
	used := l.BudgetLease.Used()
	if bytes > l.limit || used > l.limit-bytes {
		return &protector.ExhaustedError{
			Reason:    protector.ReasonPerQueryLimit,
			Limit:     l.limit,
			Used:      used,
			Requested: bytes,
		}
	}
	return l.BudgetLease.Charge(bytes)
}

func (l *cappedBudgetLease) Limit() uint64 { return l.limit }

func admitCappedBudgetLease(t *testing.T, extraBytes uint64) (context.Context, *peakLease, uint64, func()) {
	t.Helper()
	budget := protector.QueryBudgetFor(protector.Nop{})
	admitted, release, err := budget.AdmitRequestContext(context.Background(), budgetLimit, 0, 20)
	require.NoError(t, err)
	rawLease, ok := query.BudgetLeaseFromContext(admitted)
	require.True(t, ok)
	base := rawLease.Used()
	capped := &cappedBudgetLease{BudgetLease: rawLease, limit: base + extraBytes}
	peak := &peakLease{BudgetLease: capped}
	return query.WithBudgetLease(admitted, peak), peak, base, release
}

func TestOrderedTSVecScan_SingleCompactedPartManyBlocks(t *testing.T) {
	const (
		numPBMs      = 20
		blocksPerPBM = 10
	)
	require.NoError(t, logger.Init(logger.Logging{Env: "dev", Level: flags.LogLevel}))
	baseTime := time.Now().Add(-24 * time.Hour).Truncate(time.Hour)
	db := openDatabaseWithTTLDays(t, t.TempDir(), 7)
	t.Cleanup(func() { _ = db.Close() })

	type seriesEntry struct {
		series *pbv1.Series
		val    string
	}
	entries := make([]seriesEntry, numPBMs)
	entities := make([][]*modelv1.TagValue, 0, numPBMs)
	var entityDocs index.Documents
	for i := range numPBMs {
		val := fmt.Sprintf("pbm-series-%02d", i)
		ser := &pbv1.Series{
			Subject:      "single-part",
			EntityValues: []*modelv1.TagValue{{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: val}}}},
		}
		require.NoError(t, ser.Marshal())
		entries[i] = seriesEntry{series: ser, val: val}
		entities = append(entities, ser.EntityValues)
		entityDocs = append(entityDocs, index.Document{DocID: uint64(ser.ID), EntityValues: ser.Buffer})
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].series.ID < entries[j].series.ID
	})

	seg, err := db.CreateSegmentIfNotExist(baseTime)
	require.NoError(t, err)
	defer seg.DecRef()
	require.NoError(t, seg.IndexDB().Insert(entityDocs))
	tst, err := seg.CreateTSTableIfNotExist(common.ShardID(0))
	require.NoError(t, err)

	mp := generateMemPart()
	mp.reset()
	bsw := generateBlockWriter()
	defer releaseBlockWriter(bsw)
	bsw.MustInitForMemPart(mp)

	var minTS, maxTS int64
	payload := strings.Repeat("p", 1024)
	for pbmIdx, ent := range entries {
		for blkIdx := range blocksPerPBM {
			ts := baseTime.Add(time.Duration(pbmIdx)*time.Second + time.Duration(blkIdx)*time.Millisecond).UnixNano()
			if minTS == 0 || ts < minTS {
				minTS = ts
			}
			if ts > maxTS {
				maxTS = ts
			}
			elemID := convert.HashStr(fmt.Sprintf("sp-%d-%d", pbmIdx, blkIdx))
			bsw.MustWriteElements(ent.series.ID, []int64{ts}, []uint64{elemID}, [][]tagValues{{
				{
					tag: "benchmark-family",
					values: []*tagValue{
						{tag: entityTagName, value: []byte(ent.val), valueType: pbv1.ValueTypeStr},
						{tag: "filter-tag", value: []byte(payload), valueType: pbv1.ValueTypeStr},
					},
				},
			}})
		}
		bsw.mustFlushPrimaryBlock(bsw.primaryBlockData)
		bsw.primaryBlockData = bsw.primaryBlockData[:0]
	}
	bsw.Flush(&mp.partMetadata, &mp.tagType)
	tst.mustAddMemPart(mp)

	snp := tst.currentSnapshot()
	require.NotNil(t, snp)
	defer snp.decRef()
	parts, partCount := snp.getParts(nil, minTS, maxTS)
	require.Equal(t, 1, partCount)
	require.Len(t, parts[0].primaryBlockMetadata, numPBMs)
	require.Equal(t, uint64(numPBMs*blocksPerPBM), parts[0].partMetadata.BlocksCount)

	schema := &databasev1.Stream{
		Metadata: &commonv1.Metadata{Name: "single-part", Group: "test"},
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
		l:          logger.GetLogger("test-single-part"),
		pm:         protector.Nop{},
		vectorized: vstream.DefaultConfig(),
	}
	s.name, s.group = "single-part", "test"
	var is indexSchema
	is.parse(schema)
	s.indexSchema.Store(is)
	s.tsdb.Store(db)
	tr := timestamp.NewInclusiveTimeRange(time.Unix(0, minTS), time.Unix(0, maxTS))

	for _, tc := range []struct {
		name   string
		sort   modelv1.Sort
		wantTS int64
	}{
		{name: "limit-1-asc", sort: modelv1.Sort_SORT_ASC, wantTS: minTS},
		{name: "limit-1-desc", sort: modelv1.Sort_SORT_DESC, wantTS: maxTS},
	} {
		t.Run(tc.name, func(t *testing.T) {
			origReader := parts[0].primary
			counter := &countingFSReader{Reader: origReader}
			parts[0].primary = counter
			defer func() { parts[0].primary = origReader }()

			ctx, lease, release := admitBudgetLease(t)
			defer release()
			base := lease.Used()

			sqo := model.StreamQueryOptions{
				Name:           "single-part",
				TimeRange:      &tr,
				Entities:       entities,
				TagProjection:  []model.TagProjection{{Family: "benchmark-family", Names: []string{entityTagName, "filter-tag"}}},
				Order:          &index.OrderBy{Sort: tc.sort},
				MaxElementSize: 1,
			}
			src, queryErr := s.queryVectorized(ctx, sqo)
			require.NoError(t, queryErr)
			pipeline, pipeErr := vstream.BuildOrderedStreamPipeline(&testVecSource{src: src, schema: src.Schema()}, src.Schema(), 0, 1, true)
			require.NoError(t, pipeErr)
			require.NoError(t, pipeline.Init(ctx))
			var batches []*vectorized.RecordBatch
			for {
				b, nextErr := pipeline.Next(ctx)
				require.NoError(t, nextErr)
				if b == nil {
					break
				}
				batches = append(batches, b)
			}
			elems, buildErr := BuildElementsFromBatches(batches, sqo.TagProjection)
			for _, b := range batches {
				b.ReleaseOwners()
			}
			require.NoError(t, buildErr)
			require.NoError(t, pipeline.Close())

			require.Len(t, elems, 1)
			require.Equal(t, tc.wantTS, elems[0].Timestamp.AsTime().UnixNano())
			reads := int(counter.reads.Load())
			require.Positive(t, reads)
			require.LessOrEqual(t, reads, 3, "LIMIT 1 must only open leading primary blocks")
			require.Less(t, reads, len(parts[0].primaryBlockMetadata)/3)
			require.Equal(t, base+lease.lookup.Load(), lease.Used(), "lease charge leaked")
			require.Zero(t, vectorized.OutstandingOwnerPins(), "owner pins leaked")
		})
	}

	t.Run("tiny-budget-exhausts-cleanly", func(t *testing.T) {
		ctx, lease, base, release := admitCappedBudgetLease(t, 4096)
		defer release()
		cursors := pool.AllRefsCount()["stream-blockCursor"]

		sqo := model.StreamQueryOptions{
			Name:           "single-part",
			TimeRange:      &tr,
			Entities:       entities,
			TagProjection:  []model.TagProjection{{Family: "benchmark-family", Names: []string{entityTagName, "filter-tag"}}},
			Order:          &index.OrderBy{Sort: modelv1.Sort_SORT_ASC},
			MaxElementSize: 1,
		}
		src, queryErr := s.queryVectorized(ctx, sqo)
		require.NoError(t, queryErr)
		_, nextErr := src.NextBatch(ctx)
		require.ErrorIs(t, nextErr, protector.ErrQueryResourceExhausted)
		src.Release()
		require.Equal(t, base+lease.lookup.Load(), lease.Used(), "lease charge leaked on budget exhaustion")
		require.Equal(t, cursors, pool.AllRefsCount()["stream-blockCursor"], "cursors leaked on budget exhaustion")
		require.Zero(t, vectorized.OutstandingOwnerPins(), "owner pins leaked on budget exhaustion")
	})
}

func TestOrderedIndexVecScan_LargePayloadsAndDuplicatePhysicalRows(t *testing.T) {
	invertedRule := &databasev1.IndexRule{
		Metadata: &commonv1.Metadata{Name: "filter-idx", Id: indexOrderRuleID},
		Tags:     []string{"filter-tag"},
		Type:     databasev1.IndexRule_TYPE_INVERTED,
	}

	makeStream := func(t *testing.T, name string) (*stream, storage.TSDB[*tsTable, option]) {
		t.Helper()
		require.NoError(t, logger.Init(logger.Logging{Env: "dev", Level: flags.LogLevel}))
		db := openDatabaseWithTTLDays(t, t.TempDir(), 7)
		t.Cleanup(func() { _ = db.Close() })
		schema := &databasev1.Stream{
			Metadata: &commonv1.Metadata{Name: name, Group: "test"},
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
			l:          logger.GetLogger("test-" + name),
			pm:         protector.Nop{},
			vectorized: vstream.DefaultConfig(),
		}
		s.name, s.group = name, "test"
		var is indexSchema
		is.parse(schema)
		s.indexSchema.Store(is)
		s.tsdb.Store(db)
		return s, db
	}

	t.Run("large-payloads", func(t *testing.T) {
		const (
			seriesCount   = 60
			rowsPerSeries = 5
			rowCount      = seriesCount * rowsPerSeries
			payloadSize   = 8 << 10
		)
		s, db := makeStream(t, "idx-large-payloads")
		baseTime := time.Now().Add(-2 * time.Hour).Truncate(time.Hour)
		padding := strings.Repeat("L", payloadSize)

		// Spread rows across multiple series so each block is ~40 KiB and fits
		// under the tight 512 KiB budget while total dataset size is ~2.4 MiB.
		var entities [][]*modelv1.TagValue
		var entityDocs index.Documents
		elems := &elements{}
		var sortDocs index.Documents
		var rows []budgetRow
		var minTS, maxTS int64
		idx := 0
		for sIdx := range seriesCount {
			entVal := fmt.Sprintf("e-%02d", sIdx)
			ser := &pbv1.Series{
				Subject:      "idx-large-payloads",
				EntityValues: []*modelv1.TagValue{{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: entVal}}}},
			}
			require.NoError(t, ser.Marshal())
			entities = append(entities, ser.EntityValues)
			entityDocs = append(entityDocs, index.Document{DocID: uint64(ser.ID), EntityValues: ser.Buffer})
			for range rowsPerSeries {
				ts := baseTime.Add(time.Duration(idx) * time.Millisecond).UnixNano()
				if minTS == 0 || ts < minTS {
					minTS = ts
				}
				maxTS = ts
				rank := fmt.Sprintf("%06d", rowCount-1-idx)
				elemID := convert.HashStr(fmt.Sprintf("lp-%d", idx))
				elems.seriesIDs = append(elems.seriesIDs, ser.ID)
				elems.timestamps = append(elems.timestamps, ts)
				elems.elementIDs = append(elems.elementIDs, elemID)
				elems.tagFamilies = append(elems.tagFamilies, []tagValues{{
					tag: "benchmark-family",
					values: []*tagValue{
						{tag: entityTagName, value: []byte(entVal), valueType: pbv1.ValueTypeStr},
						{tag: "filter-tag", value: []byte(rank + padding), valueType: pbv1.ValueTypeStr},
					},
				}})
				sortDocs = append(sortDocs, index.Document{
					DocID:     elemID,
					Timestamp: ts,
					Fields: []index.Field{
						index.NewBytesField(index.FieldKey{IndexRuleID: indexOrderRuleID, SeriesID: ser.ID}, []byte(rank)),
					},
				})
				rows = append(rows, budgetRow{elementID: elemID, ts: ts, rank: rank})
				idx++
			}
		}

		seg, err := db.CreateSegmentIfNotExist(baseTime)
		require.NoError(t, err)
		require.NoError(t, seg.IndexDB().Insert(entityDocs))
		tst, err := seg.CreateTSTableIfNotExist(common.ShardID(0))
		require.NoError(t, err)
		tst.mustAddElements(elems)
		require.NoError(t, tst.Index().Write(sortDocs))
		seg.DecRef()

		tr := timestamp.NewInclusiveTimeRange(time.Unix(0, minTS), time.Unix(0, maxTS))
		for _, tc := range []struct {
			name string
			sort modelv1.Sort
			desc bool
		}{
			{name: "asc", sort: modelv1.Sort_SORT_ASC},
			{name: "desc", sort: modelv1.Sort_SORT_DESC, desc: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx, lease, base, release := admitCappedBudgetLease(t, 512<<10)
				defer release()

				sqo := model.StreamQueryOptions{
					Name:           "idx-large-payloads",
					TimeRange:      &tr,
					Entities:       entities,
					TagProjection:  []model.TagProjection{{Family: "benchmark-family", Names: []string{entityTagName, "filter-tag"}}},
					Order:          &index.OrderBy{Index: invertedRule, Sort: tc.sort},
					MaxElementSize: rowCount,
				}
				src, queryErr := s.queryVectorized(ctx, sqo)
				require.NoError(t, queryErr)
				defer src.Release()

				first, firstErr := src.NextBatch(ctx)
				require.NoError(t, firstErr)
				require.NotNil(t, first)
				require.Positive(t, first.Len)
				// Ownership transfer must keep the output batch charged until ReleaseOwners.
				require.Greater(t, lease.Used(), base+lease.lookup.Load(), "returned batch must remain charged on lease")

				var gotTS []int64
				collect := func(b *vectorized.RecordBatch) {
					tsCol := b.Columns[src.Schema().TimestampIndex()].(*vectorized.TypedColumn[int64]).Data()
					for i := range b.Len {
						gotTS = append(gotTS, tsCol[i])
					}
					b.ReleaseOwners()
				}
				collect(first)
				for {
					b, nextErr := src.NextBatch(ctx)
					require.NoError(t, nextErr)
					if b == nil {
						break
					}
					collect(b)
				}
				src.Release()

				require.Equal(t, base+lease.lookup.Load(), lease.Used(), "lease charge leaked")
				require.LessOrEqual(t, lease.peak.Load(), lease.Limit(), "peak usage exceeded limit")
				require.Zero(t, vectorized.OutstandingOwnerPins(), "owner pins leaked")

				sorted := append([]budgetRow(nil), rows...)
				sort.Slice(sorted, func(i, j int) bool {
					if tc.desc {
						return sorted[i].rank > sorted[j].rank
					}
					return sorted[i].rank < sorted[j].rank
				})
				require.Len(t, gotTS, rowCount)
				for i, want := range sorted {
					require.Equal(t, want.ts, gotTS[i], "row %d timestamp mismatch", i)
				}
			})
		}

		for _, reason := range []string{protector.ReasonSharedPool, protector.ReasonNodeHeadroom} {
			t.Run("node-pressure-fails-fast-"+reason, func(t *testing.T) {
				_, baseLease, base, release := admitCappedBudgetLease(t, 512<<10)
				defer release()

				injected := &failLargeChargeLease{
					BudgetLease: baseLease,
					threshold:   32 << 10,
					reason:      reason,
				}
				ctx := query.WithBudgetLease(context.Background(), injected)
				sqo := model.StreamQueryOptions{
					Name:           "idx-large-payloads",
					TimeRange:      &tr,
					Entities:       entities,
					TagProjection:  []model.TagProjection{{Family: "benchmark-family", Names: []string{entityTagName, "filter-tag"}}},
					Order:          &index.OrderBy{Index: invertedRule, Sort: modelv1.Sort_SORT_ASC},
					MaxElementSize: rowCount,
				}
				src, queryErr := s.queryVectorized(ctx, sqo)
				require.NoError(t, queryErr)
				_, nextErr := src.NextBatch(ctx)
				require.ErrorIs(t, nextErr, protector.ErrQueryResourceExhausted)
				require.Equal(t, int64(1), injected.failures.Load(), "node-level exhaustion must fail fast without shrinking sub-windows")
				src.Release()
				require.Equal(t, base+baseLease.lookup.Load(), baseLease.Used(), "lease charge leaked on node-pressure exhaustion")
				require.Zero(t, vectorized.OutstandingOwnerPins(), "owner pins leaked on node-pressure exhaustion")
			})
		}
	})

	t.Run("duplicate-physical-rows", func(t *testing.T) {
		const (
			dupCount    = 25
			payloadSize = 4 << 10
		)
		s, db := makeStream(t, "idx-dup-rows")
		baseTime := time.Now().Add(-2 * time.Hour).Truncate(time.Hour)
		ser := &pbv1.Series{
			Subject:      "idx-dup-rows",
			EntityValues: []*modelv1.TagValue{{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "e0"}}}},
		}
		require.NoError(t, ser.Marshal())

		ts := baseTime.UnixNano()
		elemID := convert.HashStr("dup-single-hit")
		elems := &elements{}
		for i := range dupCount {
			val := fmt.Sprintf("dup-%02d-%s", i, strings.Repeat("D", payloadSize))
			elems.seriesIDs = append(elems.seriesIDs, ser.ID)
			elems.timestamps = append(elems.timestamps, ts)
			elems.elementIDs = append(elems.elementIDs, elemID)
			elems.tagFamilies = append(elems.tagFamilies, []tagValues{{
				tag: "benchmark-family",
				values: []*tagValue{
					{tag: entityTagName, value: []byte("e0"), valueType: pbv1.ValueTypeStr},
					{tag: "filter-tag", value: []byte(val), valueType: pbv1.ValueTypeStr},
				},
			}})
		}
		sortDocs := index.Documents{{
			DocID:     elemID,
			Timestamp: ts,
			Fields: []index.Field{
				index.NewBytesField(index.FieldKey{IndexRuleID: indexOrderRuleID, SeriesID: ser.ID}, []byte("000001")),
			},
		}}

		seg, err := db.CreateSegmentIfNotExist(baseTime)
		require.NoError(t, err)
		require.NoError(t, seg.IndexDB().Insert(index.Documents{{DocID: uint64(ser.ID), EntityValues: ser.Buffer}}))
		tst, err := seg.CreateTSTableIfNotExist(common.ShardID(0))
		require.NoError(t, err)
		tst.mustAddElements(elems)
		require.NoError(t, tst.Index().Write(sortDocs))
		seg.DecRef()

		tr := timestamp.NewInclusiveTimeRange(time.Unix(0, ts), time.Unix(0, ts))
		sqo := model.StreamQueryOptions{
			Name:           "idx-dup-rows",
			TimeRange:      &tr,
			Entities:       [][]*modelv1.TagValue{ser.EntityValues},
			TagProjection:  []model.TagProjection{{Family: "benchmark-family", Names: []string{entityTagName, "filter-tag"}}},
			Order:          &index.OrderBy{Index: invertedRule, Sort: modelv1.Sort_SORT_ASC},
			MaxElementSize: dupCount,
		}

		t.Run("moderate-tight-budget", func(t *testing.T) {
			ctx, lease, base, release := admitCappedBudgetLease(t, 512<<10)
			defer release()

			src, queryErr := s.queryVectorized(ctx, sqo)
			require.NoError(t, queryErr)
			var totalRows int
			for {
				b, nextErr := src.NextBatch(ctx)
				require.NoError(t, nextErr)
				if b == nil {
					break
				}
				totalRows += b.Len
				b.ReleaseOwners()
			}
			src.Release()
			require.Equal(t, dupCount, totalRows)
			require.LessOrEqual(t, lease.peak.Load(), lease.Limit())
			require.Equal(t, base+lease.lookup.Load(), lease.Used(), "lease charge leaked")
			require.Zero(t, vectorized.OutstandingOwnerPins(), "owner pins leaked")
		})

		t.Run("ultra-tight-budget-exhausts-cleanly", func(t *testing.T) {
			// 25 * 4 KiB rows need > 100 KiB for staged and another > 100 KiB for out.
			ctx, lease, base, release := admitCappedBudgetLease(t, 128<<10)
			defer release()
			cursors := pool.AllRefsCount()["stream-blockCursor"]

			src, queryErr := s.queryVectorized(ctx, sqo)
			require.NoError(t, queryErr)
			_, nextErr := src.NextBatch(ctx)
			require.ErrorIs(t, nextErr, protector.ErrQueryResourceExhausted)
			src.Release()
			require.Equal(t, base+lease.lookup.Load(), lease.Used(), "lease charge leaked on exhaustion")
			require.Equal(t, cursors, pool.AllRefsCount()["stream-blockCursor"], "cursors leaked on exhaustion")
			require.Zero(t, vectorized.OutstandingOwnerPins(), "owner pins leaked on exhaustion")
		})
	})
}

type failLargeChargeLease struct {
	query.BudgetLease
	reason    string
	threshold uint64
	failures  atomic.Int64
}

func (l *failLargeChargeLease) Charge(bytes uint64) error {
	if bytes >= l.threshold {
		l.failures.Add(1)
		return &protector.ExhaustedError{
			Reason:    l.reason,
			Limit:     l.Limit(),
			Used:      l.Used(),
			Requested: bytes,
		}
	}
	return l.BudgetLease.Charge(bytes)
}
