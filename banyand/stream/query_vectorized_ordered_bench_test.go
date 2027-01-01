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
	"bufio"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"runtime"
	rtmetrics "runtime/metrics"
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
	"github.com/apache/skywalking-banyandb/pkg/index/native"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/pool"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/test/flags"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

const (
	// Mirrors pkg/query/vectorized/stream/distinct.go: 24 B per unique row, rounded up to 4 KiB slab.
	benchSeenEntryBytes = 24
	benchSlabBytes      = 4096

	benchGenerousProtectorLimit = 2 << 30   // 2 GiB protector limit -> 64 MiB per-query lease (limit/32)
	benchTightProtectorLimit    = 128 << 20 // 128 MiB protector limit -> 4 MiB per-query lease (limit/32)
)

// benchFixedMemory supplies a deterministic protector limit so QueryBudget
// assigns an exact per-query lease (pool = limit/4, maxQuery = limit/32).
type benchFixedMemory struct {
	protector.Nop
	limit uint64
}

func (m *benchFixedMemory) GetLimit() uint64      { return m.limit }
func (m *benchFixedMemory) AvailableBytes() int64 { return int64(m.limit) }

type benchCountingReader struct {
	fs.Reader
	reads atomic.Int64
	bytes atomic.Int64
}

func (r *benchCountingReader) Read(offset int64, buffer []byte) (int, error) {
	n, err := r.Reader.Read(offset, buffer)
	r.reads.Add(1)
	r.bytes.Add(int64(n))
	return n, err
}

type benchStorageSnap struct {
	primaryReads int64
	dataReads    int64
	storageBytes int64
}

type benchStorageCounters struct {
	restore func()
	primary []*benchCountingReader
	data    []*benchCountingReader
	extra   []*benchCountingReader
}

func (c *benchStorageCounters) snapshot() benchStorageSnap {
	var snap benchStorageSnap
	for _, r := range c.primary {
		snap.primaryReads += r.reads.Load()
		snap.storageBytes += r.bytes.Load()
	}
	for _, r := range c.data {
		snap.dataReads += r.reads.Load()
		snap.storageBytes += r.bytes.Load()
	}
	for _, r := range c.extra {
		snap.storageBytes += r.bytes.Load()
	}
	return snap
}

func wrapBenchStorageReaders(t *testing.T, s *stream, tr timestamp.TimeRange) *benchStorageCounters {
	t.Helper()
	db, err := s.getTSDB()
	require.NoError(t, err)
	segments, err := db.SelectSegments(tr, true)
	require.NoError(t, err)

	minTS := tr.Start.UnixNano()
	maxTS := tr.End.UnixNano()
	type restoreEntry struct {
		p       *part
		primary fs.Reader
		ts      fs.Reader
		tfs     map[string]fs.Reader
	}
	var (
		snps     []*snapshot
		entries  []restoreEntry
		seenPart = make(map[*part]struct{})
		counters = &benchStorageCounters{}
	)
	for _, seg := range segments {
		tabs, _ := seg.Tables()
		for _, tab := range tabs {
			snp := tab.currentSnapshot()
			if snp == nil {
				continue
			}
			snps = append(snps, snp)
			parts, _ := snp.getParts(nil, minTS, maxTS)
			for _, p := range parts {
				if _, dup := seenPart[p]; dup {
					continue
				}
				seenPart[p] = struct{}{}
				origTF := make(map[string]fs.Reader, len(p.tagFamilies))
				for name, r := range p.tagFamilies {
					origTF[name] = r
					cr := &benchCountingReader{Reader: r}
					p.tagFamilies[name] = cr
					counters.extra = append(counters.extra, cr)
				}
				entry := restoreEntry{
					p:       p,
					primary: p.primary,
					ts:      p.timestamps,
					tfs:     origTF,
				}
				primCR := &benchCountingReader{Reader: p.primary}
				dataCR := &benchCountingReader{Reader: p.timestamps}
				p.primary = primCR
				p.timestamps = dataCR
				counters.primary = append(counters.primary, primCR)
				counters.data = append(counters.data, dataCR)
				entries = append(entries, entry)
			}
		}
	}
	counters.restore = func() {
		for _, e := range entries {
			e.p.primary = e.primary
			e.p.timestamps = e.ts
			for name, r := range e.tfs {
				e.p.tagFamilies[name] = r
			}
		}
		for _, snp := range snps {
			snp.decRef()
		}
		for _, seg := range segments {
			seg.DecRef()
		}
	}
	return counters
}

func benchReadProcStatusBytes(field string) uint64 {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return 0
	}
	defer func() { _ = f.Close() }()
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, field+":") {
			continue
		}
		parts := strings.Fields(line[len(field)+1:])
		if len(parts) == 0 {
			return 0
		}
		kb, parseErr := strconv.ParseUint(parts[0], 10, 64)
		if parseErr != nil {
			return 0
		}
		return kb * 1024
	}
	return 0
}

func benchReadHeapInuseBytes() uint64 {
	samples := []rtmetrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/heap/unused:bytes"},
	}
	rtmetrics.Read(samples)
	var total uint64
	for _, s := range samples {
		if s.Value.Kind() == rtmetrics.KindUint64 {
			total += s.Value.Uint64()
		}
	}
	return total
}

func benchSampleMemoryPeak(stop <-chan struct{}) (uint64, uint64) {
	var peakHeap, peakRSS uint64
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	record := func() {
		if heap := benchReadHeapInuseBytes(); heap > peakHeap {
			peakHeap = heap
		}
		if rss := benchReadProcStatusBytes("VmRSS"); rss > peakRSS {
			peakRSS = rss
		}
	}
	record()
	for {
		select {
		case <-stop:
			record()
			return peakHeap, peakRSS
		case <-ticker.C:
			record()
		}
	}
}

func benchEstimateDedupBytes(uniqueRows uint64) uint64 {
	if uniqueRows == 0 {
		return 0
	}
	raw := uniqueRows * benchSeenEntryBytes
	return ((raw + benchSlabBytes - 1) / benchSlabBytes) * benchSlabBytes
}

func isBenchResourceExhausted(err error) bool {
	if errors.Is(err, protector.ErrQueryResourceExhausted) {
		return true
	}
	var commonErr *common.Error
	if errors.As(err, &commonErr) && commonErr.Status() == modelv1.Status_STATUS_RESOURCE_EXHAUSTED {
		return true
	}
	return false
}

// openOrderedBenchDB opens a real TSDB whose mergePolicy never merges benchmark
// parts, keeping overlapping multi-PBM parts deterministic. A zero flushTimeout
// flushes each memory part on its own without merging it in memory.
func openOrderedBenchDB(t *testing.T, path string, ttlDays int, flushTimeout time.Duration) storage.TSDB[*tsTable, option] {
	t.Helper()
	opts := storage.TSDBOpts[*tsTable, option]{
		ShardNum:                1,
		Location:                path,
		TSTableCreator:          newTSTable,
		TSTableCreatorWithLease: newTSTableWithLease,
		RootLeaseFactory: func(lock fs.File, root string) (storage.RootLease, error) {
			return native.NewFileRootLease(lock, root)
		},
		SegmentInterval: storage.IntervalRule{Unit: storage.DAY, Num: 1},
		TTL:             storage.IntervalRule{Unit: storage.DAY, Num: ttlDays},
		Option: option{
			flushTimeout: flushTimeout,
			mergePolicy:  newMergePolicy(64, 100, run.Bytes(math.MaxInt64)),
			protector:    protector.Nop{},
		},
	}
	db, err := storage.OpenTSDB(
		common.SetPosition(context.Background(), func(p common.Position) common.Position {
			p.Module = "stream"
			p.Database = "ordered-bench"
			return p
		}),
		opts, nil, testGroupName,
	)
	require.NoError(t, err)
	return db
}

type orderedBenchFixtureSpec struct {
	name             string
	segments         int
	partsPerSeg      int
	seriesCount      int
	seriesPerPBM     int
	blocksPerSeries  int
	rowsPerBlock     int
	payloadBytes     int
	populateIndex    bool
	isolatedMemParts bool
}

type orderedBenchFixture struct {
	s           *stream
	tr          timestamp.TimeRange
	entities    [][]*modelv1.TagValue
	totalRows   int
	totalParts  int
	totalPBMs   int
	totalBlocks int
}

func buildOrderedBenchFixture(t *testing.T, spec orderedBenchFixtureSpec) orderedBenchFixture {
	t.Helper()
	require.NoError(t, logger.Init(logger.Logging{Env: "dev", Level: flags.LogLevel}))
	baseTime := time.Now().Add(-time.Duration(spec.segments+1) * 24 * time.Hour).Truncate(time.Hour)
	// Readers are counted by wrapping the parts of the current snapshot, so a
	// flush during a measured run would swap in an uncounted part.
	var flushTimeout time.Duration
	if spec.isolatedMemParts {
		flushTimeout = time.Hour
	}
	db := openOrderedBenchDB(t, t.TempDir(), 2*spec.segments+2, flushTimeout)
	t.Cleanup(func() { _ = db.Close() })

	type seriesEntry struct {
		series *pbv1.Series
		val    string
	}
	entries := make([]seriesEntry, spec.seriesCount)
	entities := make([][]*modelv1.TagValue, 0, spec.seriesCount)
	var entityDocs index.Documents
	for i := range spec.seriesCount {
		val := fmt.Sprintf("bench-s-%04d", i)
		ser := &pbv1.Series{
			Subject:      spec.name,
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

	totalRowsExpected := spec.segments * spec.partsPerSeg * spec.seriesCount * spec.blocksPerSeries * spec.rowsPerBlock
	padding := strings.Repeat("V", spec.payloadBytes)
	rankMul := 7919
	if totalRowsExpected > 1 {
		for gcd(rankMul, totalRowsExpected) != 1 {
			rankMul += 2
		}
	}

	var (
		minTS, maxTS int64
		position     int
	)
	for segIdx := range spec.segments {
		segTime := baseTime.Add(time.Duration(segIdx) * 24 * time.Hour)
		segBase := segTime.UnixNano()
		seg, err := db.CreateSegmentIfNotExist(segTime)
		require.NoError(t, err)
		require.NoError(t, seg.IndexDB().Insert(entityDocs))
		tst, err := seg.CreateTSTableIfNotExist(common.ShardID(0))
		require.NoError(t, err)

		var sortDocs index.Documents
		if spec.populateIndex {
			segRows := spec.partsPerSeg * spec.seriesCount * spec.blocksPerSeries * spec.rowsPerBlock
			sortDocs = make(index.Documents, 0, segRows)
		}
		for partIdx := range spec.partsPerSeg {
			mp := generateMemPart()
			mp.reset()
			if spec.isolatedMemParts {
				// Keep fixture parts independent of the background in-memory merger.
				mp.segmentID = int64(partIdx + 1)
			}
			bsw := generateBlockWriter()
			bsw.MustInitForMemPart(mp)

			// Offset each part by 2s while staggered PBM bands span 10s each so all
			// parts in a segment overlap across nearly the entire segment range.
			partShift := int64(partIdx) * int64(2*time.Second)
			for sIdx, ent := range entries {
				pbmBand := int64(sIdx/spec.seriesPerPBM) * int64(10*time.Second)
				seriesShift := int64(sIdx%spec.seriesPerPBM) * int64(100*time.Millisecond)
				for bIdx := range spec.blocksPerSeries {
					blockShift := int64(bIdx) * int64(20*time.Millisecond)
					timestamps := make([]int64, spec.rowsPerBlock)
					elemIDs := make([]uint64, spec.rowsPerBlock)
					tagFams := make([][]tagValues, spec.rowsPerBlock)
					for rIdx := range spec.rowsPerBlock {
						ts := segBase + partShift + pbmBand + seriesShift + blockShift + int64(rIdx)*int64(time.Millisecond)
						if minTS == 0 || ts < minTS {
							minTS = ts
						}
						maxTS = max(maxTS, ts)
						rankVal := (position * rankMul) % max(totalRowsExpected, 1)
						rank := fmt.Sprintf("%06d", rankVal)
						elemID := convert.HashStr(fmt.Sprintf("%s-%d-%d-%d-%d-%d", spec.name, segIdx, partIdx, sIdx, bIdx, rIdx))
						position++

						payload := rank
						if len(padding) > len(rank) {
							payload = rank + padding[len(rank):]
						}
						timestamps[rIdx] = ts
						elemIDs[rIdx] = elemID
						tagFams[rIdx] = []tagValues{{
							tag: "benchmark-family",
							values: []*tagValue{
								{tag: entityTagName, value: []byte(ent.val), valueType: pbv1.ValueTypeStr},
								{tag: "filter-tag", value: []byte(payload), valueType: pbv1.ValueTypeStr},
							},
						}}
						if spec.populateIndex {
							sortDocs = append(sortDocs, index.Document{
								DocID:     elemID,
								Timestamp: ts,
								Fields: []index.Field{
									index.NewBytesField(index.FieldKey{IndexRuleID: indexOrderRuleID, SeriesID: ent.series.ID}, []byte(rank)),
								},
							})
						}
					}
					bsw.MustWriteElements(ent.series.ID, timestamps, elemIDs, tagFams)
				}
				if (sIdx+1)%spec.seriesPerPBM == 0 || sIdx == len(entries)-1 {
					bsw.mustFlushPrimaryBlock(bsw.primaryBlockData)
					bsw.primaryBlockData = bsw.primaryBlockData[:0]
				}
			}
			bsw.Flush(&mp.partMetadata, &mp.tagType)
			releaseBlockWriter(bsw)
			tst.mustAddMemPart(mp)
		}
		if spec.populateIndex && len(sortDocs) > 0 {
			require.NoError(t, tst.Index().Write(sortDocs))
		}
		if !spec.isolatedMemParts {
			requireFlushedParts(t, tst)
		}
		seg.DecRef()
	}

	tr := timestamp.NewInclusiveTimeRange(time.Unix(0, minTS), time.Unix(0, maxTS))
	var totalParts, totalPBMs, totalBlocks int
	segs, err := db.SelectSegments(tr, true)
	require.NoError(t, err)
	for _, seg := range segs {
		tabs, _ := seg.Tables()
		for _, tab := range tabs {
			snp := tab.currentSnapshot()
			if snp == nil {
				continue
			}
			parts, _ := snp.getParts(nil, minTS, maxTS)
			totalParts += len(parts)
			for _, p := range parts {
				totalPBMs += len(p.primaryBlockMetadata)
				totalBlocks += int(p.partMetadata.BlocksCount)
			}
			snp.decRef()
		}
		seg.DecRef()
	}

	schema := &databasev1.Stream{
		Metadata: &commonv1.Metadata{Name: spec.name, Group: "test"},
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
		l:          logger.GetLogger("bench-" + spec.name),
		pm:         protector.Nop{},
		vectorized: vstream.DefaultConfig(),
	}
	s.name, s.group = spec.name, "test"
	var is indexSchema
	is.parse(schema)
	s.indexSchema.Store(is)
	s.tsdb.Store(db)
	return orderedBenchFixture{
		s:           s,
		tr:          tr,
		entities:    entities,
		totalRows:   position,
		totalParts:  totalParts,
		totalPBMs:   totalPBMs,
		totalBlocks: totalBlocks,
	}
}

// requireFlushedParts waits until no memory part remains in the current snapshot.
func requireFlushedParts(t *testing.T, tst *tsTable) {
	t.Helper()
	require.Eventually(t, func() bool {
		snp := tst.currentSnapshot()
		if snp == nil {
			return false
		}
		defer snp.decRef()
		for _, pw := range snp.parts {
			if pw.mp != nil {
				return false
			}
		}
		return true
	}, 30*time.Second, 10*time.Millisecond, "fixture parts must be flushed before readers are wrapped")
}

func gcd(a, b int) int {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// openLegacyStreamVecScan mirrors stream.queryVectorized's fallback setup for
// streamVecScan so both benchmark paths scan the exact same segments, series,
// schema, batch size, memory tracker, and budget lease.
func openLegacyStreamVecScan(ctx context.Context, s *stream, sqo model.StreamQueryOptions) (vecScanSource, error) {
	if err := validateQueryInput(sqo); err != nil {
		return nil, err
	}
	tsdb, err := s.getTSDB()
	if err != nil {
		return nil, err
	}
	indexOrder := sqo.Order != nil && sqo.Order.Index != nil
	var orderTagFamily, orderTagName string
	if indexOrder {
		orderTagFamily, orderTagName = s.resolveOrderTag(sqo)
	}
	schema := vstream.BuildStreamBatchSchema(sqo.TagProjection, orderTagFamily, orderTagName)

	segments, err := tsdb.SelectSegments(*sqo.TimeRange, true)
	if err != nil {
		return nil, err
	}
	if len(segments) < 1 {
		return emptyVecScan{schema: schema}, nil
	}

	series := prepareSeriesData(sqo)
	schemaTagTypes := make(map[string]pbv1.ValueType)
	for _, tf := range s.schema.GetTagFamilies() {
		for _, tag := range tf.GetTags() {
			vt := pbv1.TagValueSpecToValueType(tag.GetType())
			if vt != pbv1.ValueTypeUnknown {
				schemaTagTypes[tag.GetName()] = vt
			}
		}
	}

	batchSize := s.vectorized.BatchSize
	if batchSize <= 0 {
		batchSize = vectorized.DefaultBatchSize
	}
	var mem *vectorized.MemoryTracker
	if s.vectorized.QueryMemoryMiB > 0 {
		mem = vectorized.NewMemoryTracker(int64(s.vectorized.QueryMemoryMiB) << 20)
	}

	qo := prepareQueryOptions(sqo, schemaTagTypes)
	tr := index.NewIntRangeOpts(qo.minTimestamp, qo.maxTimestamp, true, true)
	asc := sqo.Order == nil || sqo.Order.Sort != modelv1.Sort_SORT_DESC

	var lease query.BudgetLease
	if admittedLease, admitted := query.BudgetLeaseFromContext(ctx); admitted {
		lease = admittedLease
	}
	return &streamVecScan{
		sm:             s,
		segments:       segments,
		series:         series,
		qo:             qo,
		tr:             &tr,
		schema:         schema,
		mem:            mem,
		lease:          lease,
		batchSize:      batchSize,
		asc:            asc,
		indexOrder:     indexOrder,
		orderTagFamily: orderTagFamily,
		orderTagName:   orderTagName,
		tmpBlock:       generateBlock(),
	}, nil
}

type benchRowKey struct {
	ts     int64
	elemID uint64
}

type benchPathMode int

const (
	benchPathOldSortBreaker benchPathMode = iota
	benchPathNewOrdered
	benchPathNewOrderedNoDedup
)

func (m benchPathMode) String() string {
	switch m {
	case benchPathOldSortBreaker:
		return "old-sort-breaker"
	case benchPathNewOrdered:
		return "new-ordered"
	case benchPathNewOrderedNoDedup:
		return "new-ordered-nodedup"
	default:
		return "unknown"
	}
}

type orderedBenchCase struct {
	order          *index.OrderBy
	name           string
	fixture        orderedBenchFixture
	protectorLimit uint64
	limit          uint32
	desc           bool
}

type orderedBenchResult struct {
	name           string
	path           string
	outcome        string
	rowKeys        []benchRowKey
	firstSnap      benchStorageSnap
	totalSnap      benchStorageSnap
	firstChunk     time.Duration
	total          time.Duration
	peakLease      uint64
	dedupEst       uint64
	nonDedupPeak   uint64
	heapPeakBytes  uint64
	rssPeakBytes   uint64
	rowsOut        int
	usedOrderedAPI bool
}

func runOrderedBenchCase(t *testing.T, tc orderedBenchCase, mode benchPathMode) orderedBenchResult {
	t.Helper()
	runtime.GC()
	baseHeap := benchReadHeapInuseBytes()

	budget := protector.NewQueryBudget(&benchFixedMemory{limit: tc.protectorLimit})
	admitted, release, err := budget.AdmitStreamContext(context.Background())
	require.NoError(t, err)
	defer release()
	rawLease, ok := query.BudgetLeaseFromContext(admitted)
	require.True(t, ok)
	base := rawLease.Used()
	peak := &peakLease{BudgetLease: rawLease}
	ctx := query.WithBudgetLease(admitted, peak)

	cursorsBefore := pool.AllRefsCount()["stream-blockCursor"]
	require.Zero(t, vectorized.OutstandingOwnerPins(), "pre-run owner pins must be zero")

	counters := wrapBenchStorageReaders(t, tc.fixture.s, tc.fixture.tr)
	defer counters.restore()

	sqo := model.StreamQueryOptions{
		Name:           tc.fixture.s.name,
		TimeRange:      &tc.fixture.tr,
		Entities:       tc.fixture.entities,
		TagProjection:  []model.TagProjection{{Family: "benchmark-family", Names: []string{entityTagName, "filter-tag"}}},
		Order:          tc.order,
		MaxElementSize: int(tc.limit),
	}

	stopSample := make(chan struct{})
	sampleDone := make(chan [2]uint64, 1)
	go func() {
		h, r := benchSampleMemoryPeak(stopSample)
		sampleDone <- [2]uint64{h, r}
	}()

	start := time.Now()
	var (
		src        vecScanSource
		pipeline   *vectorized.Pipeline
		runErr     error
		firstChunk time.Duration
		firstSnap  benchStorageSnap
		gotFirst   bool
		rowKeys    []benchRowKey
		orderedAPI bool
	)

	if mode == benchPathOldSortBreaker {
		src, runErr = openLegacyStreamVecScan(ctx, tc.fixture.s, sqo)
	} else {
		src, runErr = tc.fixture.s.queryVectorized(ctx, sqo)
		if runErr == nil {
			orderedSrc, isOrdered := src.(executor.OrderedStreamVecScanSource)
			orderedAPI = isOrdered && orderedSrc.Ordered()
			require.True(t, orderedAPI, "%s (%s) must return an ordered storage cursor", tc.name, mode)
		}
	}

	if runErr == nil {
		batchSize := tc.fixture.s.vectorized.BatchSize
		switch mode {
		case benchPathOldSortBreaker:
			pipeline, runErr = vstream.BuildStreamMergePipeline(
				&testVecSource{src: src, schema: src.Schema()}, src.Schema(), tc.desc, 0, tc.limit, batchSize, int(tc.limit),
			)
		case benchPathNewOrdered:
			pipeline, runErr = vstream.BuildOrderedStreamPipeline(
				&testVecSource{src: src, schema: src.Schema()}, src.Schema(), 0, tc.limit, true,
			)
		case benchPathNewOrderedNoDedup:
			pipeline, runErr = vstream.BuildOrderedStreamPipeline(
				&testVecSource{src: src, schema: src.Schema()}, src.Schema(), 0, tc.limit, false,
			)
		}
	}

	if runErr != nil {
		if src != nil {
			src.Release()
		}
	} else {
		runErr = pipeline.Init(ctx)
		if runErr == nil {
			schema := src.Schema()
			tsIdx := schema.TimestampIndex()
			elemIdx := schema.ElementIDIndex()
			for {
				batch, nextErr := pipeline.Next(ctx)
				if nextErr != nil {
					runErr = nextErr
					break
				}
				if batch == nil {
					break
				}
				active := batch.ActiveLen()
				if active > 0 && !gotFirst {
					gotFirst = true
					firstChunk = time.Since(start)
					firstSnap = counters.snapshot()
				}
				if active > 0 {
					tsData := batch.Columns[tsIdx].(*vectorized.TypedColumn[int64]).Data()
					elemData := batch.Columns[elemIdx].(*vectorized.TypedColumn[int64]).Data()
					if batch.Selection == nil {
						for i := range batch.Len {
							rowKeys = append(rowKeys, benchRowKey{
								ts:     tsData[i],
								elemID: vstream.ColumnToElementID(elemData[i]),
							})
						}
					} else {
						for _, idx := range batch.Selection {
							rowKeys = append(rowKeys, benchRowKey{
								ts:     tsData[idx],
								elemID: vstream.ColumnToElementID(elemData[idx]),
							})
						}
					}
				}
				batch.ReleaseOwners()
			}
		}
		require.NoError(t, pipeline.Close())
	}

	total := time.Since(start)
	totalSnap := counters.snapshot()
	close(stopSample)
	peaks := <-sampleDone

	// Verify zero leaks on every run, including RESOURCE_EXHAUSTED paths.
	require.Equal(t, base+peak.lookup.Load(), peak.Used(), "%s (%s) lease charge leaked", tc.name, mode)
	require.Equal(t, cursorsBefore, pool.AllRefsCount()["stream-blockCursor"], "%s (%s) blockCursor leaked", tc.name, mode)
	require.Zero(t, vectorized.OutstandingOwnerPins(), "%s (%s) owner pins leaked", tc.name, mode)

	outcome := "ok"
	if runErr != nil {
		if !isBenchResourceExhausted(runErr) {
			t.Fatalf("%s (%s) unexpected error: %v", tc.name, mode, runErr)
		}
		outcome = "RESOURCE_EXHAUSTED"
	}

	var peakHeld uint64
	if p := peak.peak.Load(); p > base {
		peakHeld = p - base
	}
	var dedupEst uint64
	if mode != benchPathNewOrderedNoDedup {
		dedupEst = benchEstimateDedupBytes(uint64(len(rowKeys)))
	}
	var nonDedupPeak uint64
	if peakHeld > dedupEst {
		nonDedupPeak = peakHeld - dedupEst
	}
	var heapDelta uint64
	if peaks[0] > baseHeap {
		heapDelta = peaks[0] - baseHeap
	}

	return orderedBenchResult{
		name:           tc.name,
		path:           mode.String(),
		outcome:        outcome,
		rowsOut:        len(rowKeys),
		firstChunk:     firstChunk,
		total:          total,
		firstSnap:      firstSnap,
		totalSnap:      totalSnap,
		peakLease:      peakHeld,
		dedupEst:       dedupEst,
		nonDedupPeak:   nonDedupPeak,
		heapPeakBytes:  heapDelta,
		rssPeakBytes:   peaks[1],
		rowKeys:        rowKeys,
		usedOrderedAPI: orderedAPI,
	}
}

func assertOrderedBenchParity(t *testing.T, tc orderedBenchCase, results []orderedBenchResult) {
	t.Helper()
	var ref *orderedBenchResult
	for i := range results {
		r := &results[i]
		if r.outcome != "ok" {
			continue
		}
		if ref == nil {
			ref = r
			continue
		}
		require.Equal(t, ref.rowsOut, r.rowsOut, "%s: row count mismatch between %s and %s", tc.name, ref.path, r.path)
		require.Equal(t, ref.rowKeys, r.rowKeys, "%s: (ts, elemID) parity mismatch between %s and %s", tc.name, ref.path, r.path)
	}
}

func benchFmtKB(b uint64) string {
	if b >= 1<<20 {
		return fmt.Sprintf("%.2fMiB", float64(b)/(1<<20))
	}
	return fmt.Sprintf("%.1fKiB", float64(b)/(1<<10))
}

func formatOrderedBenchTable(results []orderedBenchResult) string {
	var sb strings.Builder
	sb.WriteString("\n")
	sb.WriteString("| case | path | outcome | rows_out | first_chunk | total | pbm_reads(1st/tot) | blk_reads(1st/tot) | read_bytes(1st/tot) ")
	sb.WriteString("| peak_lease | dedup_est | non_dedup_peak | heap_peak | rss_peak |\n")
	sb.WriteString("| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	for _, r := range results {
		fmt.Fprintf(&sb,
			"| %s | %s | %s | %d | %.2fms | %.2fms | %d/%d | %d/%d | %s/%s | %s | %s | %s | %s | %s |\n",
			r.name, r.path, r.outcome, r.rowsOut,
			float64(r.firstChunk.Microseconds())/1000.0,
			float64(r.total.Microseconds())/1000.0,
			r.firstSnap.primaryReads, r.totalSnap.primaryReads,
			r.firstSnap.dataReads, r.totalSnap.dataReads,
			benchFmtKB(uint64(r.firstSnap.storageBytes)), benchFmtKB(uint64(r.totalSnap.storageBytes)),
			benchFmtKB(r.peakLease),
			benchFmtKB(r.dedupEst),
			benchFmtKB(r.nonDedupPeak),
			benchFmtKB(r.heapPeakBytes),
			benchFmtKB(r.rssPeakBytes),
		)
	}
	return sb.String()
}

func benchInvertedRule() *databasev1.IndexRule {
	return &databasev1.IndexRule{
		Metadata: &commonv1.Metadata{Name: "filter-idx", Id: indexOrderRuleID},
		Tags:     []string{"filter-tag"},
		Type:     databasev1.IndexRule_TYPE_INVERTED,
	}
}

// TestOrderedStorageBenchSmoke always runs in CI to keep the real-storage cursor
// benchmark helpers, counting readers, parity checks, and leak checks healthy.
func TestOrderedStorageBenchSmoke(t *testing.T) {
	fixture := buildOrderedBenchFixture(t, orderedBenchFixtureSpec{
		name:            "ordered-smoke",
		segments:        2,
		partsPerSeg:     2,
		seriesCount:     10,
		seriesPerPBM:    5,
		blocksPerSeries: 2,
		rowsPerBlock:    2,
		payloadBytes:    1024,
		populateIndex:   true,
	})
	// 2 segs * 2 parts * 10 series * 2 blocks * 2 rows = 160 rows (~160 KiB).
	require.Equal(t, 160, fixture.totalRows)
	require.Equal(t, 4, fixture.totalParts)
	require.Equal(t, 8, fixture.totalPBMs)

	idxRule := benchInvertedRule()
	cases := []orderedBenchCase{
		{
			name:           "smoke/ts-asc/limit=20",
			fixture:        fixture,
			order:          &index.OrderBy{Sort: modelv1.Sort_SORT_ASC},
			limit:          20,
			protectorLimit: benchGenerousProtectorLimit,
		},
		{
			name:           "smoke/ts-desc/limit=20",
			fixture:        fixture,
			order:          &index.OrderBy{Sort: modelv1.Sort_SORT_DESC},
			desc:           true,
			limit:          20,
			protectorLimit: benchGenerousProtectorLimit,
		},
		{
			name:           "smoke/idx-asc/limit=20",
			fixture:        fixture,
			order:          &index.OrderBy{Index: idxRule, Sort: modelv1.Sort_SORT_ASC},
			limit:          20,
			protectorLimit: benchGenerousProtectorLimit,
		},
	}

	modes := []benchPathMode{benchPathOldSortBreaker, benchPathNewOrdered, benchPathNewOrderedNoDedup}
	var all []orderedBenchResult
	for _, tc := range cases {
		var caseRes []orderedBenchResult
		for _, mode := range modes {
			res := runOrderedBenchCase(t, tc, mode)
			require.Equal(t, "ok", res.outcome, "%s (%s) must succeed", tc.name, mode)
			require.Equal(t, 20, res.rowsOut)
			require.Positive(t, res.firstSnap.primaryReads)
			require.Positive(t, res.firstSnap.dataReads)
			require.Positive(t, res.totalSnap.storageBytes)
			caseRes = append(caseRes, res)
			all = append(all, res)
		}
		assertOrderedBenchParity(t, tc, caseRes)
	}
	t.Logf("%s", formatOrderedBenchTable(all))
}

// TestOrderedStorageCursorComparison compares the real ordered storage cursors
// (orderedTSVecScan and orderedIndexVecScan) against the legacy streamVecScan +
// BuildStreamMergePipeline path on real TSDB parts.
// Guarded by BANYANDB_STREAM_MERGE_BENCH=1.
func TestOrderedStorageCursorComparison(t *testing.T) {
	if os.Getenv("BANYANDB_STREAM_MERGE_BENCH") != "1" {
		t.Skip("set BANYANDB_STREAM_MERGE_BENCH=1 to run real-storage ordered cursor comparison")
	}

	manyBlocksFixture := buildOrderedBenchFixture(t, orderedBenchFixtureSpec{
		name:            "many-blocks",
		segments:        4,
		partsPerSeg:     3,
		seriesCount:     120,
		seriesPerPBM:    10,
		blocksPerSeries: 2,
		rowsPerBlock:    10,
		payloadBytes:    256,
		populateIndex:   false,
	})
	t.Logf("many-blocks fixture: rows=%d parts=%d pbms=%d blocks=%d",
		manyBlocksFixture.totalRows, manyBlocksFixture.totalParts, manyBlocksFixture.totalPBMs, manyBlocksFixture.totalBlocks)

	largeValFixture := buildOrderedBenchFixture(t, orderedBenchFixtureSpec{
		name:            "large-val",
		segments:        2,
		partsPerSeg:     2,
		seriesCount:     125,
		seriesPerPBM:    25,
		blocksPerSeries: 2,
		rowsPerBlock:    4,
		payloadBytes:    4096,
		populateIndex:   true,
	})
	t.Logf("large-val fixture: rows=%d parts=%d pbms=%d blocks=%d",
		largeValFixture.totalRows, largeValFixture.totalParts, largeValFixture.totalPBMs, largeValFixture.totalBlocks)

	idxRule := benchInvertedRule()
	cases := []orderedBenchCase{
		// Workload 1: many blocks + overlapping parts (timestamp ASC & DESC).
		{
			name:           "many-blocks/ts-asc/limit=20",
			fixture:        manyBlocksFixture,
			order:          &index.OrderBy{Sort: modelv1.Sort_SORT_ASC},
			limit:          20,
			protectorLimit: benchGenerousProtectorLimit,
		},
		{
			name:           "many-blocks/ts-desc/limit=20",
			fixture:        manyBlocksFixture,
			order:          &index.OrderBy{Sort: modelv1.Sort_SORT_DESC},
			desc:           true,
			limit:          20,
			protectorLimit: benchGenerousProtectorLimit,
		},
		{
			name:           "many-blocks/ts-asc/full",
			fixture:        manyBlocksFixture,
			order:          &index.OrderBy{Sort: modelv1.Sort_SORT_ASC},
			limit:          50000,
			protectorLimit: benchGenerousProtectorLimit,
		},
		// Workload 2: large 4 KiB projected values + overlapping parts (timestamp & index ASC).
		{
			name:           "large-val/ts-asc/limit=20",
			fixture:        largeValFixture,
			order:          &index.OrderBy{Sort: modelv1.Sort_SORT_ASC},
			limit:          20,
			protectorLimit: benchGenerousProtectorLimit,
		},
		{
			name:           "large-val/ts-asc/full",
			fixture:        largeValFixture,
			order:          &index.OrderBy{Sort: modelv1.Sort_SORT_ASC},
			limit:          10000,
			protectorLimit: benchGenerousProtectorLimit,
		},
		{
			name:           "large-val/idx-asc/limit=20",
			fixture:        largeValFixture,
			order:          &index.OrderBy{Index: idxRule, Sort: modelv1.Sort_SORT_ASC},
			limit:          20,
			protectorLimit: benchGenerousProtectorLimit,
		},
		{
			name:           "large-val/idx-asc/full",
			fixture:        largeValFixture,
			order:          &index.OrderBy{Index: idxRule, Sort: modelv1.Sort_SORT_ASC},
			limit:          10000,
			protectorLimit: benchGenerousProtectorLimit,
		},
		// Tight 4 MiB per-query lease on large-payload full-result scans.
		{
			name:           "large-val/tight-4MiB/ts-asc/full",
			fixture:        largeValFixture,
			order:          &index.OrderBy{Sort: modelv1.Sort_SORT_ASC},
			limit:          10000,
			protectorLimit: benchTightProtectorLimit,
		},
		{
			name:           "large-val/tight-4MiB/idx-asc/full",
			fixture:        largeValFixture,
			order:          &index.OrderBy{Index: idxRule, Sort: modelv1.Sort_SORT_ASC},
			limit:          10000,
			protectorLimit: benchTightProtectorLimit,
		},
	}

	modes := []benchPathMode{benchPathOldSortBreaker, benchPathNewOrdered, benchPathNewOrderedNoDedup}
	var all []orderedBenchResult
	for _, tc := range cases {
		var caseRes []orderedBenchResult
		for _, mode := range modes {
			res := runOrderedBenchCase(t, tc, mode)
			caseRes = append(caseRes, res)
			all = append(all, res)
		}
		assertOrderedBenchParity(t, tc, caseRes)
	}
	t.Logf("%s", formatOrderedBenchTable(all))
}

// TestOrderedIndexStorageReadAmplification catches re-decoding unrelated blocks
// when a sorted hit window spans a wide timestamp range across many series.
func TestOrderedIndexStorageReadAmplification(t *testing.T) {
	fixture := buildOrderedBenchFixture(t, orderedBenchFixtureSpec{
		name: "index-read-amplification", segments: 2, partsPerSeg: 2,
		seriesCount: 125, seriesPerPBM: 25, blocksPerSeries: 2,
		rowsPerBlock: 4, payloadBytes: 4096, populateIndex: true,
	})
	for _, desc := range []bool{false, true} {
		direction := modelv1.Sort_SORT_ASC
		if desc {
			direction = modelv1.Sort_SORT_DESC
		}
		t.Run(direction.String(), func(t *testing.T) {
			tc := orderedBenchCase{
				name: "index-read-amplification", fixture: fixture,
				order: &index.OrderBy{Index: benchInvertedRule(), Sort: direction},
				limit: 10000, desc: desc, protectorLimit: benchGenerousProtectorLimit,
			}
			old := runOrderedBenchCase(t, tc, benchPathOldSortBreaker)
			current := runOrderedBenchCase(t, tc, benchPathNewOrdered)
			require.Equal(t, "ok", old.outcome)
			require.Equal(t, "ok", current.outcome)
			assertOrderedBenchParity(t, tc, []orderedBenchResult{old, current})
			require.LessOrEqual(t, current.totalSnap.dataReads, 2*old.totalSnap.dataReads,
				"ordered windows must not repeatedly decode unrelated blocks")
		})
	}
}
