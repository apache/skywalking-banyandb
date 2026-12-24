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

package query

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/logical"
	logical_stream "github.com/apache/skywalking-banyandb/pkg/query/logical/stream"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
	streamframe "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream/frame"
)

const (
	benchGroups       = 4
	benchBatchSize    = 1024
	benchPayloadBytes = 64
	benchDupStride    = 20 // 5% cross-group duplicates in groups 1..3
)

// benchFixedMemory supplies a deterministic protector limit so QueryBudget
// assigns an exact per-query budget (pool = limit/4, maxQuery = limit/32).
type benchFixedMemory struct {
	protector.Nop
	limit uint64
}

func (m *benchFixedMemory) GetLimit() uint64      { return m.limit }
func (m *benchFixedMemory) AvailableBytes() int64 { return int64(m.limit) }

type benchStreamSource struct {
	schema       *vectorized.BatchSchema
	scanned      *atomic.Int64
	payload      *modelv1.TagValue
	groupIdx     int
	rowsPerGroup int
	cursor       int
	indexOrder   bool
	desc         bool
}

func (s *benchStreamSource) Schema() *vectorized.BatchSchema { return s.schema }

func (s *benchStreamSource) NextBatch(ctx context.Context) (*vectorized.RecordBatch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.cursor >= s.rowsPerGroup {
		return nil, nil
	}
	n := min(benchBatchSize, s.rowsPerGroup-s.cursor)
	batch := vectorized.NewRecordBatch(s.schema, n)
	tsCol := batch.Columns[s.schema.TimestampIndex()].(*vectorized.TypedColumn[int64])
	elemCol := batch.Columns[s.schema.ElementIDIndex()].(*vectorized.TypedColumn[int64])
	seriesCol := batch.Columns[s.schema.SeriesIDIndex()].(*vectorized.TypedColumn[int64])
	svcIdx, _ := s.schema.TagIndex(oracleFamily, oracleClientTag)
	svcCol := batch.Columns[svcIdx].(*vectorized.TypedColumn[*modelv1.TagValue])
	var orderTagCol *vectorized.TypedColumn[*modelv1.TagValue]
	var orderKeyCol *vectorized.TypedColumn[[]byte]
	if s.indexOrder {
		oIdx, _ := s.schema.TagIndex(oracleFamily, oracleOrderTag)
		orderTagCol = batch.Columns[oIdx].(*vectorized.TypedColumn[*modelv1.TagValue])
		orderKeyCol = batch.Columns[s.schema.OrderKeyIndex()].(*vectorized.TypedColumn[[]byte])
	}
	for range n {
		pos := s.cursor
		if s.desc {
			pos = s.rowsPerGroup - 1 - s.cursor
		}
		s.cursor++
		// Interleave keys across groups in deterministic sorted order.
		key := int64(pos*benchGroups + s.groupIdx)
		var elemID uint64
		if s.groupIdx > 0 && pos%benchDupStride == 0 {
			// Cross-group duplicate: matches group 0's element at the same position.
			elemID = uint64(pos*benchGroups) + 1
			key = int64(pos * benchGroups)
		} else {
			elemID = uint64(key) + 1
		}
		var ts int64
		if s.indexOrder {
			// Reverse timestamp relative to index key so index ordering is genuinely distinct.
			ts = int64(s.rowsPerGroup*benchGroups) - key
		} else {
			ts = key + 1
		}
		tsCol.Append(ts)
		elemCol.Append(vstream.ElementIDToColumn(elemID))
		seriesCol.Append(1)
		svcCol.Append(s.payload)
		if s.indexOrder {
			seq := formatBenchOrderKey(key)
			orderTagCol.Append(&modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: seq}}})
			orderKeyCol.Append([]byte(seq))
		}
	}
	batch.Len = n
	s.scanned.Add(int64(n))
	return batch, nil
}

// formatBenchOrderKey returns a fixed-width 10-digit decimal key so byte order matches key order.
func formatBenchOrderKey(key int64) string {
	var buf [10]byte
	v := uint64(key)
	for i := len(buf) - 1; i >= 0; i-- {
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[:])
}

func (s *benchStreamSource) Release() {}

// benchOrderedStreamSource exposes Ordered() == true to exercise the progressive
// BuildOrderedStreamPipeline path through localIndexScan.OpenVectorized.
type benchOrderedStreamSource struct {
	*benchStreamSource
}

func (*benchOrderedStreamSource) Ordered() bool { return true }

type benchRunMetrics struct {
	name          string
	path          string
	outcome       string
	firstChunk    time.Duration
	total         time.Duration
	rowsScanned   int64
	rowsOut       int64
	heapPeakBytes uint64
	rssPeakBytes  uint64
	budgetPeak    uint64
	seenEstBytes  uint64
	mergeChunkEst uint64
}

func readProcStatusBytes(field string) uint64 {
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

func readHeapInuseBytes() uint64 {
	samples := []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/heap/unused:bytes"},
	}
	metrics.Read(samples)
	var total uint64
	for _, s := range samples {
		if s.Value.Kind() == metrics.KindUint64 {
			total += s.Value.Uint64()
		}
	}
	return total
}

func sampleMemoryPeak(stop <-chan struct{}) (uint64, uint64) {
	var peakHeap, peakRSS uint64
	// runtime/metrics avoids the stop-the-world pauses of runtime.ReadMemStats.
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	record := func() {
		if heap := readHeapInuseBytes(); heap > peakHeap {
			peakHeap = heap
		}
		if rss := readProcStatusBytes("VmRSS"); rss > peakRSS {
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

func expectedBenchUniqueCount(totalElements int, limit uint32) int64 {
	rowsPerGroup := totalElements / benchGroups
	dupPerOtherGroup := (rowsPerGroup + benchDupStride - 1) / benchDupStride
	uniqueTotal := int64(totalElements - (benchGroups-1)*dupPerOtherGroup)
	if int64(limit) < uniqueTotal {
		return int64(limit)
	}
	return uniqueTotal
}

func buildBenchPlan(t *testing.T, totalElements int, limit uint32, indexOrder, desc, progressive bool) (
	*streamv1.QueryRequest, logical.Plan, *atomic.Int64,
) {
	t.Helper()
	orderRule := ""
	executedTags := []string{oracleClientTag}
	orderTag := ""
	if indexOrder {
		orderRule = oracleIndexRule
		executedTags = []string{oracleClientTag, oracleOrderTag}
		orderTag = oracleOrderTag
	}
	req := oracleRequest(executedTags, false, orderRule)
	req.Groups = make([]string, benchGroups)
	for i := range benchGroups {
		req.Groups[i] = fmt.Sprintf("bench-g%d", i)
	}
	req.Limit = limit
	sortDir := modelv1.Sort_SORT_ASC
	if desc {
		sortDir = modelv1.Sort_SORT_DESC
	}
	req.OrderBy = &modelv1.QueryOrder{IndexRuleName: orderRule, Sort: sortDir}

	payload := &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: strings.Repeat("p", benchPayloadBytes)}}}
	scanned := &atomic.Int64{}
	rowsPerGroup := totalElements / benchGroups

	metadata := make([]*commonv1.Metadata, 0, benchGroups)
	schemas := make([]logical.Schema, 0, benchGroups)
	ecc := make([]executor.StreamExecutionContext, 0, benchGroups)
	for g := range benchGroups {
		sch, err := logical_stream.BuildSchema(oracleStreamSchema(), oracleIndexRules())
		require.NoError(t, err)
		batchSchema := oracleBatchSchema(executedTags, orderTag)
		baseSrc := &benchStreamSource{
			schema:       batchSchema,
			scanned:      scanned,
			payload:      payload,
			groupIdx:     g,
			rowsPerGroup: rowsPerGroup,
			indexOrder:   indexOrder,
			desc:         desc,
		}
		var src executor.StreamVecScanSource = baseSrc
		if progressive {
			src = &benchOrderedStreamSource{benchStreamSource: baseSrc}
		}
		md := oracleStreamSchema().GetMetadata()
		md.Group = req.Groups[g]
		metadata = append(metadata, md)
		schemas = append(schemas, sch)
		ecc = append(ecc, &vecSourceExecContext{src: src})
	}
	plan, err := logical_stream.Analyze(req, metadata, schemas, ecc)
	require.NoError(t, err)
	return req, plan, scanned
}

// runLegacyMaterializedMerge mirrors the pre-PR streamMergeChunks path:
// full tryVecMergeDispatch materialization followed by chunk slicing.
func runLegacyMaterializedMerge(
	ctx context.Context,
	p *streamQueryProcessor,
	merge *logical_stream.VecMerge,
	req *streamv1.QueryRequest,
	chunker *streamChunker,
) (int, error) {
	_, msg := p.tryVecMergeDispatch(ctx, merge, req, time.Now().UnixNano())
	if errData, isErr := msg.Data().(*common.Error); isErr {
		return 0, errData
	}
	resp, ok := msg.Data().(*streamv1.QueryResponse)
	if !ok {
		return 0, fmt.Errorf("unexpected legacy reply type %T", msg.Data())
	}
	elems := resp.GetElements()
	var sent int
	for len(elems) > 0 {
		if err := ctx.Err(); err != nil {
			return sent, err
		}
		end := 0
		var chunkBytes uint64
		for end < len(elems) && end < chunker.maxRows {
			sz := uint64(proto.Size(elems[end]))
			if end > 0 && chunker.maxBytes > 0 && chunkBytes+sz > chunker.maxBytes {
				break
			}
			chunkBytes += sz
			end++
		}
		chunkResp := &streamv1.QueryResponse{Elements: elems[:end]}
		if err := chunker.sendResponse(ctx, chunkResp, nil); err != nil {
			return sent, err
		}
		sent += end
		elems = elems[end:]
	}
	return sent, nil
}

type benchResultVerifier struct {
	start         time.Time
	verifySeen    []uint64
	prevKey       []byte
	firstChunk    time.Duration
	consumerDelay time.Duration
	uniqueCount   uint64
	rowsOut       int64
	prevTS        int64
	indexOrder    bool
	desc          bool
	havePrev      bool
}

func newBenchResultVerifier(totalElements int, indexOrder, desc bool, consumerDelay time.Duration) *benchResultVerifier {
	return &benchResultVerifier{
		start:         time.Now(),
		consumerDelay: consumerDelay,
		// Compact bitset (~1.25 MiB for 10M IDs) so verification does not inflate heap/RSS.
		verifySeen: make([]uint64, (totalElements+64)/64),
		indexOrder: indexOrder,
		desc:       desc,
	}
}

func (v *benchResultVerifier) recordRow(id uint64, ts int64, key []byte) error {
	word := id >> 6
	bit := uint64(1) << (id & 63)
	if word >= uint64(len(v.verifySeen)) {
		return fmt.Errorf("element id %d out of benchmark range", id)
	}
	if v.verifySeen[word]&bit != 0 {
		return fmt.Errorf("duplicate element id %d", id)
	}
	v.verifySeen[word] |= bit
	v.uniqueCount++
	if v.havePrev {
		if v.indexOrder {
			cmp := bytes.Compare(v.prevKey, key)
			if (!v.desc && cmp > 0) || (v.desc && cmp < 0) {
				return fmt.Errorf("order violation at row %d", v.rowsOut)
			}
		} else if (!v.desc && v.prevTS > ts) || (v.desc && v.prevTS < ts) {
			return fmt.Errorf("timestamp order violation at row %d", v.rowsOut)
		}
	}
	v.havePrev = true
	v.prevTS = ts
	if v.indexOrder {
		v.prevKey = append(v.prevKey[:0], key...)
	}
	v.rowsOut++
	return nil
}

func (v *benchResultVerifier) handle(_ context.Context, m bus.Message) error {
	if v.firstChunk == 0 {
		v.firstChunk = time.Since(v.start)
	}
	if v.consumerDelay > 0 {
		time.Sleep(v.consumerDelay)
	}
	switch payload := m.Data().(type) {
	case []byte:
		return v.verifyFrame(payload)
	case *streamv1.QueryResponse:
		return v.verifyProto(payload)
	default:
		return fmt.Errorf("unexpected chunk type %T", m.Data())
	}
}

func (v *benchResultVerifier) verifyFrame(payload []byte) error {
	batch, decErr := streamframe.Decode(payload)
	if decErr != nil {
		return decErr
	}
	tsData := batch.Columns[batch.Schema.TimestampIndex()].(*vectorized.TypedColumn[int64]).Data()
	elemData := batch.Columns[batch.Schema.ElementIDIndex()].(*vectorized.TypedColumn[int64]).Data()
	var keyData [][]byte
	if v.indexOrder {
		keyData = batch.Columns[batch.Schema.OrderKeyIndex()].(*vectorized.TypedColumn[[]byte]).Data()
	}
	for i := range batch.Len {
		var key []byte
		if v.indexOrder {
			key = keyData[i]
		}
		if err := v.recordRow(vstream.ColumnToElementID(elemData[i]), tsData[i], key); err != nil {
			return err
		}
	}
	return nil
}

func (v *benchResultVerifier) verifyProto(resp *streamv1.QueryResponse) error {
	for _, elem := range resp.GetElements() {
		id, parseErr := strconv.ParseUint(elem.GetElementId(), 16, 64)
		if parseErr != nil {
			return parseErr
		}
		var keyBytes []byte
		if v.indexOrder {
			keyBytes = benchExtractOrderTag(elem)
		}
		if err := v.recordRow(id, elem.GetTimestamp().AsTime().UnixNano(), keyBytes); err != nil {
			return err
		}
	}
	return nil
}

func benchExtractOrderTag(elem *streamv1.Element) []byte {
	for _, tf := range elem.GetTagFamilies() {
		for _, tag := range tf.GetTags() {
			if tag.GetKey() == oracleOrderTag {
				return []byte(tag.GetValue().GetStr().GetValue())
			}
		}
	}
	return nil
}

func executeBenchCase(
	t *testing.T,
	name string,
	totalElements int,
	limit uint32,
	indexOrder, desc, incremental bool,
	perQueryBudget uint64,
	consumerDelay time.Duration,
) benchRunMetrics {
	t.Helper()
	prevRaw := data.StreamWireModeRaw()
	data.SetStreamWireModeRaw(true)
	t.Cleanup(func() { data.SetStreamWireModeRaw(prevRaw) })

	runtime.GC()
	baseHeap := readHeapInuseBytes()

	req, plan, scanned := buildBenchPlan(t, totalElements, limit, indexOrder, desc, incremental)
	budget := protector.NewQueryBudget(&benchFixedMemory{limit: perQueryBudget * 32})
	ctx, release, admitErr := budget.AdmitStreamContext(context.Background())
	require.NoError(t, admitErr)
	defer release()
	lease, hasLease := query.BudgetLeaseFromContext(ctx)
	require.True(t, hasLease)
	res, isRes := lease.(*protector.QueryReservation)
	require.True(t, isRes)
	baseUsed := res.Used()

	p := &streamQueryProcessor{
		distributed:  true,
		queryService: &queryService{log: logger.GetLogger("bench"), queryBudget: budget},
	}

	verifier := newBenchResultVerifier(totalElements, indexOrder, desc, consumerDelay)
	sink := sinkFunc(verifier.handle)

	stopSample := make(chan struct{})
	sampleDone := make(chan [2]uint64, 1)
	go func() {
		h, r := sampleMemoryPeak(stopSample)
		sampleDone <- [2]uint64{h, r}
	}()

	chunker := &streamChunker{sink: sink, maxRows: defaultStreamChunkRows, maxBytes: defaultStreamChunkBytes}
	var runErr error
	if incremental {
		_, runErr = p.streamPlanChunks(ctx, plan, req, chunker)
		if runErr == nil {
			runErr = chunker.finish(ctx, nil)
		}
	} else {
		merge, ok := logical_stream.VecMergeExecutable(plan)
		require.True(t, ok)
		_, runErr = runLegacyMaterializedMerge(ctx, p, merge, req, chunker)
	}
	chunker.release()
	total := time.Since(verifier.start)
	close(stopSample)
	peaks := <-sampleDone

	pathLabel := "old-materialized"
	if incremental {
		pathLabel = "new-incremental"
	}
	outcome := "OK"
	if runErr != nil {
		var failure *common.Error
		if errors.As(runErr, &failure) && failure.Status() == modelv1.Status_STATUS_RESOURCE_EXHAUSTED {
			outcome = "RESOURCE_EXHAUSTED"
		} else {
			t.Fatalf("%s (%s) unexpected error: %v", name, pathLabel, runErr)
		}
	} else {
		wantRows := expectedBenchUniqueCount(totalElements, limit)
		require.Equal(t, wantRows, verifier.rowsOut, "%s (%s) row count mismatch", name, pathLabel)
	}
	if incremental {
		require.Equal(t, baseUsed, res.Used(), "%s (%s) leaked query budget bytes", name, pathLabel)
	}

	var heapDelta uint64
	if peaks[0] > baseHeap {
		heapDelta = peaks[0] - baseHeap
	}
	seenEst := verifier.uniqueCount * streamMergeSeenEntryBytes
	budgetPeak := res.Peak()
	var mergeChunkEst uint64
	if budgetPeak > baseUsed+seenEst {
		mergeChunkEst = budgetPeak - baseUsed - seenEst
	}
	return benchRunMetrics{
		name:          name,
		path:          pathLabel,
		outcome:       outcome,
		firstChunk:    verifier.firstChunk,
		total:         total,
		rowsScanned:   scanned.Load(),
		rowsOut:       verifier.rowsOut,
		heapPeakBytes: heapDelta,
		rssPeakBytes:  peaks[1],
		budgetPeak:    budgetPeak,
		seenEstBytes:  seenEst,
		mergeChunkEst: mergeChunkEst,
	}
}

// TestStreamMergeChunksLargeScaleComparison compares the pre-PR materialized
// multi-group merge against the incremental progressive path across 100k, 1M,
// and 10M elements under identical resources. Guarded by BANYANDB_STREAM_MERGE_BENCH=1.
func TestStreamMergeChunksLargeScaleComparison(t *testing.T) {
	if os.Getenv("BANYANDB_STREAM_MERGE_BENCH") == "" {
		t.Skip("set BANYANDB_STREAM_MERGE_BENCH=1 to run 100k/1M/10M multi-group comparison")
	}

	type scenario struct {
		name           string
		totalElements  int
		limit          uint32
		indexOrder     bool
		desc           bool
		perQueryBudget uint64
		consumerDelay  time.Duration
	}

	const (
		tightBudget = 64 << 20  // 64 MiB per-query budget
		largeBudget = 512 << 20 // 512 MiB per-query budget (fits 10M exact seen set ~228 MiB)
	)

	scenarios := []scenario{
		// 100k: all 4 order modes with small LIMIT and explicit full-scan limit, plus slow consumer.
		{name: "100k/ts-asc/limit-100/64MiB", totalElements: 100_000, limit: 100, perQueryBudget: tightBudget},
		{name: "100k/ts-desc/limit-100/64MiB", totalElements: 100_000, limit: 100, desc: true, perQueryBudget: tightBudget},
		{name: "100k/index-asc/limit-100/64MiB", totalElements: 100_000, limit: 100, indexOrder: true, perQueryBudget: tightBudget},
		{name: "100k/index-desc/limit-100/64MiB", totalElements: 100_000, limit: 100, indexOrder: true, desc: true, perQueryBudget: tightBudget},
		{name: "100k/ts-asc/full/64MiB", totalElements: 100_000, limit: 100_000, perQueryBudget: tightBudget},
		{name: "100k/index-desc/full/64MiB", totalElements: 100_000, limit: 100_000, indexOrder: true, desc: true, perQueryBudget: tightBudget},
		{name: "100k/ts-asc/full-slow/64MiB", totalElements: 100_000, limit: 100_000, perQueryBudget: tightBudget, consumerDelay: 2 * time.Millisecond},

		// 1M: small LIMIT, explicit full-scan limit (ts & index, ASC & DESC), and slow consumer.
		{name: "1M/ts-asc/limit-100/64MiB", totalElements: 1_000_000, limit: 100, perQueryBudget: tightBudget},
		{name: "1M/index-desc/limit-100/64MiB", totalElements: 1_000_000, limit: 100, indexOrder: true, desc: true, perQueryBudget: tightBudget},
		{name: "1M/ts-asc/full/64MiB", totalElements: 1_000_000, limit: 1_000_000, perQueryBudget: tightBudget},
		{name: "1M/ts-desc/full/64MiB", totalElements: 1_000_000, limit: 1_000_000, desc: true, perQueryBudget: tightBudget},
		{name: "1M/index-asc/full/64MiB", totalElements: 1_000_000, limit: 1_000_000, indexOrder: true, perQueryBudget: tightBudget},
		{name: "1M/index-desc/full/64MiB", totalElements: 1_000_000, limit: 1_000_000, indexOrder: true, desc: true, perQueryBudget: tightBudget},
		{name: "1M/ts-asc/full-slow/64MiB", totalElements: 1_000_000, limit: 1_000_000, perQueryBudget: tightBudget, consumerDelay: time.Millisecond},

		// 10M: small LIMIT (64 MiB), full-scan under 64 MiB (reports exact-seen budget exhaustion),
		// and full-scan under 512 MiB (separates ~228 MiB exact seen set from bounded merge/chunk memory).
		{name: "10M/ts-asc/limit-100/64MiB", totalElements: 10_000_000, limit: 100, perQueryBudget: tightBudget},
		{name: "10M/index-desc/limit-100/64MiB", totalElements: 10_000_000, limit: 100, indexOrder: true, desc: true, perQueryBudget: tightBudget},
		{name: "10M/ts-asc/full/64MiB", totalElements: 10_000_000, limit: 10_000_000, perQueryBudget: tightBudget},
		{name: "10M/ts-asc/full/512MiB", totalElements: 10_000_000, limit: 10_000_000, perQueryBudget: largeBudget},
		{name: "10M/index-desc/full/512MiB", totalElements: 10_000_000, limit: 10_000_000, indexOrder: true, desc: true, perQueryBudget: largeBudget},
	}

	fmt.Printf("\n%-34s | %-16s | %-18s | %9s | %9s | %10s | %8s | %8s | %8s | %9s | %9s | %10s\n",
		"Scenario", "Path", "Outcome", "First(ms)", "Total(ms)", "Scanned", "Out", "Heap(MB)", "RSS(MB)", "Peak(MB)", "Seen(MB)", "Merge(MB)")
	fmt.Println(strings.Repeat("-", 174))

	mb := func(b uint64) float64 { return float64(b) / (1 << 20) }
	for _, sc := range scenarios {
		for _, incremental := range []bool{false, true} {
			m := executeBenchCase(t, sc.name, sc.totalElements, sc.limit, sc.indexOrder, sc.desc, incremental, sc.perQueryBudget, sc.consumerDelay)
			fmt.Printf("%-34s | %-16s | %-18s | %9.2f | %9.2f | %10d | %8d | %8.1f | %8.1f | %9.2f | %9.2f | %10.2f\n",
				m.name, m.path, m.outcome,
				float64(m.firstChunk.Microseconds())/1000.0,
				float64(m.total.Microseconds())/1000.0,
				m.rowsScanned, m.rowsOut,
				mb(m.heapPeakBytes), mb(m.rssPeakBytes),
				mb(m.budgetPeak), mb(m.seenEstBytes), mb(m.mergeChunkEst))
		}
	}
}
