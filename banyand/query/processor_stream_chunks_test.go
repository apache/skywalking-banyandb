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
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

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
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
	streamframe "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream/frame"
)

// chunkTestSchema is a minimal dense schema: timestamp, element ID, series ID and one tag column.
func chunkTestSchema() *vectorized.BatchSchema {
	return vstream.BuildStreamBatchSchema([]model.TagProjection{{Family: "f", Names: []string{"svc"}}}, "", "")
}

// chunkTestBatch builds a dense batch whose row i carries ID first+i and a tag of payload bytes.
func chunkTestBatch(first, rows, payload int) *vectorized.RecordBatch {
	batch := vectorized.NewRecordBatch(chunkTestSchema(), rows)
	for i := range rows {
		batch.Columns[0].(*vectorized.TypedColumn[int64]).Append(int64(first + i))
		batch.Columns[1].(*vectorized.TypedColumn[int64]).Append(int64(first + i))
		batch.Columns[2].(*vectorized.TypedColumn[int64]).Append(1)
		batch.Columns[3].(*vectorized.TypedColumn[*modelv1.TagValue]).Append(
			&modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: string(make([]byte, payload))}}})
		batch.Len++
	}
	return batch
}

func newFrameChunker(sink bus.Sink, maxRows int, maxBytes uint64) *streamChunker {
	return &streamChunker{
		sink: sink, maxRows: maxRows, maxBytes: maxBytes,
		encode: func(batch *vectorized.RecordBatch) (any, error) { return streamframe.Encode(batch) },
	}
}

func decodeChunkRows(t *testing.T, chunks [][]byte) []int {
	t.Helper()
	out := make([]int, 0, len(chunks))
	for _, c := range chunks {
		batch, err := streamframe.Decode(c)
		require.NoError(t, err)
		out = append(out, batch.ActiveLen())
	}
	return out
}

func TestStreamChunkerRowCap(t *testing.T) {
	sink := &recordingSink{}
	chunker := newFrameChunker(sink, 3, 1<<20)
	// Two batches whose rows must be re-cut across the batch boundary.
	require.NoError(t, chunker.add(context.Background(), chunkTestBatch(0, 5, 8), 0, 5))
	require.NoError(t, chunker.add(context.Background(), chunkTestBatch(5, 4, 8), 0, 4))
	require.NoError(t, chunker.finish(context.Background(), nil))
	require.Equal(t, []int{3, 3, 3}, decodeChunkRows(t, sink.chunks))
}

func TestStreamChunkerKeepsRowOrderAcrossChunks(t *testing.T) {
	sink := &recordingSink{}
	chunker := newFrameChunker(sink, 4, 1<<20)
	require.NoError(t, chunker.add(context.Background(), chunkTestBatch(0, 10, 8), 0, 10))
	require.NoError(t, chunker.finish(context.Background(), nil))
	var ids []int64
	for _, c := range sink.chunks {
		batch, err := streamframe.Decode(c)
		require.NoError(t, err)
		ids = append(ids, batch.Columns[0].(*vectorized.TypedColumn[int64]).Data()...)
	}
	require.Equal(t, []int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, ids)
}

func TestStreamChunkerByteCap(t *testing.T) {
	sink := &recordingSink{}
	batch := chunkTestBatch(0, 5, 100)
	rowSize := estimateRowBytes(batch, 0)
	// Room for two rows but not three.
	chunker := newFrameChunker(sink, 1000, rowSize*2+rowSize/2)
	require.NoError(t, chunker.add(context.Background(), batch, 0, 5))
	require.NoError(t, chunker.finish(context.Background(), nil))
	require.Equal(t, []int{2, 2, 1}, decodeChunkRows(t, sink.chunks))
}

func TestStreamChunkerOversizedRowGoesAlone(t *testing.T) {
	sink := &recordingSink{}
	chunker := newFrameChunker(sink, 1000, 1024)
	require.NoError(t, chunker.add(context.Background(), chunkTestBatch(0, 1, 10), 0, 1))
	require.NoError(t, chunker.add(context.Background(), chunkTestBatch(1, 1, 8192), 0, 1))
	require.NoError(t, chunker.add(context.Background(), chunkTestBatch(2, 2, 10), 0, 2))
	require.NoError(t, chunker.finish(context.Background(), nil))
	require.Equal(t, []int{1, 1, 2}, decodeChunkRows(t, sink.chunks))
}

func TestStreamChunkerHoldsLastChunkForTheQueryTrace(t *testing.T) {
	var sent []*streamv1.QueryResponse
	sink := sinkFunc(func(_ context.Context, m bus.Message) error {
		sent = append(sent, m.Data().(*streamv1.QueryResponse))
		return nil
	})
	chunker := &streamChunker{sink: sink, maxRows: 2, maxBytes: 1 << 20, hold: true, encode: encodeStreamElements}
	require.NoError(t, chunker.add(context.Background(), chunkTestBatch(0, 5, 8), 0, 5))
	require.Len(t, sent, 1, "the newest full chunk is held back until the next one or finish")
	attached := 0
	require.NoError(t, chunker.finish(context.Background(), func(last *streamv1.QueryResponse) {
		attached++
		last.Trace = &commonv1.Trace{TraceId: "t"}
	}))
	require.Equal(t, 1, attached)
	require.Len(t, sent, 3)
	require.Len(t, sent[2].Elements, 1, "the last chunk carries the remaining element")
	require.NotNil(t, sent[2].Trace)
	require.Nil(t, sent[0].Trace)

	// With no rows the held chunk is made empty so the trace still has a carrier.
	sent = nil
	empty := &streamChunker{sink: sink, hold: true, encode: encodeStreamElements}
	require.NoError(t, empty.finish(context.Background(), func(*streamv1.QueryResponse) { attached++ }))
	require.Len(t, sent, 1)
	require.Equal(t, 2, attached)
}

type sliceBatchIterator struct {
	batches []*vectorized.RecordBatch
	pulled  int
	closed  bool
}

func (s *sliceBatchIterator) NextBatch(context.Context) (*vectorized.RecordBatch, error) {
	if s.pulled >= len(s.batches) {
		return nil, nil
	}
	s.pulled++
	return s.batches[s.pulled-1], nil
}

func (s *sliceBatchIterator) Close() error { s.closed = true; return nil }

func identityStage(batch *vectorized.RecordBatch) (*vectorized.RecordBatch, error) { return batch, nil }

func TestPumpStreamBatchesStopsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var batches []*vectorized.RecordBatch
	for i := range 10 {
		batches = append(batches, chunkTestBatch(i, 1, 8))
	}
	source := &sliceBatchIterator{batches: batches}
	sink := &recordingSink{hook: func(n int) {
		if n == 2 {
			cancel()
		}
	}}
	_, err := pumpStreamBatches(ctx, source, identityStage, nil, newFrameChunker(sink, 1, 1<<20))
	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, sink.chunks, 2)
	require.LessOrEqual(t, source.pulled, 3, "the pump must stop right after the cancellation")
}

func TestPumpStreamBatchesPropagatesErrors(t *testing.T) {
	boom := errors.New("stage failed")
	source := &sliceBatchIterator{batches: []*vectorized.RecordBatch{chunkTestBatch(0, 2, 8), chunkTestBatch(2, 2, 8)}}
	calls := 0
	stage := func(batch *vectorized.RecordBatch) (*vectorized.RecordBatch, error) {
		calls++
		if calls == 2 {
			return nil, boom
		}
		return batch, nil
	}
	_, err := pumpStreamBatches(context.Background(), source, stage, nil, newFrameChunker(&recordingSink{}, 10, 1<<20))
	require.ErrorIs(t, err, boom)
}

func TestPumpStreamBatchesAppliesTheWindowAndStopsEarly(t *testing.T) {
	var batches []*vectorized.RecordBatch
	for i := range 10 {
		batches = append(batches, chunkTestBatch(i*3, 3, 8))
	}
	source := &sliceBatchIterator{batches: batches}
	var got []*streamv1.QueryResponse
	sink := sinkFunc(func(_ context.Context, m bus.Message) error {
		got = append(got, m.Data().(*streamv1.QueryResponse))
		return nil
	})
	chunker := &streamChunker{sink: sink, maxRows: 4, maxBytes: 1 << 20, encode: encodeStreamElements}
	count, err := pumpStreamBatches(context.Background(), source, identityStage, &rowWindow{skip: 4, remaining: 7}, chunker)
	require.NoError(t, err)
	require.NoError(t, chunker.finish(context.Background(), nil))
	require.Equal(t, 7, count)
	var rows int
	for _, g := range got {
		rows += len(g.Elements)
	}
	require.Equal(t, 7, rows)
	require.Less(t, source.pulled, 10, "the scan must stop once the window is full")
}

func TestStreamQueryRevStreamRecoversPanicIntoError(t *testing.T) {
	// A nil stream service panics while the plan is built.
	p := &streamQueryProcessor{queryService: &queryService{log: logger.GetLogger("test")}}
	req := &streamv1.QueryRequest{Name: "s", Groups: []string{"g"}}
	err := p.RevStream(context.Background(), bus.NewMessage(1, req), &recordingSink{})
	require.ErrorContains(t, err, "panicked")
}

func TestStreamQueryRevStreamRejectsWrongPayload(t *testing.T) {
	p := &streamQueryProcessor{queryService: &queryService{log: logger.GetLogger("test")}}
	require.Error(t, p.RevStream(context.Background(), bus.NewMessage(1, "not a request"), &recordingSink{}))
}

func TestStreamFailureKeepsTheResourceExhaustedStatus(t *testing.T) {
	exhausted := streamFailure(fmt.Errorf("scan: %w", protector.ErrQueryResourceExhausted))
	var failure *common.Error
	require.ErrorAs(t, exhausted, &failure)
	require.Equal(t, modelv1.Status_STATUS_RESOURCE_EXHAUSTED, failure.Status())

	plain := errors.New("plain")
	require.Same(t, plain, streamFailure(plain), "other errors keep their identity")
	require.ErrorIs(t, streamFailure(context.Canceled), context.Canceled)
}

func TestStreamPlanChunksMatchesTheUnaryFrame(t *testing.T) {
	for _, maxRows := range []int{1, 2, 4096} {
		t.Run(fmt.Sprintf("rows=%d", maxRows), func(t *testing.T) {
			p := newOracleProcessor(t)
			req := oracleRequest([]string{oracleClientTag}, true, "")
			req.Limit = oracleCapLimit
			unary := newOracleCapPlan(t, req)
			handled, resp := p.tryStreamVecDispatch(context.Background(), unary, req, false)
			require.True(t, handled)
			unaryBatch, err := streamframe.Decode(resp.Data().([]byte))
			require.NoError(t, err)
			want := oracleFrameServices(t, unaryBatch)
			require.Equal(t, []string{"cap-1", "cap-3", oracleCapBeyondRow}, want)

			plan := newOracleCapPlan(t, req)
			sink := &recordingSink{}
			chunker := newFrameChunker(sink, maxRows, 1<<20)
			count, runErr := p.streamPlanChunks(context.Background(), plan, req, chunker)
			require.NoError(t, runErr)
			require.NoError(t, chunker.finish(context.Background(), nil))
			require.Equal(t, len(want), count)
			var got []string
			for _, c := range sink.chunks {
				batch, decErr := streamframe.Decode(c)
				require.NoError(t, decErr)
				got = append(got, oracleFrameServices(t, batch)...)
			}
			require.Equal(t, want, got)
			wantChunks := (len(want) + maxRows - 1) / maxRows
			require.Len(t, sink.chunks, wantChunks)
		})
	}
}

func TestStreamPlanChunksIndexOrderAcrossBatches(t *testing.T) {
	p := newOracleProcessor(t)
	req := oracleRequest([]string{oracleClientTag}, true, oracleIndexRule)
	plan, _ := newOraclePlanWithCorpus(t, req, []string{oracleClientTag, oracleCriteriaTag, oracleOrderTag}, oracleOrderTag, 1)
	sink := &recordingSink{}
	chunker := newFrameChunker(sink, 1, 1<<20)
	_, err := p.streamPlanChunks(context.Background(), plan, req, chunker)
	require.NoError(t, err)
	require.NoError(t, chunker.finish(context.Background(), nil))
	var got []string
	for _, c := range sink.chunks {
		batch, decErr := streamframe.Decode(c)
		require.NoError(t, decErr)
		got = append(got, oracleFrameServices(t, batch)...)
	}
	require.Equal(t, []string{"new", "other"}, got)
	require.Len(t, sink.chunks, 2)
}

func TestStreamPlanChunksTracedAndStandaloneStayProto(t *testing.T) {
	for name, p := range map[string]*streamQueryProcessor{
		"traced":     newOracleProcessor(t),
		"standalone": newOracleStandaloneProcessor(t),
	} {
		t.Run(name, func(t *testing.T) {
			req := oracleRequest([]string{oracleClientTag}, true, oracleIndexRule)
			plan := newOraclePlan(t, req, []string{oracleClientTag, oracleCriteriaTag, oracleOrderTag})
			var sent []*streamv1.QueryResponse
			sink := sinkFunc(func(_ context.Context, m bus.Message) error {
				resp, ok := m.Data().(*streamv1.QueryResponse)
				require.True(t, ok, "%s emitted %T, not a proto response", name, m.Data())
				sent = append(sent, resp)
				return nil
			})
			chunker := &streamChunker{sink: sink, maxRows: 1, maxBytes: 1 << 20, hold: name == "traced"}
			_, err := p.streamPlanChunks(context.Background(), plan, req, chunker)
			require.NoError(t, err)
			require.NoError(t, chunker.finish(context.Background(), func(last *streamv1.QueryResponse) {
				last.Trace = &commonv1.Trace{TraceId: "data"}
			}))
			var elements []*streamv1.Element
			for _, s := range sent {
				elements = append(elements, s.Elements...)
			}
			require.Equal(t, []string{"new", "other"}, oracleProtoServices(t, elements))
			require.Len(t, sent, 2)
		})
	}
}

type mergeStreamIter struct {
	nextErr    error
	gate       <-chan struct{}
	batches    []*vectorized.RecordBatch
	blockAfter int
	pulled     int
	closed     bool
}

func (it *mergeStreamIter) NextBatch(ctx context.Context) (*vectorized.RecordBatch, error) {
	if it.blockAfter > 0 && it.pulled >= it.blockAfter && it.gate != nil {
		select {
		case <-it.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if it.nextErr != nil && it.pulled >= len(it.batches) {
		return nil, it.nextErr
	}
	if it.pulled >= len(it.batches) {
		return nil, nil
	}
	batch := it.batches[it.pulled]
	it.pulled++
	return batch, nil
}

func (it *mergeStreamIter) Close() error {
	it.closed = true
	return nil
}

type mergeStreamScan struct {
	openErr       error
	schema        *vectorized.BatchSchema
	iter          *mergeStreamIter
	hidden        string
	proj          []model.TagProjection
	opened        bool
	openedNoDedup bool
}

func (s *mergeStreamScan) ExecuteVectorized(context.Context) ([]*vectorized.RecordBatch, *vectorized.BatchSchema, error) {
	return nil, nil, errors.New("mergeStreamScan only supports OpenVectorized")
}

func (s *mergeStreamScan) OpenVectorized(context.Context) (executor.BatchIterator, *vectorized.BatchSchema, error) {
	s.opened = true
	if s.openErr != nil {
		return nil, nil, s.openErr
	}
	return s.iter, s.schema, nil
}

func (s *mergeStreamScan) OpenVectorizedNoDedup(ctx context.Context) (executor.BatchIterator, *vectorized.BatchSchema, error) {
	s.openedNoDedup = true
	return s.OpenVectorized(ctx)
}

func (s *mergeStreamScan) ProjectionTags() []model.TagProjection { return s.proj }

func (s *mergeStreamScan) HiddenOrderTag() string { return s.hidden }

func newMergeStreamScan(tagNames []string, orderTag, hidden string, batchRows ...[]mergeRow) *mergeStreamScan {
	family := ""
	if orderTag != "" {
		family = mergeFamily
	}
	schema := vstream.BuildStreamBatchSchema([]model.TagProjection{{Family: mergeFamily, Names: tagNames}}, family, orderTag)
	batches := make([]*vectorized.RecordBatch, 0, len(batchRows))
	for _, rows := range batchRows {
		batches = append(batches, newMergeBatch(schema, rows))
	}
	proj := make([]string, 0, len(tagNames))
	for _, name := range tagNames {
		if name != hidden {
			proj = append(proj, name)
		}
	}
	return &mergeStreamScan{
		schema: schema,
		iter:   &mergeStreamIter{batches: batches},
		hidden: hidden,
		proj:   []model.TagProjection{{Family: mergeFamily, Names: proj}},
	}
}

func TestStreamMergeChunksEarlyEmission(t *testing.T) {
	gate := make(chan struct{})
	g0 := newMergeStreamScan([]string{mergeNameTag}, "", "",
		[]mergeRow{mergeNamed("A", 1, 0, 1), mergeNamed("B", 2, 0, 2)},
		[]mergeRow{mergeNamed("E", 5, 0, 10), mergeNamed("F", 6, 0, 11)},
	)
	g0.iter.blockAfter = 1
	g0.iter.gate = gate
	g1 := newMergeStreamScan([]string{mergeNameTag}, "", "",
		[]mergeRow{mergeNamed("C", 3, 0, 5), mergeNamed("D", 4, 0, 6)},
		[]mergeRow{mergeNamed("G", 7, 0, 12), mergeNamed("H", 8, 0, 13)},
	)
	g1.iter.blockAfter = 1
	g1.iter.gate = gate

	var chunks [][]string
	gateClosed := false
	sink := sinkFunc(func(_ context.Context, m bus.Message) error {
		resp := m.Data().(*streamv1.QueryResponse)
		chunks = append(chunks, mergeNames(resp.Elements))
		if len(chunks) == 1 {
			// The first full chunk must flush while both groups' second batches are still gated.
			require.Equal(t, 1, g0.iter.pulled, "group 0 second batch pulled before first chunk emitted")
			require.Equal(t, 1, g1.iter.pulled, "group 1 second batch pulled before first chunk emitted")
			close(gate)
			gateClosed = true
		}
		return nil
	})

	p := newOracleStandaloneProcessor(t)
	merge := &logical_stream.VecMerge{
		Groups:     []logical_stream.VecMergeGroup{{Scan: g0}, {Scan: g1}},
		Limit:      10,
		SortByTime: true,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	chunker := &streamChunker{sink: sink, maxRows: 2, maxBytes: 1 << 20}
	count, err := p.streamMergeChunks(ctx, merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
	require.NoError(t, err)
	require.NoError(t, chunker.finish(ctx, nil))
	require.True(t, gateClosed)
	require.Equal(t, 8, count)
	require.Equal(t, [][]string{{"A", "B"}, {"C", "D"}, {"E", "F"}, {"G", "H"}}, chunks)
	require.True(t, g0.iter.closed)
	require.True(t, g1.iter.closed)
}

func TestStreamMergeChunksLimitAndOffset(t *testing.T) {
	t.Run("offset limit stops before reading trailing batches", func(t *testing.T) {
		g0 := newMergeStreamScan([]string{mergeNameTag}, "", "",
			[]mergeRow{mergeNamed("A", 1, 0, 1), mergeNamed("C", 3, 0, 3)},
			[]mergeRow{mergeNamed("G", 7, 0, 7)},
		)
		g1 := newMergeStreamScan([]string{mergeNameTag}, "", "",
			[]mergeRow{mergeNamed("B", 2, 0, 2), mergeNamed("D", 4, 0, 4)},
			[]mergeRow{mergeNamed("H", 8, 0, 8)},
		)
		var chunks [][]string
		sink := sinkFunc(func(_ context.Context, m bus.Message) error {
			chunks = append(chunks, mergeNames(m.Data().(*streamv1.QueryResponse).Elements))
			return nil
		})
		p := newOracleStandaloneProcessor(t)
		merge := &logical_stream.VecMerge{
			Groups:     []logical_stream.VecMergeGroup{{Scan: g0}, {Scan: g1}},
			Offset:     1,
			Limit:      2,
			SortByTime: true,
		}
		chunker := &streamChunker{sink: sink, maxRows: 1, maxBytes: 1 << 20}
		count, err := p.streamMergeChunks(context.Background(), merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
		require.NoError(t, err)
		require.NoError(t, chunker.finish(context.Background(), nil))
		require.Equal(t, 2, count)
		require.Equal(t, [][]string{{"B"}, {"C"}}, chunks)
		require.Equal(t, 1, g0.iter.pulled, "group 0 trailing batch must not be pulled after limit")
		require.Equal(t, 1, g1.iter.pulled, "group 1 trailing batch must not be pulled after limit")
		require.True(t, g0.iter.closed)
		require.True(t, g1.iter.closed)
	})

	t.Run("index order desc strips hidden sort tag and keeps equal-key group order", func(t *testing.T) {
		g0 := newMergeStreamScan([]string{mergeNameTag, mergeKeyTag}, mergeKeyTag, mergeKeyTag,
			[]mergeRow{mergeNamed("A", 1, 5, 1), mergeNamed("B", 2, 5, 2)},
			[]mergeRow{mergeNamed("E", 5, 1, 5)},
		)
		g1 := newMergeStreamScan([]string{mergeNameTag, mergeKeyTag}, mergeKeyTag, mergeKeyTag,
			[]mergeRow{mergeNamed("C", 3, 5, 3), mergeNamed("D", 4, 2, 4)},
			[]mergeRow{mergeNamed("F", 6, 0, 6)},
		)
		var elements []*streamv1.Element
		sink := sinkFunc(func(_ context.Context, m bus.Message) error {
			elements = append(elements, m.Data().(*streamv1.QueryResponse).Elements...)
			return nil
		})
		p := newOracleStandaloneProcessor(t)
		merge := &logical_stream.VecMerge{
			Groups: []logical_stream.VecMergeGroup{{Scan: g0}, {Scan: g1}},
			Offset: 1,
			Limit:  3,
			Desc:   true,
		}
		chunker := &streamChunker{sink: sink, maxRows: 2, maxBytes: 1 << 20}
		count, err := p.streamMergeChunks(context.Background(), merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
		require.NoError(t, err)
		require.NoError(t, chunker.finish(context.Background(), nil))
		require.Equal(t, 3, count)
		require.Equal(t, []string{"B", "C", "D"}, mergeNames(elements))
		for _, element := range elements {
			for _, family := range element.GetTagFamilies() {
				for _, tag := range family.GetTags() {
					require.NotEqual(t, mergeKeyTag, tag.GetKey())
				}
			}
		}
		require.Equal(t, 1, g1.iter.pulled, "group 1 trailing batch must not be pulled after limit")
	})

	t.Run("byte cap splits chunks and isolates oversized elements", func(t *testing.T) {
		big := string(make([]byte, 512))
		g0 := newMergeStreamScan([]string{mergeNameTag}, "", "",
			[]mergeRow{mergeNamed("a", 1, 0, 1), mergeNamed(big, 2, 0, 2)},
		)
		g1 := newMergeStreamScan([]string{mergeNameTag}, "", "",
			[]mergeRow{mergeNamed("b", 3, 0, 3), mergeNamed("c", 4, 0, 4)},
		)
		var sizes []int
		sink := sinkFunc(func(_ context.Context, m bus.Message) error {
			sizes = append(sizes, len(m.Data().(*streamv1.QueryResponse).Elements))
			return nil
		})
		p := newOracleStandaloneProcessor(t)
		merge := &logical_stream.VecMerge{
			Groups:     []logical_stream.VecMergeGroup{{Scan: g0}, {Scan: g1}},
			Limit:      10,
			SortByTime: true,
		}
		chunker := &streamChunker{sink: sink, maxRows: 100, maxBytes: 128}
		count, err := p.streamMergeChunks(context.Background(), merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
		require.NoError(t, err)
		require.NoError(t, chunker.finish(context.Background(), nil))
		require.Equal(t, 4, count)
		require.Equal(t, []int{1, 1, 2}, sizes)
	})

	t.Run("zero limit returns empty without opening groups and traced finish attaches trace", func(t *testing.T) {
		g0 := newMergeStreamScan([]string{mergeNameTag}, "", "", []mergeRow{mergeNamed("A", 1, 0, 1)})
		var sent []*streamv1.QueryResponse
		sink := sinkFunc(func(_ context.Context, m bus.Message) error {
			sent = append(sent, m.Data().(*streamv1.QueryResponse))
			return nil
		})
		p := newOracleStandaloneProcessor(t)
		merge := &logical_stream.VecMerge{
			Groups:     []logical_stream.VecMergeGroup{{Scan: g0}},
			Limit:      0,
			SortByTime: true,
		}
		chunker := &streamChunker{sink: sink, maxRows: 2, maxBytes: 1 << 20, hold: true}
		count, err := p.streamMergeChunks(context.Background(), merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
		require.NoError(t, err)
		require.NoError(t, chunker.finish(context.Background(), func(last *streamv1.QueryResponse) {
			last.Trace = &commonv1.Trace{TraceId: "t"}
		}))
		require.Equal(t, 0, count)
		require.False(t, g0.opened)
		require.Len(t, sent, 1)
		require.Empty(t, sent[0].Elements)
		require.NotNil(t, sent[0].Trace)
	})

	t.Run("traced multi-chunk holds last chunk and skips nil-schema group", func(t *testing.T) {
		empty := &mergeStreamScan{iter: &mergeStreamIter{}}
		g0 := newMergeStreamScan([]string{mergeNameTag}, "", "",
			[]mergeRow{mergeNamed("A", 1, 0, 1), mergeNamed("C", 3, 0, 3)},
		)
		g1 := newMergeStreamScan([]string{mergeNameTag}, "", "",
			[]mergeRow{mergeNamed("B", 2, 0, 2)},
		)
		var sent []*streamv1.QueryResponse
		sink := sinkFunc(func(_ context.Context, m bus.Message) error {
			sent = append(sent, m.Data().(*streamv1.QueryResponse))
			return nil
		})
		p := newOracleStandaloneProcessor(t)
		merge := &logical_stream.VecMerge{
			Groups:     []logical_stream.VecMergeGroup{{Scan: empty}, {Scan: g0}, {Scan: g1}},
			Limit:      10,
			SortByTime: true,
		}
		chunker := &streamChunker{sink: sink, maxRows: 2, maxBytes: 1 << 20, hold: true}
		count, err := p.streamMergeChunks(context.Background(), merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
		require.NoError(t, err)
		require.Len(t, sent, 1, "the final chunk stays held until finish attaches the trace")
		require.NoError(t, chunker.finish(context.Background(), func(last *streamv1.QueryResponse) {
			last.Trace = &commonv1.Trace{TraceId: "t"}
		}))
		require.Equal(t, 3, count)
		require.Len(t, sent, 2)
		require.Nil(t, sent[0].Trace)
		require.NotNil(t, sent[1].Trace)
		require.Equal(t, []string{"A", "B"}, mergeNames(sent[0].Elements))
		require.Equal(t, []string{"C"}, mergeNames(sent[1].Elements))
		require.True(t, empty.iter.closed)
	})
}

func TestStreamMergeChunksCancellation(t *testing.T) {
	t.Run("context cancellation during sink send stops and closes iterators", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		owner := &countingOwner{}
		g0 := newMergeStreamScan([]string{mergeNameTag}, "", "",
			[]mergeRow{mergeNamed("A", 1, 0, 1), mergeNamed("C", 3, 0, 3)},
			[]mergeRow{mergeNamed("E", 5, 0, 5)},
		)
		g1 := newMergeStreamScan([]string{mergeNameTag}, "", "",
			[]mergeRow{mergeNamed("B", 2, 0, 2), mergeNamed("D", 4, 0, 4)},
			[]mergeRow{mergeNamed("F", 6, 0, 6)},
		)
		g0.iter.batches[0].Owners.Pin(owner)
		g1.iter.batches[0].Owners.Pin(owner)

		var sent int
		sink := sinkFunc(func(_ context.Context, _ bus.Message) error {
			sent++
			if sent == 1 {
				cancel()
			}
			return nil
		})
		p := newOracleStandaloneProcessor(t)
		merge := &logical_stream.VecMerge{
			Groups:     []logical_stream.VecMergeGroup{{Scan: g0}, {Scan: g1}},
			Limit:      10,
			SortByTime: true,
		}
		chunker := &streamChunker{sink: sink, maxRows: 2, maxBytes: 1 << 20}
		_, err := p.streamMergeChunks(ctx, merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, sent)
		require.Equal(t, 1, g0.iter.pulled)
		require.Equal(t, 1, g1.iter.pulled)
		require.True(t, g0.iter.closed)
		require.True(t, g1.iter.closed)
		require.Equal(t, 2, owner.releases, "pinned batch owners must be released on cancel")
	})

	t.Run("sink error stops and closes iterators", func(t *testing.T) {
		boom := errors.New("sink failed")
		g0 := newMergeStreamScan([]string{mergeNameTag}, "", "",
			[]mergeRow{mergeNamed("A", 1, 0, 1)},
			[]mergeRow{mergeNamed("C", 3, 0, 3)},
		)
		g1 := newMergeStreamScan([]string{mergeNameTag}, "", "",
			[]mergeRow{mergeNamed("B", 2, 0, 2)},
			[]mergeRow{mergeNamed("D", 4, 0, 4)},
		)
		sink := sinkFunc(func(_ context.Context, _ bus.Message) error { return boom })
		p := newOracleStandaloneProcessor(t)
		merge := &logical_stream.VecMerge{
			Groups:     []logical_stream.VecMergeGroup{{Scan: g0}, {Scan: g1}},
			Limit:      10,
			SortByTime: true,
		}
		chunker := &streamChunker{sink: sink, maxRows: 1, maxBytes: 1 << 20}
		_, err := p.streamMergeChunks(context.Background(), merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
		require.ErrorIs(t, err, boom)
		require.Equal(t, 1, g0.iter.pulled)
		require.Equal(t, 1, g1.iter.pulled)
		require.True(t, g0.iter.closed)
		require.True(t, g1.iter.closed)
	})

	t.Run("open error on later group closes earlier group iterator", func(t *testing.T) {
		g0 := newMergeStreamScan([]string{mergeNameTag}, "", "", []mergeRow{mergeNamed("A", 1, 0, 1)})
		g1 := &mergeStreamScan{openErr: errors.New("open failed")}
		p := newOracleStandaloneProcessor(t)
		merge := &logical_stream.VecMerge{
			Groups:     []logical_stream.VecMergeGroup{{Scan: g0}, {Scan: g1}},
			Limit:      10,
			SortByTime: true,
		}
		chunker := &streamChunker{sink: &recordingSink{}, maxRows: 2, maxBytes: 1 << 20}
		_, err := p.streamMergeChunks(context.Background(), merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
		require.ErrorContains(t, err, "open failed")
		require.True(t, g0.iter.closed)
	})

	t.Run("index-ordered group missing order key fails and closes iterators", func(t *testing.T) {
		g0 := newMergeStreamScan([]string{mergeNameTag, mergeKeyTag}, mergeKeyTag, "", []mergeRow{mergeNamed("A", 1, 1, 1)})
		g1 := newMergeStreamScan([]string{mergeNameTag}, "", "", []mergeRow{mergeNamed("B", 2, 0, 2)})
		p := newOracleStandaloneProcessor(t)
		merge := &logical_stream.VecMerge{
			Groups: []logical_stream.VecMergeGroup{{Scan: g0}, {Scan: g1}},
			Limit:  10,
		}
		chunker := &streamChunker{sink: &recordingSink{}, maxRows: 2, maxBytes: 1 << 20}
		_, err := p.streamMergeChunks(context.Background(), merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
		require.ErrorContains(t, err, "lacks an order key column")
		require.True(t, g0.iter.closed)
		require.True(t, g1.iter.closed)
	})
}

func TestStreamMergeChunksCrossGroupDuplicates(t *testing.T) {
	t.Run("deduplicates across groups and chunk boundaries with schema evolution", func(t *testing.T) {
		// Element 1 appears in both groups at ts=1 (group 0 wins and keeps its extra tag).
		// Element 2 appears in group 1 at ts=2 (chunk 1) and again in group 0 at ts=5 (later chunk).
		g0 := newMergeStreamScan([]string{mergeNameTag, mergeExtra}, "", "",
			[]mergeRow{
				{id: 1, ts: 1, tags: map[string]string{mergeNameTag: "A-g0", mergeExtra: "ea"}},
				{id: 3, ts: 3, tags: map[string]string{mergeNameTag: "C", mergeExtra: "ec"}},
			},
			[]mergeRow{
				{id: 2, ts: 5, tags: map[string]string{mergeNameTag: "B-late", mergeExtra: "eb"}},
				{id: 4, ts: 6, tags: map[string]string{mergeNameTag: "D", mergeExtra: "ed"}},
			},
		)
		g1 := newMergeStreamScan([]string{mergeNameTag}, "", "",
			[]mergeRow{
				mergeNamed("A-g1", 1, 0, 1),
				mergeNamed("B-g1", 2, 0, 2),
			},
		)
		var chunks [][]*streamv1.Element
		sink := sinkFunc(func(_ context.Context, m bus.Message) error {
			chunks = append(chunks, m.Data().(*streamv1.QueryResponse).Elements)
			return nil
		})
		p := newOracleStandaloneProcessor(t)
		merge := &logical_stream.VecMerge{
			Groups:     []logical_stream.VecMergeGroup{{Scan: g0}, {Scan: g1}},
			Limit:      10,
			SortByTime: true,
		}
		chunker := &streamChunker{sink: sink, maxRows: 2, maxBytes: 1 << 20}
		count, err := p.streamMergeChunks(context.Background(), merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
		require.NoError(t, err)
		require.NoError(t, chunker.finish(context.Background(), nil))
		require.Equal(t, 4, count)
		require.Len(t, chunks, 2)
		var all []*streamv1.Element
		for _, c := range chunks {
			all = append(all, c...)
		}
		require.Equal(t, []string{
			"A-g0[f:name=A-g0,f:extra=ea]",
			"B-g1[f:name=B-g1]",
			"C[f:name=C,f:extra=ec]",
			"D[f:name=D,f:extra=ed]",
		}, describeMergeElements(all))
	})

	t.Run("duplicates do not consume offset or limit", func(t *testing.T) {
		g0 := newMergeStreamScan([]string{mergeNameTag}, "", "",
			[]mergeRow{mergeNamed("A", 1, 0, 1), mergeNamed("B", 2, 0, 3)},
		)
		g1 := newMergeStreamScan([]string{mergeNameTag}, "", "",
			[]mergeRow{mergeNamed("A", 1, 0, 1), mergeNamed("C", 3, 0, 2)},
		)
		var elements []*streamv1.Element
		sink := sinkFunc(func(_ context.Context, m bus.Message) error {
			elements = append(elements, m.Data().(*streamv1.QueryResponse).Elements...)
			return nil
		})
		p := newOracleStandaloneProcessor(t)
		merge := &logical_stream.VecMerge{
			Groups:     []logical_stream.VecMergeGroup{{Scan: g0}, {Scan: g1}},
			Offset:     1,
			Limit:      2,
			SortByTime: true,
		}
		chunker := &streamChunker{sink: sink, maxRows: 1, maxBytes: 1 << 20}
		count, err := p.streamMergeChunks(context.Background(), merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
		require.NoError(t, err)
		require.NoError(t, chunker.finish(context.Background(), nil))
		require.Equal(t, 2, count)
		require.Equal(t, []string{"C", "B"}, mergeNames(elements))
	})

	t.Run("plan dispatch matches unary multi-group filtered merge", func(t *testing.T) {
		p := newOracleProcessor(t)
		rowsA, rowsB := oracleMultiGroupRows()
		req := oracleRequest([]string{oracleClientTag}, true, "")
		req.Groups = []string{"test", "test-b"}

		unaryPlan, _ := newOracleGroupsPlan(t, req, []string{oracleClientTag, oracleCriteriaTag}, "", rowsA, rowsB)
		handled, unaryMsg := p.tryStreamVecDispatch(context.Background(), unaryPlan, req, false)
		require.True(t, handled)
		want := oracleProtoServices(t, unaryMsg.Data().(*streamv1.QueryResponse).GetElements())

		streamPlan, _ := newOracleGroupsPlan(t, req, []string{oracleClientTag, oracleCriteriaTag}, "", rowsA, rowsB)
		var gotServices []string
		sink := sinkFunc(func(_ context.Context, m bus.Message) error {
			raw, ok := m.Data().([]byte)
			require.True(t, ok, "distributed multi-group raw-wire path must emit native frame bytes, got %T", m.Data())
			require.True(t, bytes.HasPrefix(raw, streamframe.Magic[:]), "frame must start with native stream magic")
			batch, decErr := streamframe.Decode(raw)
			require.NoError(t, decErr)
			gotServices = append(gotServices, oracleFrameServices(t, batch)...)
			return nil
		})
		chunker := &streamChunker{sink: sink, maxRows: 1, maxBytes: 1 << 20}
		defer chunker.release()
		count, err := p.streamPlanChunks(context.Background(), streamPlan, req, chunker)
		require.NoError(t, err)
		require.NoError(t, chunker.finish(context.Background(), nil))
		require.Equal(t, len(want), count)
		require.Equal(t, want, gotServices)
	})
}

func TestStreamMergeChunksNativeFrames(t *testing.T) {
	t.Run("distributed index order emits native frames with order key and strips hidden tag", func(t *testing.T) {
		p := newOracleProcessor(t)
		g0 := newMergeStreamScan([]string{mergeNameTag, mergeKeyTag}, mergeKeyTag, mergeKeyTag,
			[]mergeRow{mergeNamed("A", 1, 10, 1), mergeNamed("C", 3, 30, 3)},
		)
		g1 := newMergeStreamScan([]string{mergeNameTag, mergeKeyTag}, mergeKeyTag, mergeKeyTag,
			[]mergeRow{mergeNamed("B", 2, 20, 2), mergeNamed("D", 4, 40, 4)},
		)
		var frames [][]byte
		sink := sinkFunc(func(_ context.Context, m bus.Message) error {
			raw, ok := m.Data().([]byte)
			require.True(t, ok, "expected native frame []byte, got %T", m.Data())
			require.True(t, bytes.HasPrefix(raw, streamframe.Magic[:]))
			frames = append(frames, raw)
			return nil
		})
		merge := &logical_stream.VecMerge{
			Groups: []logical_stream.VecMergeGroup{{Scan: g0}, {Scan: g1}},
			Limit:  10,
		}
		chunker := &streamChunker{sink: sink, maxRows: 4, maxBytes: 1 << 20}
		defer chunker.release()
		count, err := p.streamMergeChunks(context.Background(), merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
		require.NoError(t, err)
		require.NoError(t, chunker.finish(context.Background(), nil))
		require.Equal(t, 4, count)
		// Identical group schemas share one canonical schema pointer, so all 4 rows pack into one frame.
		require.Len(t, frames, 1)

		batch, decErr := streamframe.Decode(frames[0])
		require.NoError(t, decErr)
		require.GreaterOrEqual(t, batch.Schema.OrderKeyIndex(), 0, "index-ordered native frame must preserve RoleOrderKey")
		_, hasHiddenOrder := batch.Schema.TagIndex(mergeFamily, mergeKeyTag)
		require.False(t, hasHiddenOrder, "hidden order tag must be stripped from frame schema")
		elems, buildErr := vstream.BuildElementsFromBatch(batch, vstream.ProjectionFromBatchSchema(batch))
		require.NoError(t, buildErr)
		require.Equal(t, []string{"A", "B", "C", "D"}, mergeNames(elems))
	})

	t.Run("schema evolution flushes frame chunks at schema boundary without null tag leakage", func(t *testing.T) {
		p := newOracleProcessor(t)
		g0 := newMergeStreamScan([]string{mergeNameTag, mergeExtra}, "", "",
			[]mergeRow{
				{id: 1, ts: 1, tags: map[string]string{mergeNameTag: "A", mergeExtra: "ea"}},
				{id: 3, ts: 3, tags: map[string]string{mergeNameTag: "C", mergeExtra: "ec"}},
			},
		)
		g1 := newMergeStreamScan([]string{mergeNameTag}, "", "",
			[]mergeRow{mergeNamed("B", 2, 0, 2)},
		)
		var decoded []*vectorized.RecordBatch
		sink := sinkFunc(func(_ context.Context, m bus.Message) error {
			raw, ok := m.Data().([]byte)
			require.True(t, ok, "expected native frame []byte, got %T", m.Data())
			require.True(t, bytes.HasPrefix(raw, streamframe.Magic[:]))
			batch, decErr := streamframe.Decode(raw)
			require.NoError(t, decErr)
			decoded = append(decoded, batch)
			return nil
		})
		merge := &logical_stream.VecMerge{
			Groups:     []logical_stream.VecMergeGroup{{Scan: g0}, {Scan: g1}},
			Limit:      10,
			SortByTime: true,
		}
		chunker := &streamChunker{sink: sink, maxRows: 10, maxBytes: 1 << 20}
		defer chunker.release()
		count, err := p.streamMergeChunks(context.Background(), merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
		require.NoError(t, err)
		require.NoError(t, chunker.finish(context.Background(), nil))
		require.Equal(t, 3, count)
		require.Len(t, decoded, 3, "schema transitions A(g0) -> B(g1) -> C(g0) must flush separate frame chunks")

		_, hasExtra0 := decoded[0].Schema.TagIndex(mergeFamily, mergeExtra)
		_, hasExtra1 := decoded[1].Schema.TagIndex(mergeFamily, mergeExtra)
		_, hasExtra2 := decoded[2].Schema.TagIndex(mergeFamily, mergeExtra)
		require.True(t, hasExtra0)
		require.False(t, hasExtra1, "group 1 frame must not leak null extra tag from group 0")
		require.True(t, hasExtra2)

		var all []*streamv1.Element
		for _, batch := range decoded {
			elems, buildErr := vstream.BuildElementsFromBatch(batch, vstream.ProjectionFromBatchSchema(batch))
			require.NoError(t, buildErr)
			all = append(all, elems...)
		}
		require.Equal(t, []string{
			"A[f:name=A,f:extra=ea]",
			"B[f:name=B]",
			"C[f:name=C,f:extra=ec]",
		}, describeMergeElements(all))
	})

	t.Run("traced, standalone, and wire-mode-off fall back to proto responses", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			distributed bool
			wireRaw     bool
			traced      bool
		}{
			{name: "traced", distributed: true, wireRaw: true, traced: true},
			{name: "standalone", distributed: false, wireRaw: true, traced: false},
			{name: "wire-mode-off", distributed: true, wireRaw: false, traced: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				prev := data.StreamWireModeRaw()
				data.SetStreamWireModeRaw(tc.wireRaw)
				t.Cleanup(func() { data.SetStreamWireModeRaw(prev) })

				p := &streamQueryProcessor{
					distributed:  tc.distributed,
					queryService: &queryService{log: logger.GetLogger("test")},
				}
				g0 := newMergeStreamScan([]string{mergeNameTag}, "", "", []mergeRow{mergeNamed("A", 1, 0, 1)})
				g1 := newMergeStreamScan([]string{mergeNameTag}, "", "", []mergeRow{mergeNamed("B", 2, 0, 2)})
				var got []*streamv1.QueryResponse
				sink := sinkFunc(func(_ context.Context, m bus.Message) error {
					resp, ok := m.Data().(*streamv1.QueryResponse)
					require.True(t, ok, "%s must emit proto response, got %T", tc.name, m.Data())
					got = append(got, resp)
					return nil
				})
				merge := &logical_stream.VecMerge{
					Groups:     []logical_stream.VecMergeGroup{{Scan: g0}, {Scan: g1}},
					Limit:      10,
					SortByTime: true,
				}
				chunker := &streamChunker{sink: sink, maxRows: 2, maxBytes: 1 << 20, hold: tc.traced}
				defer chunker.release()
				count, err := p.streamMergeChunks(context.Background(), merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
				require.NoError(t, err)
				require.NoError(t, chunker.finish(context.Background(), func(last *streamv1.QueryResponse) {
					last.Trace = &commonv1.Trace{TraceId: "t"}
				}))
				require.Equal(t, 2, count)
				require.Len(t, got, 1)
				require.Equal(t, []string{"A", "B"}, mergeNames(got[0].Elements))
				if tc.traced {
					require.NotNil(t, got[0].Trace)
				}
			})
		}
	})
}

type vecSourceExecContext struct {
	src executor.StreamVecScanSource
}

func (e *vecSourceExecContext) QueryVectorized(context.Context, model.StreamQueryOptions) (executor.StreamVecScanSource, error) {
	return e.src, nil
}

func (*vecSourceExecContext) VectorizedConfig() vstream.VectorizedConfig {
	return vstream.DefaultConfig()
}

type orderedBarrierVecSource struct {
	schema     *vectorized.BatchSchema
	gate       <-chan struct{}
	batches    []*vectorized.RecordBatch
	blockAfter int
	pulled     atomic.Int32
}

func (s *orderedBarrierVecSource) Schema() *vectorized.BatchSchema { return s.schema }

func (s *orderedBarrierVecSource) Ordered() bool { return true }

func (s *orderedBarrierVecSource) NextBatch(ctx context.Context) (*vectorized.RecordBatch, error) {
	idx := int(s.pulled.Load())
	if s.blockAfter > 0 && idx >= s.blockAfter && s.gate != nil {
		select {
		case <-s.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if idx >= len(s.batches) {
		return nil, nil
	}
	s.pulled.Add(1)
	return s.batches[idx], nil
}

func (s *orderedBarrierVecSource) Release() {}

type orderedBarrierRow struct {
	service string
	seq     string
	elemID  uint64
	ts      int64
}

func orderedBarrierBatch(schema *vectorized.BatchSchema, rows []orderedBarrierRow, orderTag string) *vectorized.RecordBatch {
	batch := vectorized.NewRecordBatch(schema, len(rows))
	tsCol := batch.Columns[schema.TimestampIndex()].(*vectorized.TypedColumn[int64])
	elemCol := batch.Columns[schema.ElementIDIndex()].(*vectorized.TypedColumn[int64])
	seriesCol := batch.Columns[schema.SeriesIDIndex()].(*vectorized.TypedColumn[int64])
	svcIdx, _ := schema.TagIndex(oracleFamily, oracleClientTag)
	svcCol := batch.Columns[svcIdx].(*vectorized.TypedColumn[*modelv1.TagValue])
	var orderCol *vectorized.TypedColumn[*modelv1.TagValue]
	var keyCol *vectorized.TypedColumn[[]byte]
	if orderTag != "" {
		oIdx, _ := schema.TagIndex(oracleFamily, orderTag)
		orderCol = batch.Columns[oIdx].(*vectorized.TypedColumn[*modelv1.TagValue])
		keyCol = batch.Columns[schema.OrderKeyIndex()].(*vectorized.TypedColumn[[]byte])
	}
	for _, r := range rows {
		tsCol.Append(r.ts)
		elemCol.Append(vstream.ElementIDToColumn(r.elemID))
		seriesCol.Append(1)
		svcCol.Append(oracleStr(r.service))
		if orderCol != nil {
			orderCol.Append(oracleStr(r.seq))
			keyCol.Append([]byte(r.seq))
		}
		batch.Len++
	}
	return batch
}

func TestStreamMergeChunksProductionPathBarrier(t *testing.T) {
	for _, tc := range []struct {
		name      string
		orderRule string
		desc      bool
	}{
		{name: "ts-asc", orderRule: "", desc: false},
		{name: "ts-desc", orderRule: "", desc: true},
		{name: "index-asc", orderRule: oracleIndexRule, desc: false},
		{name: "index-desc", orderRule: oracleIndexRule, desc: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newOracleProcessor(t)
			executedTags := []string{oracleClientTag}
			orderTag := ""
			if tc.orderRule != "" {
				executedTags = []string{oracleClientTag, oracleOrderTag}
				orderTag = oracleOrderTag
			}
			req := oracleRequest(executedTags, false, tc.orderRule)
			req.Groups = []string{"test", "test-b"}
			req.Limit = 20
			if tc.desc {
				req.OrderBy = &modelv1.QueryOrder{IndexRuleName: tc.orderRule, Sort: modelv1.Sort_SORT_DESC}
			} else {
				req.OrderBy = &modelv1.QueryOrder{IndexRuleName: tc.orderRule, Sort: modelv1.Sort_SORT_ASC}
			}

			// Build two ordered batches per group (in the requested direction).
			g0b0 := []orderedBarrierRow{
				{ts: 100, elemID: 1, service: "g0-1", seq: "010"},
				{ts: 200, elemID: 2, service: "g0-2", seq: "020"},
			}
			g0b1 := []orderedBarrierRow{
				{ts: 500, elemID: 5, service: "g0-5", seq: "050"},
				{ts: 600, elemID: 6, service: "g0-6", seq: "060"},
			}
			g1b0 := []orderedBarrierRow{
				{ts: 150, elemID: 3, service: "g1-3", seq: "015"},
				{ts: 250, elemID: 4, service: "g1-4", seq: "025"},
			}
			g1b1 := []orderedBarrierRow{
				{ts: 550, elemID: 7, service: "g1-7", seq: "055"},
				{ts: 650, elemID: 8, service: "g1-8", seq: "065"},
			}
			want := []string{"g0-1", "g1-3", "g0-2", "g1-4", "g0-5", "g1-7", "g0-6", "g1-8"}
			if tc.desc {
				g0b0, g0b1 = []orderedBarrierRow{g0b1[1], g0b1[0]}, []orderedBarrierRow{g0b0[1], g0b0[0]}
				g1b0, g1b1 = []orderedBarrierRow{g1b1[1], g1b1[0]}, []orderedBarrierRow{g1b0[1], g1b0[0]}
				want = []string{"g1-8", "g0-6", "g1-7", "g0-5", "g1-4", "g0-2", "g1-3", "g0-1"}
			}

			gate := make(chan struct{})
			sources := make([]*orderedBarrierVecSource, 2)
			groupBatches := [][][]orderedBarrierRow{{g0b0, g0b1}, {g1b0, g1b1}}
			metadata := make([]*commonv1.Metadata, 0, 2)
			schemas := make([]logical.Schema, 0, 2)
			ecc := make([]executor.StreamExecutionContext, 0, 2)
			for i := range 2 {
				sch, err := logical_stream.BuildSchema(oracleStreamSchema(), oracleIndexRules())
				require.NoError(t, err)
				batchSchema := oracleBatchSchema(executedTags, orderTag)
				src := &orderedBarrierVecSource{
					schema: batchSchema,
					gate:   gate,
					batches: []*vectorized.RecordBatch{
						orderedBarrierBatch(batchSchema, groupBatches[i][0], orderTag),
						orderedBarrierBatch(batchSchema, groupBatches[i][1], orderTag),
					},
					blockAfter: 1,
				}
				sources[i] = src
				md := oracleStreamSchema().GetMetadata()
				md.Group = req.Groups[i]
				metadata = append(metadata, md)
				schemas = append(schemas, sch)
				ecc = append(ecc, &vecSourceExecContext{src: src})
			}

			plan, err := logical_stream.Analyze(req, metadata, schemas, ecc)
			require.NoError(t, err)

			var got []string
			gateClosed := false
			sink := sinkFunc(func(_ context.Context, m bus.Message) error {
				raw, ok := m.Data().([]byte)
				require.True(t, ok, "expected native frame bytes")
				batch, decErr := streamframe.Decode(raw)
				require.NoError(t, decErr)
				if tc.orderRule != "" {
					require.GreaterOrEqual(t, batch.Schema.OrderKeyIndex(), 0, "native frame must preserve RoleOrderKey")
				}
				got = append(got, oracleFrameServices(t, batch)...)
				if !gateClosed {
					// First chunk MUST arrive through localIndexScan.OpenVectorized while both
					// groups' trailing storage batches are still blocked behind the barrier.
					require.Equal(t, int32(1), sources[0].pulled.Load())
					require.Equal(t, int32(1), sources[1].pulled.Load())
					close(gate)
					gateClosed = true
				}
				return nil
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			chunker := &streamChunker{sink: sink, maxRows: 2, maxBytes: 1 << 20}
			defer chunker.release()
			count, runErr := p.streamPlanChunks(ctx, plan, req, chunker)
			require.NoError(t, runErr)
			require.NoError(t, chunker.finish(ctx, nil))
			require.True(t, gateClosed)
			require.Equal(t, len(want), count)
			require.Equal(t, want, got)
		})
	}
}

type trackingBudgetLease struct {
	used  atomic.Uint64
	peak  atomic.Uint64
	limit uint64
}

func (l *trackingBudgetLease) Charge(bytes uint64) error {
	for {
		cur := l.used.Load()
		if cur+bytes > l.limit {
			return fmt.Errorf("%w: limit %d used %d requested %d", protector.ErrQueryResourceExhausted, l.limit, cur, bytes)
		}
		if l.used.CompareAndSwap(cur, cur+bytes) {
			next := cur + bytes
			for {
				p := l.peak.Load()
				if next <= p || l.peak.CompareAndSwap(p, next) {
					return nil
				}
			}
		}
	}
}

func (l *trackingBudgetLease) Refund(bytes uint64) {
	for {
		cur := l.used.Load()
		var next uint64
		if bytes < cur {
			next = cur - bytes
		}
		if l.used.CompareAndSwap(cur, next) {
			return
		}
	}
}

func (l *trackingBudgetLease) Limit() uint64 { return l.limit }
func (l *trackingBudgetLease) Used() uint64  { return l.used.Load() }
func (l *trackingBudgetLease) Owner() any    { return l }

func TestStreamMergeChunksMemoryBudget(t *testing.T) {
	t.Run("multi-chunk stream stays bounded and refunds per chunk", func(t *testing.T) {
		for _, distributed := range []bool{true, false} {
			mode := "proto"
			if distributed {
				mode = "frame"
			}
			t.Run(mode, func(t *testing.T) {
				prev := data.StreamWireModeRaw()
				data.SetStreamWireModeRaw(true)
				t.Cleanup(func() { data.SetStreamWireModeRaw(prev) })

				// 40 chunks * ~40 KiB = ~1.6 MiB total delivered, running inside a 256 KiB lease.
				payload := string(make([]byte, 8<<10))
				const rowsPerGroup = 100
				g0Rows := make([]mergeRow, rowsPerGroup)
				g1Rows := make([]mergeRow, rowsPerGroup)
				for i := range rowsPerGroup {
					g0Rows[i] = mergeNamed(payload, uint64(2*i+1), 0, int64(2*i+1))
					g1Rows[i] = mergeNamed(payload, uint64(2*i+2), 0, int64(2*i+2))
				}
				g0 := newMergeStreamScan([]string{mergeNameTag}, "", "", g0Rows)
				g1 := newMergeStreamScan([]string{mergeNameTag}, "", "", g1Rows)

				lease := &trackingBudgetLease{limit: 256 << 10}
				ctx := query.WithBudgetLease(context.Background(), lease)
				p := &streamQueryProcessor{
					distributed:  distributed,
					queryService: &queryService{log: logger.GetLogger("test")},
				}
				var chunks int
				sink := sinkFunc(func(_ context.Context, m bus.Message) error {
					chunks++
					// Every delivered chunk must arrive with a live charge attached.
					require.NotNil(t, m.Charge())
					require.Positive(t, m.Charge().Size())
					return nil
				})
				merge := &logical_stream.VecMerge{
					Groups:     []logical_stream.VecMergeGroup{{Scan: g0}, {Scan: g1}},
					Limit:      2 * rowsPerGroup,
					SortByTime: true,
				}
				chunker := &streamChunker{sink: sink, maxRows: 5, maxBytes: 48 << 10}
				defer chunker.release()
				count, err := p.streamMergeChunks(ctx, merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
				require.NoError(t, err)
				require.NoError(t, chunker.finish(ctx, nil))
				require.Equal(t, 2*rowsPerGroup, count)
				require.Greater(t, chunks, 20)
				require.Less(t, lease.peak.Load(), uint64(256<<10), "live buffer peak must stay far below total delivered ~1.6 MiB")
				require.Zero(t, lease.Used(), "every chunk and dedup charge must be refunded on completion")
			})
		}
	})

	t.Run("seen-set growth including offset rows is charged and refunded", func(t *testing.T) {
		const rowsPerGroup = 2500
		g0Rows := make([]mergeRow, rowsPerGroup)
		g1Rows := make([]mergeRow, rowsPerGroup)
		for i := range rowsPerGroup {
			g0Rows[i] = mergeNamed("x", uint64(2*i+1), 0, int64(2*i+1))
			g1Rows[i] = mergeNamed("x", uint64(2*i+2), 0, int64(2*i+2))
		}
		g0 := newMergeStreamScan([]string{mergeNameTag}, "", "", g0Rows)
		g1 := newMergeStreamScan([]string{mergeNameTag}, "", "", g1Rows)

		// 5000 unique offset rows * 24B = 120 KiB exceeds a 64 KiB budget.
		lease := &trackingBudgetLease{limit: 64 << 10}
		ctx := query.WithBudgetLease(context.Background(), lease)
		p := newOracleStandaloneProcessor(t)
		merge := &logical_stream.VecMerge{
			Groups:     []logical_stream.VecMergeGroup{{Scan: g0}, {Scan: g1}},
			Offset:     4990,
			Limit:      10,
			SortByTime: true,
		}
		chunker := &streamChunker{sink: &recordingSink{}, maxRows: 10, maxBytes: 1 << 20}
		defer chunker.release()
		_, err := p.streamMergeChunks(ctx, merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
		var failure *common.Error
		require.ErrorAs(t, err, &failure)
		require.Equal(t, modelv1.Status_STATUS_RESOURCE_EXHAUSTED, failure.Status())
		require.Zero(t, lease.Used(), "seen-set charge must be refunded on exhaustion")
	})

	t.Run("traced held response stays charged until finish or release", func(t *testing.T) {
		payload := string(make([]byte, 4<<10))
		g0 := newMergeStreamScan([]string{mergeNameTag}, "", "",
			[]mergeRow{mergeNamed(payload, 1, 0, 1), mergeNamed(payload, 3, 0, 3)},
		)
		g1 := newMergeStreamScan([]string{mergeNameTag}, "", "",
			[]mergeRow{mergeNamed(payload, 2, 0, 2)},
		)
		lease := &trackingBudgetLease{limit: 1 << 20}
		ctx := query.WithBudgetLease(context.Background(), lease)
		p := newOracleStandaloneProcessor(t)
		var sent []*streamv1.QueryResponse
		sink := sinkFunc(func(_ context.Context, m bus.Message) error {
			sent = append(sent, m.Data().(*streamv1.QueryResponse))
			return nil
		})
		merge := &logical_stream.VecMerge{
			Groups:     []logical_stream.VecMergeGroup{{Scan: g0}, {Scan: g1}},
			Limit:      10,
			SortByTime: true,
		}
		chunker := &streamChunker{sink: sink, maxRows: 2, maxBytes: 1 << 20, hold: true}
		defer chunker.release()
		_, err := p.streamMergeChunks(ctx, merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
		require.NoError(t, err)
		require.Len(t, sent, 1)
		require.GreaterOrEqual(t, lease.Used(), uint64(4<<10), "traced held chunk must stay charged until finish")
		require.NoError(t, chunker.finish(ctx, func(last *streamv1.QueryResponse) {
			last.Trace = &commonv1.Trace{TraceId: "t"}
		}))
		require.Len(t, sent, 2)
		require.Zero(t, lease.Used(), "held chunk charge must be refunded after finish")
	})

	t.Run("oversized element returns RESOURCE_EXHAUSTED and refunds cleanly", func(t *testing.T) {
		for _, distributed := range []bool{true, false} {
			mode := "proto"
			if distributed {
				mode = "frame"
			}
			t.Run(mode, func(t *testing.T) {
				prev := data.StreamWireModeRaw()
				data.SetStreamWireModeRaw(true)
				t.Cleanup(func() { data.SetStreamWireModeRaw(prev) })

				big := string(make([]byte, 128<<10))
				g0 := newMergeStreamScan([]string{mergeNameTag}, "", "", []mergeRow{mergeNamed("small", 1, 0, 1)})
				g1 := newMergeStreamScan([]string{mergeNameTag}, "", "", []mergeRow{mergeNamed(big, 2, 0, 2)})
				lease := &trackingBudgetLease{limit: 32 << 10}
				ctx := query.WithBudgetLease(context.Background(), lease)
				p := &streamQueryProcessor{
					distributed:  distributed,
					queryService: &queryService{log: logger.GetLogger("test")},
				}
				sink := sinkFunc(func(context.Context, bus.Message) error { return nil })
				merge := &logical_stream.VecMerge{
					Groups:     []logical_stream.VecMergeGroup{{Scan: g0}, {Scan: g1}},
					Limit:      10,
					SortByTime: true,
				}
				chunker := &streamChunker{sink: sink, maxRows: 10, maxBytes: 1 << 20}
				defer chunker.release()
				_, err := p.streamMergeChunks(ctx, merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
				var failure *common.Error
				require.ErrorAs(t, err, &failure)
				require.Equal(t, modelv1.Status_STATUS_RESOURCE_EXHAUSTED, failure.Status())
				require.Zero(t, lease.Used(), "all charges must be refunded after oversized element rejection")
			})
		}
	})

	t.Run("cleanup refunds all charges on cancellation and sink failure", func(t *testing.T) {
		for _, kind := range []string{"cancel", "sink-error"} {
			t.Run(kind, func(t *testing.T) {
				payload := string(make([]byte, 4<<10))
				g0 := newMergeStreamScan([]string{mergeNameTag}, "", "",
					[]mergeRow{mergeNamed(payload, 1, 0, 1), mergeNamed(payload, 3, 0, 3)},
				)
				g1 := newMergeStreamScan([]string{mergeNameTag}, "", "",
					[]mergeRow{mergeNamed(payload, 2, 0, 2), mergeNamed(payload, 4, 0, 4)},
				)
				lease := &trackingBudgetLease{limit: 1 << 20}
				ctx, cancel := context.WithCancel(query.WithBudgetLease(context.Background(), lease))
				defer cancel()
				boom := errors.New("sink failed")
				calls := 0
				sink := sinkFunc(func(_ context.Context, _ bus.Message) error {
					calls++
					if kind == "cancel" && calls == 1 {
						cancel()
						return nil
					}
					if kind == "sink-error" && calls == 1 {
						return boom
					}
					return nil
				})
				p := newOracleStandaloneProcessor(t)
				merge := &logical_stream.VecMerge{
					Groups:     []logical_stream.VecMergeGroup{{Scan: g0}, {Scan: g1}},
					Limit:      10,
					SortByTime: true,
				}
				chunker := &streamChunker{sink: sink, maxRows: 1, maxBytes: 1 << 20, hold: true}
				_, err := p.streamMergeChunks(ctx, merge, &streamv1.QueryRequest{Name: "merge-stream"}, chunker)
				chunker.release()
				if kind == "cancel" {
					require.ErrorIs(t, err, context.Canceled)
				} else {
					require.ErrorIs(t, err, boom)
				}
				require.Zero(t, lease.Used(), "every charge including held chunk and seen set must be refunded on %s", kind)
			})
		}
	})
}

func wideTagNames(n int) []string {
	names := make([]string, n)
	for i := range n {
		names[i] = fmt.Sprintf("tag_%03d", i)
	}
	return names
}

func wideMergeRow(id uint64, ts int64, groupIdx, rowIdx int, tagNames []string) mergeRow {
	tags := make(map[string]string, len(tagNames))
	for colIdx, name := range tagNames {
		tags[name] = fmt.Sprintf("g%d-r%d-c%d", groupIdx, rowIdx, colIdx)
	}
	return mergeRow{id: id, ts: ts, tags: tags}
}

func TestStreamMergeChunksWideSchemaSmallBudgetRealAllocs(t *testing.T) {
	const (
		numTags = 100
		numRows = 8
	)
	tagNames := wideTagNames(numTags)

	t.Run("streamMergeChunks native frame", func(t *testing.T) {
		prev := data.StreamWireModeRaw()
		data.SetStreamWireModeRaw(true)
		t.Cleanup(func() { data.SetStreamWireModeRaw(prev) })

		g0Rows := make([]mergeRow, 0, numRows/2)
		g1Rows := make([]mergeRow, 0, numRows/2)
		for i := range numRows {
			ts := int64(i + 1)
			id := uint64(i + 1)
			if i%2 == 0 {
				g0Rows = append(g0Rows, wideMergeRow(id, ts, 0, i/2, tagNames))
			} else {
				g1Rows = append(g1Rows, wideMergeRow(id, ts, 1, i/2, tagNames))
			}
		}
		g0 := newMergeStreamScan(tagNames, "", "", g0Rows)
		g1 := newMergeStreamScan(tagNames, "", "", g1Rows)

		lease := &trackingBudgetLease{limit: 256 << 10}
		ctx := query.WithBudgetLease(context.Background(), lease)
		p := &streamQueryProcessor{
			distributed:  true,
			queryService: &queryService{log: logger.GetLogger("test")},
		}
		frames := make([][]byte, 0, numRows)
		sink := sinkFunc(func(_ context.Context, m bus.Message) error {
			raw, ok := m.Data().([]byte)
			require.True(t, ok, "expected native frame bytes, got %T", m.Data())
			frames = append(frames, raw)
			return nil
		})
		merge := &logical_stream.VecMerge{
			Groups:     []logical_stream.VecMergeGroup{{Scan: g0}, {Scan: g1}},
			Limit:      defaultStreamChunkRows,
			SortByTime: true,
		}
		chunker := &streamChunker{sink: sink, maxRows: defaultStreamChunkRows, maxBytes: defaultStreamChunkBytes}
		defer chunker.release()

		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		count, err := p.streamMergeChunks(ctx, merge, &streamv1.QueryRequest{Name: "wide-merge"}, chunker)
		if err == nil {
			err = chunker.finish(ctx, nil)
		}
		runtime.ReadMemStats(&after)

		require.NoError(t, err)
		require.Equal(t, numRows, count)
		allocDelta := after.TotalAlloc - before.TotalAlloc
		require.Less(t, allocDelta, uint64(512<<10),
			"wide-schema merge must not eagerly allocate %d x %d column slots (TotalAlloc delta=%d)", defaultStreamChunkRows, numTags, allocDelta)
		require.LessOrEqual(t, lease.peak.Load(), lease.Limit())
		require.Zero(t, lease.Used())

		var got []*streamv1.Element
		for _, frameBytes := range frames {
			batch, decErr := streamframe.Decode(frameBytes)
			require.NoError(t, decErr)
			elems, buildErr := vstream.BuildElementsFromBatch(batch, vstream.ProjectionFromBatchSchema(batch))
			require.NoError(t, buildErr)
			got = append(got, elems...)
		}
		require.Len(t, got, numRows)
		for i, elem := range got {
			gIdx := i % 2
			rIdx := i / 2
			require.Len(t, elem.GetTagFamilies(), 1)
			require.Len(t, elem.GetTagFamilies()[0].GetTags(), numTags)
			for colIdx, tag := range elem.GetTagFamilies()[0].GetTags() {
				require.Equal(t, tagNames[colIdx], tag.GetKey())
				require.Equal(t, fmt.Sprintf("g%d-r%d-c%d", gIdx, rIdx, colIdx), tag.GetValue().GetStr().GetValue())
			}
		}
	})

	t.Run("streamChunker native frame", func(t *testing.T) {
		schema := vstream.BuildStreamBatchSchema([]model.TagProjection{{Family: mergeFamily, Names: tagNames}}, "", "")
		rows := make([]mergeRow, numRows)
		for i := range numRows {
			rows[i] = wideMergeRow(uint64(i+1), int64(i+1), 0, i, tagNames)
		}
		src := newMergeBatch(schema, rows)
		lease := &trackingBudgetLease{limit: 256 << 10}
		ctx := query.WithBudgetLease(context.Background(), lease)
		frames := make([][]byte, 0, numRows)
		sink := sinkFunc(func(_ context.Context, m bus.Message) error {
			raw, ok := m.Data().([]byte)
			require.True(t, ok, "expected native frame bytes, got %T", m.Data())
			frames = append(frames, raw)
			return nil
		})
		chunker := newFrameChunker(sink, defaultStreamChunkRows, defaultStreamChunkBytes)
		defer chunker.release()

		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		err := chunker.add(ctx, src, 0, src.Len)
		if err == nil {
			err = chunker.finish(ctx, nil)
		}
		runtime.ReadMemStats(&after)

		require.NoError(t, err)
		allocDelta := after.TotalAlloc - before.TotalAlloc
		require.Less(t, allocDelta, uint64(512<<10),
			"wide-schema chunker must not eagerly allocate %d x %d column slots (TotalAlloc delta=%d)", defaultStreamChunkRows, numTags, allocDelta)
		require.LessOrEqual(t, lease.peak.Load(), lease.Limit())
		require.Zero(t, lease.Used())

		var got []*streamv1.Element
		for _, frameBytes := range frames {
			batch, decErr := streamframe.Decode(frameBytes)
			require.NoError(t, decErr)
			elems, buildErr := vstream.BuildElementsFromBatch(batch, vstream.ProjectionFromBatchSchema(batch))
			require.NoError(t, buildErr)
			got = append(got, elems...)
		}
		require.Len(t, got, numRows)
		for i, elem := range got {
			require.Len(t, elem.GetTagFamilies(), 1)
			require.Len(t, elem.GetTagFamilies()[0].GetTags(), numTags)
			for colIdx, tag := range elem.GetTagFamilies()[0].GetTags() {
				require.Equal(t, tagNames[colIdx], tag.GetKey())
				require.Equal(t, fmt.Sprintf("g0-r%d-c%d", i, colIdx), tag.GetValue().GetStr().GetValue())
			}
		}
	})
}

type hookBatchIterator struct {
	batch  *vectorized.RecordBatch
	onNext func()
	calls  int
	closed bool
}

func (it *hookBatchIterator) NextBatch(context.Context) (*vectorized.RecordBatch, error) {
	it.calls++
	if it.calls == 1 {
		return it.batch, nil
	}
	if it.onNext != nil {
		it.onNext()
	}
	return nil, nil
}

func (it *hookBatchIterator) Close() error {
	it.closed = true
	return nil
}

type hookBatchScan struct {
	schema *vectorized.BatchSchema
	iter   *hookBatchIterator
	proj   []model.TagProjection
}

func (s *hookBatchScan) ExecuteVectorized(context.Context) ([]*vectorized.RecordBatch, *vectorized.BatchSchema, error) {
	return nil, nil, errors.New("hookBatchScan only supports OpenVectorized")
}

func (s *hookBatchScan) OpenVectorized(context.Context) (executor.BatchIterator, *vectorized.BatchSchema, error) {
	return s.iter, s.schema, nil
}

func (s *hookBatchScan) OpenVectorizedNoDedup(ctx context.Context) (executor.BatchIterator, *vectorized.BatchSchema, error) {
	return s.OpenVectorized(ctx)
}

func (s *hookBatchScan) ProjectionTags() []model.TagProjection { return s.proj }

func (s *hookBatchScan) HiddenOrderTag() string { return "" }

func TestStreamFrameFlushRejectsBeforeEncodeWhenOverlapExhaustsBudget(t *testing.T) {
	t.Run("streamChunker rejects before encode", func(t *testing.T) {
		lease := &trackingBudgetLease{limit: 64 << 10}
		ctx := query.WithBudgetLease(context.Background(), lease)
		batch := chunkTestBatch(0, 2, 1024)
		var encodeCalls int
		var sent int
		sink := sinkFunc(func(context.Context, bus.Message) error {
			sent++
			return nil
		})
		chunker := &streamChunker{
			sink:     sink,
			maxRows:  10,
			maxBytes: 1 << 20,
			encode: func(b *vectorized.RecordBatch) (any, error) {
				encodeCalls++
				return streamframe.Encode(b)
			},
		}
		defer chunker.release()

		require.NoError(t, chunker.add(ctx, batch, 0, batch.Len))
		require.Positive(t, lease.Used(), "pending batch must be charged before flush")

		// Leave too little headroom for the pre-encode overlap reservation.
		headroom := lease.Limit() - lease.Used()
		require.Greater(t, headroom, uint64(64))
		extra := headroom - 64
		require.NoError(t, lease.Charge(extra))

		err := chunker.finish(ctx, nil)
		var failure *common.Error
		require.ErrorAs(t, err, &failure)
		require.Equal(t, modelv1.Status_STATUS_RESOURCE_EXHAUSTED, failure.Status())
		require.Zero(t, encodeCalls, "flush must reject before calling encode")
		require.Zero(t, sent, "sink must receive no messages when pre-encode reservation fails")
		require.Equal(t, extra, lease.Used(), "all chunker charges must be refunded on rejection")
		lease.Refund(extra)
		require.Zero(t, lease.Used())
	})

	t.Run("streamMergeChunks rejects before encode", func(t *testing.T) {
		prev := data.StreamWireModeRaw()
		data.SetStreamWireModeRaw(true)
		t.Cleanup(func() { data.SetStreamWireModeRaw(prev) })

		payload := string(make([]byte, 4<<10))
		schema := vstream.BuildStreamBatchSchema([]model.TagProjection{{Family: mergeFamily, Names: []string{mergeNameTag}}}, "", "")
		batch := newMergeBatch(schema, []mergeRow{mergeNamed(payload, 1, 0, 1)})
		lease := &trackingBudgetLease{limit: 64 << 10}
		ctx := query.WithBudgetLease(context.Background(), lease)

		var extra uint64
		iter := &hookBatchIterator{
			batch: batch,
			onNext: func() {
				// Row 0 is now buffered in acc.pending; consume headroom before flushFrame runs.
				headroom := lease.Limit() - lease.Used()
				require.Greater(t, headroom, uint64(64))
				extra = headroom - 64
				require.NoError(t, lease.Charge(extra))
			},
		}
		scan := &hookBatchScan{
			schema: schema,
			iter:   iter,
			proj:   []model.TagProjection{{Family: mergeFamily, Names: []string{mergeNameTag}}},
		}
		var sent int
		sink := sinkFunc(func(context.Context, bus.Message) error {
			sent++
			return nil
		})
		p := &streamQueryProcessor{
			distributed:  true,
			queryService: &queryService{log: logger.GetLogger("test")},
		}
		merge := &logical_stream.VecMerge{
			Groups:     []logical_stream.VecMergeGroup{{Scan: scan}},
			Limit:      10,
			SortByTime: true,
		}
		chunker := &streamChunker{sink: sink, maxRows: 10, maxBytes: 1 << 20}
		defer chunker.release()

		_, err := p.streamMergeChunks(ctx, merge, &streamv1.QueryRequest{Name: "merge-overlap"}, chunker)
		var failure *common.Error
		require.ErrorAs(t, err, &failure)
		require.Equal(t, modelv1.Status_STATUS_RESOURCE_EXHAUSTED, failure.Status())
		require.Zero(t, sent, "sink must receive no messages when pre-encode reservation fails")
		require.Positive(t, extra)
		require.Equal(t, extra, lease.Used(), "all accumulator and dedup charges must be refunded on rejection")
		lease.Refund(extra)
		require.Zero(t, lease.Used())
	})
}
