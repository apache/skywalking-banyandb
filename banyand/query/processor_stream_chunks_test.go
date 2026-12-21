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
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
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
	openErr error
	schema  *vectorized.BatchSchema
	iter    *mergeStreamIter
	hidden  string
	proj    []model.TagProjection
	opened  bool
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
		var gotElements []*streamv1.Element
		sink := sinkFunc(func(_ context.Context, m bus.Message) error {
			gotElements = append(gotElements, m.Data().(*streamv1.QueryResponse).Elements...)
			return nil
		})
		chunker := &streamChunker{sink: sink, maxRows: 1, maxBytes: 1 << 20}
		count, err := p.streamPlanChunks(context.Background(), streamPlan, req, chunker)
		require.NoError(t, err)
		require.NoError(t, chunker.finish(context.Background(), nil))
		require.Equal(t, len(want), count)
		require.Equal(t, want, oracleProtoServices(t, gotElements))
	})
}
