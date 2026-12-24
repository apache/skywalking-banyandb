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
	"container/heap"
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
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
	"github.com/apache/skywalking-banyandb/pkg/query/tracelabels"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
	streamframe "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream/frame"
)

const (
	// defaultStreamChunkRows is the default cap of elements in one scan chunk.
	defaultStreamChunkRows = 4096
	// defaultStreamChunkBytes is the default cap of the estimated encoded size of one scan chunk.
	defaultStreamChunkBytes = 4 << 20
	// streamMergeSeenEntryBytes estimates per-entry memory of map[uint64]struct{}
	// (Go Swiss table group slots + control bytes + split slack).
	streamMergeSeenEntryBytes uint64 = 24
	// streamMergeSeenExactLimit keeps dedup charging exact per entry for small queries
	// before switching to slab-amortized charges on large scans.
	streamMergeSeenExactLimit = 256
	// streamMergeSeenChargeStep amortizes lease updates across map growth slabs.
	streamMergeSeenChargeStep uint64 = 4096
	// initialChunkBatchRows caps initial column-slice allocation on chunk batch creation
	// so wide schemas do not eagerly reserve thousands of uncharged rows on row 1.
	initialChunkBatchRows = 64
)

var _ bus.StreamListener = (*streamQueryProcessor)(nil)

// RevStream implements bus.StreamListener. It admits, plans and executes the query as
// Rev does, then sends the result to the sink in chunks as the plan produces its output
// batches, instead of collecting the whole response first.
func (p *streamQueryProcessor) RevStream(ctx context.Context, message bus.Message, sink bus.Sink) (err error) {
	var (
		queryCriteria  *streamv1.QueryRequest
		dedupWindow    *modelv1.StreamDeduplicationWindow
		isPublicStream bool
	)
	switch req := message.Data().(type) {
	case *streamv1.StreamQueryRequest:
		if req.GetQuery() == nil {
			return streamFailure(executor.InvalidQuery(errors.New("query request is nil")))
		}
		queryCriteria = req.GetQuery()
		dedupWindow = req.GetOptions().GetStreamDeduplicationWindow()
		isPublicStream = true
	case *streamv1.QueryRequest:
		queryCriteria = req
	default:
		return errors.New("invalid event data type")
	}
	if dedupWindow != nil && queryCriteria.GetOrderBy().GetIndexRuleName() != "" {
		return streamFailure(executor.InvalidQuery(errors.New("stream_deduplication_window requires timestamp order")))
	}
	budget := p.queryBudget
	if budget == nil {
		budget = protector.QueryBudgetFor(nil)
	}
	admittedCtx, release, admissionErr := budget.AdmitStreamContext(ctx)
	if admissionErr != nil {
		return streamFailure(fmt.Errorf("query admission failed: %w", admissionErr))
	}
	defer release()
	defer func() {
		if r := recover(); r != nil {
			p.log.Error().Interface("err", r).RawJSON("req", logger.Proto(queryCriteria)).Str("stack", string(debug.Stack())).Msg("panic")
			err = fmt.Errorf("stream query panicked: %v", r)
		}
	}()
	if execErr := p.executeStreamQuery(admittedCtx, message.ID(), queryCriteria, dedupWindow, isPublicStream, sink); execErr != nil {
		return streamFailure(execErr)
	}
	return nil
}

func (p *streamQueryProcessor) executeStreamQuery(ctx context.Context, id bus.MessageID, queryCriteria *streamv1.QueryRequest,
	dedupWindow *modelv1.StreamDeduplicationWindow, isPublicStream bool, sink bus.Sink,
) error {
	n := time.Now()
	scopedQuery, plan, err := p.buildStreamPlan(queryCriteria)
	if err != nil {
		if isPublicStream && !p.distributed {
			return executor.InvalidQuery(err)
		}
		return streamFailure(err)
	}
	if isPublicStream && !p.distributed {
		semantics := modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT
		if dedupWindow != nil {
			semantics = modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_STREAM_TIMESTAMP_WINDOW
		}
		if sendErr := sink.Send(ctx, bus.NewMessage(id, &executor.StreamPlan{Semantics: semantics})); sendErr != nil {
			return sendErr
		}
	}
	var tracer *query.Tracer
	var span *query.Span
	if queryCriteria.Trace {
		tracer, ctx = query.NewTracer(ctx, n.Format(time.RFC3339Nano))
		span, ctx = tracer.StartSpan(ctx, "data-%s", p.queryService.nodeID)
		if plan != nil {
			span.Tag(tracelabels.TagPlan, plan.String())
		}
	}
	if plan == nil {
		// No requested group is available on this node. Answer with an empty response,
		// so the liaison can still merge the parts other nodes serve.
		resp := &streamv1.QueryResponse{}
		if tracer != nil {
			span.Tag(tracelabels.TagRespCount, "0")
			span.Stop()
			resp.Trace = tracer.ToProto()
		}
		return sendEmptyStreamResponse(ctx, id, sink, resp)
	}
	defer plan.(executor.StreamCloser).Close()
	execCtx := query.WithIncrementalResults(ctx)
	if isPublicStream && !p.distributed {
		execCtx = query.WithPublicStream(execCtx)
	}
	limits := bus.ChunkLimitsFrom(ctx)
	maxRows, maxBytes := int(limits.MaxRows), limits.MaxBytes
	if maxRows <= 0 {
		maxRows = defaultStreamChunkRows
	}
	if maxBytes == 0 {
		maxBytes = defaultStreamChunkBytes
	}
	chunker := &streamChunker{sink: sink, id: id, maxRows: maxRows, maxBytes: maxBytes, hold: tracer != nil}
	defer chunker.release()
	count, runErr := p.streamPlanChunksWithOptions(execCtx, plan, scopedQuery, dedupWindow, chunker)
	if runErr == nil {
		runErr = chunker.finish(ctx, func(last *streamv1.QueryResponse) {
			if tracer != nil {
				span.Tag(tracelabels.TagRespCount, fmt.Sprintf("%d", count))
				span.Stop()
				last.Trace = tracer.ToProto()
			}
		})
	}
	if runErr != nil {
		p.log.Error().Err(runErr).RawJSON("req", logger.Proto(queryCriteria)).Msg("fail to stream the stream query results")
		if span != nil {
			span.Tag(tracelabels.TagRespCount, fmt.Sprintf("%d", count))
			span.Error(runErr)
			span.Stop()
		}
		return streamFailure(runErr)
	}
	if !queryCriteria.Trace && p.slowQuery > 0 && time.Since(n) > p.slowQuery {
		p.log.Warn().Dur("latency", time.Since(n)).RawJSON("req", logger.Proto(queryCriteria)).Int("resp_count", count).Msg("stream slow query")
	}
	return nil
}

// streamPlanChunks runs the plan and feeds the chunker, returning the number of elements sent.
func (p *streamQueryProcessor) streamPlanChunks(ctx context.Context, plan logical.Plan, queryCriteria *streamv1.QueryRequest,
	chunker *streamChunker,
) (int, error) {
	return p.streamPlanChunksWithOptions(ctx, plan, queryCriteria, nil, chunker)
}

func (p *streamQueryProcessor) streamPlanChunksWithOptions(ctx context.Context, plan logical.Plan, queryCriteria *streamv1.QueryRequest,
	dedupWindow *modelv1.StreamDeduplicationWindow, chunker *streamChunker,
) (int, error) {
	if merge, isMerge := logical_stream.VecMergeExecutable(plan); isMerge {
		return p.streamMergeChunksWithWindow(ctx, merge, queryCriteria, dedupWindow, chunker)
	}
	vecExec := logical_stream.VecExecutable(plan)
	if vecExec == nil {
		reason := logical_stream.VecDeclineReason(plan)
		p.log.Error().Str("plan", plan.String()).Str("reason", reason).
			RawJSON("req", logger.Proto(queryCriteria)).Msg("no vectorized execution path for the query plan")
		return 0, common.NewError("no execution path for stream %s: %s; row execution was removed in 0.12.0 (apache/skywalking#13998)",
			queryCriteria.GetName(), reason)
	}
	var (
		batches executor.BatchIterator
		schema  *vectorized.BatchSchema
		openErr error
	)
	if dedupWindow != nil {
		batches, schema, openErr = vecExec.OpenVectorizedNoDedup(ctx)
	} else {
		batches, schema, openErr = vecExec.OpenVectorized(ctx)
	}
	if openErr != nil {
		return 0, streamFailure(fmt.Errorf("execute the vectorized query plan for stream %s: %w", queryCriteria.GetName(), openErr))
	}
	defer func() {
		_ = batches.Close()
	}()
	criteria, hasFilter := logical_stream.VecTagFilter(plan)
	asFrame := streamVecEmitAsFrame(p.distributed, data.StreamWireModeRaw(), chunker.hold)
	var window *rowWindow
	var windowDedup *logical_stream.StreamWindowDedup
	if asFrame {
		// The liaison applies the global offset and limit, so a frame carries every row.
		chunker.encode = func(batch *vectorized.RecordBatch) (any, error) {
			return streamframe.Encode(batch)
		}
	} else {
		chunker.encode = encodeStreamElements
		if !p.distributed || dedupWindow == nil {
			if offset, limit, ok := logical_stream.VecOffsetLimit(plan); ok {
				window = &rowWindow{skip: int(offset), remaining: int(limit)}
			}
		}
		if !p.distributed && dedupWindow != nil {
			desc := queryCriteria.GetOrderBy().GetSort() == modelv1.Sort_SORT_DESC
			windowDedup = logical_stream.NewStreamWindowDedup(dedupWindow.GetMaxTimestampDistanceNs(), desc)
			defer windowDedup.Close(ctx)
		}
	}
	stage := func(batch *vectorized.RecordBatch) (*vectorized.RecordBatch, error) {
		if hasFilter && !criteria.PreMerged {
			if filterErr := filterStreamBatches(ctx, schema, vecExec.ProjectionTags(), criteria, []*vectorized.RecordBatch{batch}); filterErr != nil {
				return nil, streamFailure(fmt.Errorf("filter the vectorized stream batches for stream %s: %w", queryCriteria.GetName(), filterErr))
			}
		}
		dense, mergeErr := mergeStreamBatches(schema, []*vectorized.RecordBatch{batch}, criteria.HiddenTags, vecExec.HiddenOrderTag())
		if mergeErr != nil {
			return nil, streamFailure(fmt.Errorf("merge the vectorized stream batches for stream %s: %w", queryCriteria.GetName(), mergeErr))
		}
		return dense, nil
	}
	return pumpStreamBatchesWithWindow(ctx, batches, stage, window, windowDedup, chunker)
}

// streamMergeChunks streams a multi-group query without materializing the full
// response. Each group's iterator yields sorted rows, so a k-way merge preserves
// global order, cross-group dedup, and per-group tag schemas in one pass. On the
// distributed raw-wire non-traced path it stays columnar and emits native frames,
// flushing at schema boundaries so schema-evolved groups do not leak null tags.
func (p *streamQueryProcessor) streamMergeChunks(ctx context.Context, merge *logical_stream.VecMerge, queryCriteria *streamv1.QueryRequest,
	chunker *streamChunker,
) (int, error) {
	return p.streamMergeChunksWithWindow(ctx, merge, queryCriteria, nil, chunker)
}

func (p *streamQueryProcessor) streamMergeChunksWithWindow(ctx context.Context, merge *logical_stream.VecMerge, queryCriteria *streamv1.QueryRequest,
	dedupWindow *modelv1.StreamDeduplicationWindow, chunker *streamChunker,
) (int, error) {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return 0, ctxErr
	}
	if merge.Limit == 0 || len(merge.Groups) == 0 {
		return 0, nil
	}
	streamName := queryCriteria.GetName()
	cursors, mergeHeap, openErr := openStreamMergeCursors(ctx, merge, streamName, dedupWindow != nil)
	if openErr != nil {
		return 0, openErr
	}
	defer closeStreamMergeCursors(cursors)

	bypassDedupAndLimit := p.distributed && dedupWindow != nil
	var (
		seen        map[uint64]struct{}
		seenCharged uint64
		windowDedup *logical_stream.StreamWindowDedup
	)
	if !bypassDedupAndLimit {
		if dedupWindow != nil {
			windowDedup = logical_stream.NewStreamWindowDedup(dedupWindow.GetMaxTimestampDistanceNs(), merge.Desc)
			defer windowDedup.Close(ctx)
		} else {
			seen = make(map[uint64]struct{})
			defer func() {
				query.Refund(ctx, seenCharged)
			}()
		}
	}

	acc := &streamMergeAccumulator{
		chunker:    chunker,
		cursors:    cursors,
		streamName: streamName,
		asFrame:    streamVecEmitAsFrame(p.distributed, data.StreamWireModeRaw(), chunker.hold),
	}
	defer acc.release()

	offset := uint64(merge.Offset)
	limit := uint64(merge.Limit)
	var (
		skipped uint64
		emitted uint64
		last    *streamMergeCursor
	)

	for bypassDedupAndLimit || emitted < limit {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return acc.sent, ctxErr
		}
		// Advance the previous winner here rather than right after popping, so a full
		// chunk flushes and limit/cancel exits return without pulling another batch.
		if last != nil {
			ok, advErr := last.advance(ctx, streamName)
			if advErr != nil {
				return acc.sent, advErr
			}
			if ok {
				heap.Push(mergeHeap, last)
			}
			last = nil
		}
		if mergeHeap.Len() == 0 {
			break
		}
		top := heap.Pop(mergeHeap).(*streamMergeCursor)
		last = top

		if !bypassDedupAndLimit {
			id := top.elementID()
			if windowDedup != nil {
				keep, dedupErr := windowDedup.SeenUint64(ctx, id, top.timestamp())
				if dedupErr != nil {
					return acc.sent, streamFailure(fmt.Errorf("query dedup memory exhausted: %w", dedupErr))
				}
				if !keep {
					continue
				}
			} else {
				if _, dup := seen[id]; dup {
					continue
				}
				if seenErr := chargeSeenEntry(ctx, len(seen)+1, &seenCharged); seenErr != nil {
					return acc.sent, streamFailure(fmt.Errorf("query dedup memory exhausted: %w", seenErr))
				}
				seen[id] = struct{}{}
			}
			if skipped < offset {
				skipped++
				continue
			}
		}
		remaining := uint64(max(chunker.maxRows, 1))
		if !bypassDedupAndLimit {
			remaining = limit - emitted
		}
		if addErr := acc.addRow(ctx, top, remaining); addErr != nil {
			return acc.sent, addErr
		}
		emitted++
	}
	if sendErr := acc.flush(ctx); sendErr != nil {
		return acc.sent, sendErr
	}
	return acc.sent, nil
}

// streamMergeAccumulator buffers one in-flight merged chunk (either columnar frame
// rows or materialized proto elements) under explicit query-budget charges.
type streamMergeAccumulator struct {
	chunker         *streamChunker
	pending         *vectorized.RecordBatch
	pendingCharge   *query.HeldCharge
	curCharge       *query.HeldCharge
	streamName      string
	cursors         []*streamMergeCursor
	cur             []*streamv1.Element
	pendingSize     uint64
	pendingCapBytes uint64
	curSize         uint64
	chunkCap        uint64
	pendingCap      int
	sent            int
	asFrame         bool
}

func (a *streamMergeAccumulator) release() {
	if a.pending != nil {
		a.pending.ReleaseOwners()
		a.pending = nil
	}
	a.pendingCap = 0
	a.pendingCapBytes = 0
	a.pendingSize = 0
	a.pendingCharge.Release()
	a.pendingCharge = nil
	a.curCharge.Release()
	a.curCharge = nil
}

func (a *streamMergeAccumulator) addRow(ctx context.Context, top *streamMergeCursor, remaining uint64) error {
	rowEst := estimateProjectedRowBytes(top.batch, top.keptCols, top.row)
	if a.asFrame {
		return a.addFrameRow(ctx, top, rowEst, remaining)
	}
	return a.addProtoRow(ctx, top, rowEst)
}

func (a *streamMergeAccumulator) initFrameBatch(ctx context.Context, schema *vectorized.BatchSchema, rowEst, remaining uint64) error {
	a.chunkCap = effectiveChunkBytes(ctx, a.chunker.maxBytes)
	capLimit := int(min(remaining, uint64(max(a.chunker.maxRows, 1))))
	initCap := initialChunkBatchCap(ctx, schema, capLimit, a.chunkCap)
	capBytes := batchColumnCapBytes(schema, initCap)
	if err := query.Charge(ctx, capBytes); err != nil {
		return streamFailure(fmt.Errorf("query response memory exhausted: %w", err))
	}
	capCharge := query.HoldCharge(ctx, capBytes)
	if err := query.Charge(ctx, rowEst); err != nil {
		capCharge.Release()
		return streamFailure(fmt.Errorf("query response memory exhausted: %w", err))
	}
	a.pendingCharge = capCharge.Join(query.HoldCharge(ctx, rowEst))
	a.pendingCap = initCap
	a.pendingCapBytes = capBytes
	a.pending = vectorized.NewRecordBatch(schema, initCap)
	return nil
}

func (a *streamMergeAccumulator) reserveFrameRow(ctx context.Context, schema *vectorized.BatchSchema, rowEst, remaining uint64, hasLease bool) error {
	for {
		if a.pending != nil && a.pending.Schema != schema {
			if err := a.flushFrame(ctx); err != nil {
				return err
			}
		}
		if a.pending != nil && a.pending.Len > 0 && a.chunkCap > 0 {
			usedBytes := a.pendingSize + rowEst
			if hasLease {
				usedBytes += a.pendingCapBytes
			}
			if usedBytes > a.chunkCap {
				if err := a.flushFrame(ctx); err != nil {
					return err
				}
			}
		}
		if a.pending == nil {
			return a.initFrameBatch(ctx, schema, rowEst, remaining)
		}
		var growth uint64
		nextCap := a.pendingCap
		if a.pending.Len+1 > a.pendingCap {
			nextCap = max(a.pendingCap*2, a.pending.Len+1)
			growth = batchColumnCapBytes(a.pending.Schema, nextCap) - a.pendingCapBytes
			if hasLease && a.chunkCap > 0 && a.pendingCapBytes+growth+a.pendingSize+rowEst > a.chunkCap {
				if err := a.flushFrame(ctx); err != nil {
					return err
				}
				continue
			}
			if err := query.Charge(ctx, growth); err != nil {
				if a.pending.Len > 0 && ctx.Err() == nil {
					if flushErr := a.flushFrame(ctx); flushErr != nil {
						return flushErr
					}
					continue
				}
				return streamFailure(fmt.Errorf("query response memory exhausted: %w", err))
			}
		}
		if err := query.Charge(ctx, rowEst); err != nil {
			query.Refund(ctx, growth)
			if a.pending.Len > 0 && ctx.Err() == nil {
				if flushErr := a.flushFrame(ctx); flushErr != nil {
					return flushErr
				}
				continue
			}
			return streamFailure(fmt.Errorf("query response memory exhausted: %w", err))
		}
		a.pendingCharge = a.pendingCharge.Join(query.HoldCharge(ctx, growth+rowEst))
		if growth > 0 {
			a.pendingCap = nextCap
			a.pendingCapBytes += growth
		}
		return nil
	}
}

func (a *streamMergeAccumulator) addFrameRow(ctx context.Context, top *streamMergeCursor, rowEst, remaining uint64) error {
	_, hasLease := query.BudgetLeaseFromContext(ctx)
	if err := a.reserveFrameRow(ctx, top.outSchema, rowEst, remaining, hasLease); err != nil {
		return err
	}
	for dstIdx, srcIdx := range top.keptCols {
		if err := vectorized.AppendColumnRange(a.pending.Columns[dstIdx], top.batch.Columns[srcIdx], top.row, 1); err != nil {
			return err
		}
	}
	if top.batch.Owners.Len() > 0 && top.pinnedFor != a.pending {
		a.pending.Owners.PinAll(&top.batch.Owners)
		top.pinnedFor = a.pending
	}
	a.pending.Len++
	a.pendingSize += rowEst
	if (a.chunker.maxRows > 0 && a.pending.Len >= a.chunker.maxRows) ||
		(a.chunkCap > 0 && (a.pendingSize >= a.chunkCap || (hasLease && a.pendingCapBytes+a.pendingSize >= a.chunkCap))) {
		return a.flushFrame(ctx)
	}
	return nil
}

func (a *streamMergeAccumulator) addProtoRow(ctx context.Context, top *streamMergeCursor, rowEst uint64) error {
	if len(a.cur) > 0 && a.chunkCap > 0 && a.curSize+rowEst > a.chunkCap {
		if err := a.flushProto(ctx); err != nil {
			return err
		}
	}
	if len(a.cur) == 0 {
		a.chunkCap = effectiveChunkBytes(ctx, a.chunker.maxBytes)
	}
	retryFlush := func() error {
		if flushErr := a.flushProto(ctx); flushErr != nil {
			return flushErr
		}
		a.chunkCap = effectiveChunkBytes(ctx, a.chunker.maxBytes)
		return nil
	}
	if err := chargeWithFlushRetry(ctx, rowEst, len(a.cur) > 0, retryFlush); err != nil {
		return err
	}
	elemCharge := query.HoldCharge(ctx, rowEst)
	element, buildErr := top.materialize()
	if buildErr != nil {
		elemCharge.Release()
		return streamFailure(fmt.Errorf("materialize vectorized stream elements for stream %s: %w", a.streamName, buildErr))
	}
	actual := uint64(proto.Size(element))
	if actual > rowEst {
		extra := actual - rowEst
		if err := chargeWithFlushRetry(ctx, extra, len(a.cur) > 0, retryFlush); err != nil {
			elemCharge.Release()
			return err
		}
		elemCharge = elemCharge.Join(query.HoldCharge(ctx, extra))
	}
	if len(a.cur) > 0 && a.chunkCap > 0 && a.curSize+actual > a.chunkCap {
		if err := a.flushProto(ctx); err != nil {
			elemCharge.Release()
			return err
		}
		a.chunkCap = effectiveChunkBytes(ctx, a.chunker.maxBytes)
	}
	a.cur = append(a.cur, element)
	a.curSize += actual
	a.curCharge = a.curCharge.Join(elemCharge)
	if (a.chunker.maxRows > 0 && len(a.cur) >= a.chunker.maxRows) || (a.chunkCap > 0 && a.curSize >= a.chunkCap) {
		return a.flushProto(ctx)
	}
	return nil
}

func (a *streamMergeAccumulator) flush(ctx context.Context) error {
	if a.asFrame {
		return a.flushFrame(ctx)
	}
	return a.flushProto(ctx)
}

func (a *streamMergeAccumulator) flushFrame(ctx context.Context) error {
	if a.pending == nil || a.pending.Len == 0 {
		return nil
	}
	batchLen := a.pending.Len
	encodeNeed := estimateFrameEncodeBytes(a.pending, a.pendingSize)
	// Reserve headroom strictly before encoding while the buffered batch and encoded frame coexist.
	if err := query.Charge(ctx, encodeNeed); err != nil {
		a.release()
		for _, c := range a.cursors {
			c.pinnedFor = nil
		}
		return streamFailure(fmt.Errorf("query response memory exhausted: %w", err))
	}
	encodeCharge := query.HoldCharge(ctx, encodeNeed)
	frameBytes, encodeErr := streamframe.Encode(a.pending)
	a.pending.ReleaseOwners()
	a.pending = nil
	a.pendingCap = 0
	a.pendingCapBytes = 0
	a.pendingSize = 0
	a.pendingCharge.Release()
	a.pendingCharge = nil
	for _, c := range a.cursors {
		c.pinnedFor = nil
	}
	if encodeErr != nil {
		encodeCharge.Release()
		return streamFailure(fmt.Errorf("encode vectorized stream frame for stream %s: %w", a.streamName, encodeErr))
	}
	if sendErr := a.chunker.send(ctx, frameBytes, encodeCharge); sendErr != nil {
		return sendErr
	}
	a.sent += batchLen
	return nil
}

func (a *streamMergeAccumulator) flushProto(ctx context.Context) error {
	if len(a.cur) == 0 {
		return nil
	}
	batchLen := len(a.cur)
	resp := &streamv1.QueryResponse{Elements: a.cur}
	respCharge := a.curCharge.Move()
	a.cur, a.curSize, a.curCharge = nil, 0, nil
	if sendErr := a.chunker.sendResponse(ctx, resp, respCharge); sendErr != nil {
		return sendErr
	}
	a.sent += batchLen
	return nil
}

func chargeSeenEntry(ctx context.Context, entries int, charged *uint64) error {
	needed := uint64(entries) * streamMergeSeenEntryBytes
	if needed <= *charged {
		return nil
	}
	delta := needed - *charged
	if entries > streamMergeSeenExactLimit {
		delta = ((delta + streamMergeSeenChargeStep - 1) / streamMergeSeenChargeStep) * streamMergeSeenChargeStep
	}
	if err := query.Charge(ctx, delta); err != nil {
		return err
	}
	*charged += delta
	return nil
}

func effectiveChunkBytes(ctx context.Context, maxBytes uint64) uint64 {
	if maxBytes == 0 {
		return 0
	}
	return query.BatchBytes(ctx, maxBytes)
}

func columnSlotBytes(t vectorized.ColumnType) uint64 {
	switch t {
	case vectorized.ColumnTypeInt64, vectorized.ColumnTypeFloat64, vectorized.ColumnTypeTagValue, vectorized.ColumnTypeFieldValue:
		return 8
	case vectorized.ColumnTypeString, vectorized.ColumnTypeDecimal:
		return 16
	case vectorized.ColumnTypeBytes, vectorized.ColumnTypeInt64Array, vectorized.ColumnTypeStrArray:
		return 24
	default:
		return 24
	}
}

func batchColumnCapBytes(schema *vectorized.BatchSchema, capRows int) uint64 {
	if schema == nil {
		return 0
	}
	ncols := uint64(len(schema.Columns))
	perColFixed := ncols * 64
	rows := uint64(max(capRows, 0))
	var perRow uint64
	for _, def := range schema.Columns {
		perRow += columnSlotBytes(def.Type)
	}
	return perColFixed + rows*perRow + ncols*((rows+7)/8)
}

func initialChunkBatchCap(ctx context.Context, schema *vectorized.BatchSchema, maxRows int, chunkCap uint64) int {
	capLimit := min(max(maxRows, 1), initialChunkBatchRows)
	var budget uint64
	hasBudget := false
	if chunkCap > 0 {
		budget = chunkCap / 2
		hasBudget = true
	}
	if lease, ok := query.BudgetLeaseFromContext(ctx); ok {
		var free uint64
		if limit, used := lease.Limit(), lease.Used(); limit > used {
			free = limit - used
		}
		leaseCap := free / 4
		if !hasBudget || leaseCap < budget {
			budget = leaseCap
			hasBudget = true
		}
	}
	if !hasBudget || batchColumnCapBytes(schema, capLimit) <= budget {
		return capLimit
	}
	if batchColumnCapBytes(schema, 1) > budget {
		return 1
	}
	lo, hi := 1, capLimit
	for lo < hi {
		mid := (lo + hi + 1) / 2
		if batchColumnCapBytes(schema, mid) <= budget {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return lo
}

func estimateFrameEncodeBytes(batch *vectorized.RecordBatch, dataBytes uint64) uint64 {
	if batch == nil || batch.Schema == nil {
		return dataBytes
	}
	header := uint64(32)
	bitmapBytes := uint64((batch.Len + 7) / 8)
	for _, def := range batch.Schema.Columns {
		header += 2 + 10 + uint64(len(def.Name)) + 10 + uint64(len(def.TagFamily)) + bitmapBytes
	}
	return header + uint64(batch.Len)*8 + dataBytes
}

func chargeWithFlushRetry(ctx context.Context, bytes uint64, canFlush bool, flush func() error) error {
	err := query.Charge(ctx, bytes)
	if err == nil {
		return nil
	}
	if canFlush && ctx.Err() == nil {
		if flushErr := flush(); flushErr != nil {
			return flushErr
		}
		if err = query.Charge(ctx, bytes); err == nil {
			return nil
		}
	}
	return streamFailure(fmt.Errorf("query response memory exhausted: %w", err))
}

func openStreamMergeCursors(ctx context.Context, merge *logical_stream.VecMerge, streamName string, noDedup bool) ([]*streamMergeCursor, *streamMergeHeap, error) {
	cursors := make([]*streamMergeCursor, 0, len(merge.Groups))
	succeeded := false
	defer func() {
		if !succeeded {
			closeStreamMergeCursors(cursors)
		}
	}()
	requireOrderKey := !merge.SortByTime
	mergeHeap := &streamMergeHeap{
		cursors:     make([]*streamMergeCursor, 0, len(merge.Groups)),
		useOrderKey: requireOrderKey,
		desc:        merge.Desc,
	}
	var canonicalSchemas []*vectorized.BatchSchema
	for groupIdx, group := range merge.Groups {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, nil, ctxErr
		}
		var (
			it      executor.BatchIterator
			schema  *vectorized.BatchSchema
			openErr error
		)
		if noDedup {
			it, schema, openErr = group.Scan.OpenVectorizedNoDedup(ctx)
		} else {
			it, schema, openErr = group.Scan.OpenVectorized(ctx)
		}
		if openErr != nil {
			return nil, nil, streamFailure(fmt.Errorf("execute the vectorized query plan for stream %s: %w", streamName, openErr))
		}
		if schema == nil || it == nil {
			if it != nil {
				_ = it.Close()
			}
			continue
		}
		// Keep each group's own projected schema so schema-evolved groups emit only the
		// tags they define, avoiding cross-group alignment copies and null-tag stripping.
		// Intern equal schemas so groups with identical projections share one frame chunk.
		keptCols, outSchema := projectStreamFrameSchema(schema, group.Criteria.HiddenTags, group.Scan.HiddenOrderTag())
		outSchema = internBatchSchema(outSchema, &canonicalSchemas)
		c := &streamMergeCursor{
			group:           group,
			keptCols:        keptCols,
			outSchema:       outSchema,
			projection:      vstream.ProjectionFromBatchSchema(&vectorized.RecordBatch{Schema: outSchema}),
			iter:            it,
			groupIdx:        groupIdx,
			requireOrderKey: requireOrderKey,
		}
		cursors = append(cursors, c)
		ok, advErr := c.advance(ctx, streamName)
		if advErr != nil {
			return nil, nil, advErr
		}
		if ok {
			mergeHeap.cursors = append(mergeHeap.cursors, c)
		}
	}
	heap.Init(mergeHeap)
	succeeded = true
	return cursors, mergeHeap, nil
}

func internBatchSchema(schema *vectorized.BatchSchema, known *[]*vectorized.BatchSchema) *vectorized.BatchSchema {
	for _, existing := range *known {
		if batchSchemasEqual(existing, schema) {
			return existing
		}
	}
	*known = append(*known, schema)
	return schema
}

func batchSchemasEqual(a, b *vectorized.BatchSchema) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil || len(a.Columns) != len(b.Columns) {
		return false
	}
	for i := range a.Columns {
		if a.Columns[i] != b.Columns[i] {
			return false
		}
	}
	return true
}

func closeStreamMergeCursors(cursors []*streamMergeCursor) {
	for _, c := range cursors {
		c.close()
	}
}

type streamMergeCursor struct {
	group           logical_stream.VecMergeGroup
	iter            executor.BatchIterator
	batch           *vectorized.RecordBatch
	outSchema       *vectorized.BatchSchema
	pinnedFor       *vectorized.RecordBatch
	keptCols        []int
	projection      []model.TagProjection
	groupIdx        int
	active          int
	row             int
	tsIdx           int
	elemIdx         int
	orderIdx        int
	requireOrderKey bool
}

func (c *streamMergeCursor) close() {
	if c.batch != nil {
		c.batch.ReleaseOwners()
		c.batch = nil
	}
	c.pinnedFor = nil
	if c.iter != nil {
		_ = c.iter.Close()
		c.iter = nil
	}
}

func (c *streamMergeCursor) advance(ctx context.Context, streamName string) (bool, error) {
	if c.batch != nil && c.active+1 < c.batch.ActiveLen() {
		c.active++
		c.row = c.active
		if c.batch.Selection != nil {
			c.row = int(c.batch.Selection[c.active])
		}
		return true, nil
	}
	if c.batch != nil {
		c.batch.ReleaseOwners()
		c.batch = nil
	}
	c.pinnedFor = nil
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return false, ctxErr
		}
		batch, nextErr := c.iter.NextBatch(ctx)
		if nextErr != nil {
			return false, streamFailure(fmt.Errorf("execute the vectorized query plan for stream %s: %w", streamName, nextErr))
		}
		if batch == nil {
			// Release this group's iterator and memory lease as soon as it finishes,
			// rather than pinning them until the slowest group completes.
			c.close()
			return false, nil
		}
		if batch.ActiveLen() == 0 {
			batch.ReleaseOwners()
			continue
		}
		if c.group.HasFilter && !c.group.Criteria.PreMerged {
			if filterErr := filterStreamBatches(ctx, batch.Schema, c.group.Scan.ProjectionTags(), c.group.Criteria, []*vectorized.RecordBatch{batch}); filterErr != nil {
				batch.ReleaseOwners()
				return false, streamFailure(fmt.Errorf("filter the vectorized stream batches for stream %s: %w", streamName, filterErr))
			}
			if batch.ActiveLen() == 0 {
				batch.ReleaseOwners()
				continue
			}
		}
		tsIdx, elemIdx, orderIdx := batch.Schema.TimestampIndex(), batch.Schema.ElementIDIndex(), batch.Schema.OrderKeyIndex()
		if tsIdx < 0 || elemIdx < 0 {
			batch.ReleaseOwners()
			return false, fmt.Errorf("merge the vectorized stream batches for stream %s: batch schema missing timestamp or elementID column", streamName)
		}
		if c.requireOrderKey && orderIdx < 0 {
			batch.ReleaseOwners()
			return false, fmt.Errorf("merge the vectorized stream batches for stream %s: index-ordered stream batch lacks an order key column", streamName)
		}
		c.batch = batch
		c.tsIdx = tsIdx
		c.elemIdx = elemIdx
		c.orderIdx = orderIdx
		c.active = 0
		c.row = 0
		if batch.Selection != nil {
			c.row = int(batch.Selection[0])
		}
		return true, nil
	}
}

func (c *streamMergeCursor) elementID() uint64 {
	raw := c.batch.Columns[c.elemIdx].(*vectorized.TypedColumn[int64]).Data()[c.row]
	return vstream.ColumnToElementID(raw)
}

func (c *streamMergeCursor) timestamp() int64 {
	return c.batch.Columns[c.tsIdx].(*vectorized.TypedColumn[int64]).Data()[c.row]
}

func (c *streamMergeCursor) materialize() (*streamv1.Element, error) {
	element, err := vstream.BuildElementFromBatchRow(c.batch, c.projection, c.row)
	if err != nil {
		return nil, err
	}
	if c.batch.Owners.Len() != 0 {
		element = detachStreamElement(element)
	}
	return element, nil
}

// detachStreamElement copies borrowed tag strings before the cursor advances and
// releases the batch's owners while emitted elements still live in the chunker or sink.
func detachStreamElement(element *streamv1.Element) *streamv1.Element {
	cloned := proto.CloneOf(element)
	for _, family := range cloned.GetTagFamilies() {
		for _, tag := range family.GetTags() {
			if str := tag.GetValue().GetStr(); str != nil {
				str.Value = strings.Clone(str.Value)
			}
			if arr := tag.GetValue().GetStrArray(); arr != nil {
				for i, str := range arr.Value {
					arr.Value[i] = strings.Clone(str)
				}
			}
		}
	}
	return cloned
}

type streamMergeHeap struct {
	cursors     []*streamMergeCursor
	useOrderKey bool
	desc        bool
}

func (h *streamMergeHeap) Len() int { return len(h.cursors) }

func (h *streamMergeHeap) Less(i, j int) bool {
	a, b := h.cursors[i], h.cursors[j]
	cmp := compareMergeCursors(a, b, h.useOrderKey)
	if cmp == 0 {
		// Break equal-key ties by group order in both directions to match SortedMerge's
		// arrival-order stability on the unary path.
		return a.groupIdx < b.groupIdx
	}
	if h.desc {
		return cmp > 0
	}
	return cmp < 0
}

func (h *streamMergeHeap) Swap(i, j int) {
	h.cursors[i], h.cursors[j] = h.cursors[j], h.cursors[i]
}

func (h *streamMergeHeap) Push(x any) {
	h.cursors = append(h.cursors, x.(*streamMergeCursor))
}

func (h *streamMergeHeap) Pop() any {
	n := len(h.cursors) - 1
	item := h.cursors[n]
	h.cursors[n] = nil
	h.cursors = h.cursors[:n]
	return item
}

func compareMergeCursors(a, b *streamMergeCursor, useOrderKey bool) int {
	if useOrderKey {
		ak := a.batch.Columns[a.orderIdx].(*vectorized.TypedColumn[[]byte]).Data()[a.row]
		bk := b.batch.Columns[b.orderIdx].(*vectorized.TypedColumn[[]byte]).Data()[b.row]
		return bytes.Compare(ak, bk)
	}
	at := a.batch.Columns[a.tsIdx].(*vectorized.TypedColumn[int64]).Data()[a.row]
	bt := b.batch.Columns[b.tsIdx].(*vectorized.TypedColumn[int64]).Data()[b.row]
	switch {
	case at < bt:
		return -1
	case at > bt:
		return 1
	default:
		return 0
	}
}

// sendEmptyStreamResponse answers a query whose requested groups are all unavailable on
// this node with an empty response, so the liaison can still merge the parts the other
// nodes serve.
func sendEmptyStreamResponse(ctx context.Context, id bus.MessageID, sink bus.Sink, resp *streamv1.QueryResponse) error {
	charged, err := query.ChargeResponseSize(ctx, resp)
	if err != nil {
		return streamFailure(fmt.Errorf("query response memory exhausted: %w", err))
	}
	charge := query.HoldCharge(ctx, charged)
	defer charge.Release()
	return sink.Send(ctx, bus.NewMessage(id, resp).WithCharge(charge))
}

// streamFailure returns the error a stream scan ends with. A query that ran out of memory
// carries STATUS_RESOURCE_EXHAUSTED so the liaison can report it as such; every other error
// is returned as it is, so its identity (such as context cancellation) is kept.
func streamFailure(err error) error {
	if failure := protector.QueryFailure(err, "%v", err); failure.Status() == modelv1.Status_STATUS_RESOURCE_EXHAUSTED {
		return failure
	}
	return err
}

// rowWindow is the offset:offset+limit window over the rows of a response.
type rowWindow struct {
	skip      int
	remaining int
}

// take returns the part [lo, hi) of the next n rows that falls inside the window.
func (w *rowWindow) take(n int) (lo, hi int) {
	lo = min(w.skip, n)
	w.skip -= lo
	hi = lo + min(w.remaining, n-lo)
	w.remaining -= hi - lo
	return lo, hi
}

func (w *rowWindow) exhausted() bool { return w != nil && w.remaining <= 0 }

// pumpStreamBatches pulls the output batches, stages each into a dense batch and feeds the
// chunker until the plan ends, the window is full, the context is canceled or an error
// occurs. It returns the number of rows handed to the chunker.
func pumpStreamBatches(ctx context.Context, batches executor.BatchIterator,
	stage func(*vectorized.RecordBatch) (*vectorized.RecordBatch, error), window *rowWindow, chunker *streamChunker,
) (int, error) {
	return pumpStreamBatchesWithWindow(ctx, batches, stage, window, nil, chunker)
}

func pumpStreamBatchesWithWindow(ctx context.Context, batches executor.BatchIterator,
	stage func(*vectorized.RecordBatch) (*vectorized.RecordBatch, error),
	window *rowWindow, windowDedup *logical_stream.StreamWindowDedup, chunker *streamChunker,
) (int, error) {
	count := 0
	for !window.exhausted() {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return count, ctxErr
		}
		batch, nextErr := batches.NextBatch(ctx)
		if nextErr != nil {
			return count, nextErr
		}
		if batch == nil {
			return count, nil
		}
		dense, stageErr := stage(batch)
		if dense != batch {
			batch.ReleaseOwners()
		}
		if stageErr != nil {
			if dense != nil && dense != batch {
				dense.ReleaseOwners()
			}
			return count, stageErr
		}
		if dense == nil || dense.Len == 0 {
			if dense != nil {
				dense.ReleaseOwners()
			}
			continue
		}
		if windowDedup != nil {
			added, dedupErr := pumpWindowDedupBatch(ctx, dense, window, windowDedup, chunker)
			dense.ReleaseOwners()
			if dedupErr != nil {
				return count, dedupErr
			}
			count += added
			continue
		}
		lo, hi := 0, dense.Len
		if window != nil {
			lo, hi = window.take(dense.Len)
		}
		if hi <= lo {
			dense.ReleaseOwners()
			continue
		}
		addErr := chunker.add(ctx, dense, lo, hi)
		dense.ReleaseOwners()
		if addErr != nil {
			return count, addErr
		}
		count += hi - lo
	}
	return count, nil
}

func pumpWindowDedupBatch(ctx context.Context, dense *vectorized.RecordBatch,
	window *rowWindow, windowDedup *logical_stream.StreamWindowDedup, chunker *streamChunker,
) (int, error) {
	tsIdx := dense.Schema.TimestampIndex()
	elemIdx := dense.Schema.ElementIDIndex()
	if tsIdx < 0 || elemIdx < 0 {
		return 0, fmt.Errorf("stream batch lacks timestamp or element ID column")
	}
	tsCol := dense.Columns[tsIdx].(*vectorized.TypedColumn[int64]).Data()
	eidCol := dense.Columns[elemIdx].(*vectorized.TypedColumn[int64]).Data()
	added := 0
	runStart := -1
	flushRun := func(runEnd int) error {
		if runStart < 0 || runEnd <= runStart {
			runStart = -1
			return nil
		}
		if err := chunker.add(ctx, dense, runStart, runEnd); err != nil {
			runStart = -1
			return err
		}
		added += runEnd - runStart
		runStart = -1
		return nil
	}
	for row := 0; row < dense.Len; row++ {
		if window.exhausted() {
			break
		}
		keep, err := windowDedup.SeenUint64(ctx, vstream.ColumnToElementID(eidCol[row]), tsCol[row])
		if err != nil {
			return added, streamFailure(fmt.Errorf("query dedup memory exhausted: %w", err))
		}
		if !keep {
			if err = flushRun(row); err != nil {
				return added, err
			}
			continue
		}
		if window != nil {
			if window.skip > 0 {
				window.skip--
				if err = flushRun(row); err != nil {
					return added, err
				}
				continue
			}
			if window.remaining <= 0 {
				break
			}
			window.remaining--
		}
		if runStart < 0 {
			runStart = row
		}
		if window.exhausted() {
			if err = flushRun(row + 1); err != nil {
				return added, err
			}
			return added, nil
		}
	}
	if err := flushRun(dense.Len); err != nil {
		return added, err
	}
	return added, nil
}

func encodeStreamElements(batch *vectorized.RecordBatch) (any, error) {
	elements, err := vstream.BuildElementsFromBatch(batch, vstream.ProjectionFromBatchSchema(batch))
	if err != nil {
		return nil, fmt.Errorf("materialize vectorized stream elements: %w", err)
	}
	return &streamv1.QueryResponse{Elements: elements}, nil
}

// streamChunker groups dense batches into chunks bounded by a row count and an estimated
// encoded size. A row that alone exceeds the byte cap goes in its own chunk.
type streamChunker struct {
	sink bus.Sink
	// encode turns a full chunk into the payload to send.
	encode func(batch *vectorized.RecordBatch) (any, error)
	// held is the chunk kept back when hold is set, so the last chunk can carry the query trace.
	held            *streamv1.QueryResponse
	heldCharge      *query.HeldCharge
	pending         *vectorized.RecordBatch
	pendingCharge   *query.HeldCharge
	maxBytes        uint64
	chunkCap        uint64
	size            uint64
	pendingCapBytes uint64
	id              bus.MessageID
	maxRows         int
	pendingCap      int
	hold            bool
}

func (c *streamChunker) releasePending() {
	if c.pending != nil {
		c.pending.ReleaseOwners()
		c.pending = nil
	}
	c.pendingCap = 0
	c.pendingCapBytes = 0
	c.size = 0
	c.pendingCharge.Release()
	c.pendingCharge = nil
}

// release refunds every charge still held by the chunker and releases any pinned batch owners.
func (c *streamChunker) release() {
	c.releasePending()
	c.heldCharge.Release()
	c.heldCharge = nil
	c.held = nil
}

func (c *streamChunker) ensurePendingBatch(ctx context.Context, schema *vectorized.BatchSchema, remaining int) error {
	if c.pending != nil {
		return nil
	}
	c.chunkCap = effectiveChunkBytes(ctx, c.maxBytes)
	initCap := initialChunkBatchCap(ctx, schema, min(c.maxRows, remaining), c.chunkCap)
	capBytes := batchColumnCapBytes(schema, initCap)
	if err := query.Charge(ctx, capBytes); err != nil {
		return streamFailure(fmt.Errorf("query response memory exhausted: %w", err))
	}
	c.pendingCharge = query.HoldCharge(ctx, capBytes)
	c.pendingCap = initCap
	c.pendingCapBytes = capBytes
	c.pending = vectorized.NewRecordBatch(schema, initCap)
	return nil
}

func (c *streamChunker) reserveSingleRow(ctx context.Context, dense *vectorized.RecordBatch, row int) (uint64, int, uint64, error) {
	est := estimateRowBytes(dense, row)
	growth := uint64(0)
	nextCap := c.pendingCap
	if c.pending.Len+1 > c.pendingCap {
		nextCap = max(c.pendingCap*2, c.pending.Len+1)
		growth = batchColumnCapBytes(dense.Schema, nextCap) - c.pendingCapBytes
		if err := query.Charge(ctx, growth); err != nil {
			c.releasePending()
			return 0, 0, 0, streamFailure(fmt.Errorf("query response memory exhausted: %w", err))
		}
	}
	if err := query.Charge(ctx, est); err != nil {
		query.Refund(ctx, growth)
		c.releasePending()
		return 0, 0, 0, streamFailure(fmt.Errorf("query response memory exhausted: %w", err))
	}
	return est, nextCap, growth, nil
}

// reserveSlice reserves column growth and row bytes for dense[lo:end]. It returns
// flushed=true when the existing pending chunk was flushed so the caller retries.
func (c *streamChunker) reserveSlice(
	ctx context.Context, dense *vectorized.RecordBatch, lo, end int, est uint64, hasLease bool,
) (newEnd int, newEst uint64, flushed bool, err error) {
	moved := end - lo
	var growth uint64
	nextCap := c.pendingCap
	if c.pending.Len+moved > c.pendingCap {
		nextCap = max(c.pendingCap*2, c.pending.Len+moved)
		growth = batchColumnCapBytes(dense.Schema, nextCap) - c.pendingCapBytes
		if c.pending.Len > 0 && hasLease && c.chunkCap > 0 && c.pendingCapBytes+growth+c.size+est > c.chunkCap {
			return lo, 0, true, c.flush(ctx)
		}
		if chargeErr := query.Charge(ctx, growth); chargeErr != nil {
			if c.pending.Len > 0 && ctx.Err() == nil {
				return lo, 0, true, c.flush(ctx)
			}
			if moved > 1 {
				// Shrink to a single row when a multi-row growth outruns a tightened lease.
				singleEst, singleCap, singleGrowth, singleErr := c.reserveSingleRow(ctx, dense, lo)
				if singleErr != nil {
					return lo, 0, false, singleErr
				}
				c.pendingCharge = c.pendingCharge.Join(query.HoldCharge(ctx, singleGrowth+singleEst))
				if singleGrowth > 0 {
					c.pendingCap = singleCap
					c.pendingCapBytes += singleGrowth
				}
				return lo + 1, singleEst, false, nil
			}
			c.releasePending()
			return lo, 0, false, streamFailure(fmt.Errorf("query response memory exhausted: %w", chargeErr))
		}
	}
	if chargeErr := query.Charge(ctx, est); chargeErr != nil {
		query.Refund(ctx, growth)
		if c.pending.Len > 0 && ctx.Err() == nil {
			return lo, 0, true, c.flush(ctx)
		}
		if moved > 1 {
			singleEst, singleCap, singleGrowth, singleErr := c.reserveSingleRow(ctx, dense, lo)
			if singleErr != nil {
				return lo, 0, false, singleErr
			}
			c.pendingCharge = c.pendingCharge.Join(query.HoldCharge(ctx, singleGrowth+singleEst))
			if singleGrowth > 0 {
				c.pendingCap = singleCap
				c.pendingCapBytes += singleGrowth
			}
			return lo + 1, singleEst, false, nil
		}
		c.releasePending()
		return lo, 0, false, streamFailure(fmt.Errorf("query response memory exhausted: %w", chargeErr))
	}
	c.pendingCharge = c.pendingCharge.Join(query.HoldCharge(ctx, growth+est))
	if growth > 0 {
		c.pendingCap = nextCap
		c.pendingCapBytes += growth
	}
	return end, est, false, nil
}

// add appends rows [lo, hi) of the dense batch, sending a chunk whenever one fills up.
func (c *streamChunker) add(ctx context.Context, dense *vectorized.RecordBatch, lo, hi int) error {
	_, hasLease := query.BudgetLeaseFromContext(ctx)
	for lo < hi {
		if err := c.ensurePendingBatch(ctx, dense.Schema, hi-lo); err != nil {
			return err
		}
		end, est := lo, uint64(0)
		for end < hi && c.pending.Len+(end-lo) < c.maxRows {
			rowEst := estimateRowBytes(dense, end)
			usedBytes := c.size + est + rowEst
			if hasLease {
				usedBytes += c.pendingCapBytes
			}
			if c.pending.Len+(end-lo) > 0 && c.chunkCap > 0 && usedBytes > c.chunkCap {
				break
			}
			est += rowEst
			end++
		}
		if end == lo {
			if flushErr := c.flush(ctx); flushErr != nil {
				return flushErr
			}
			continue
		}
		var flushed bool
		var reserveErr error
		end, est, flushed, reserveErr = c.reserveSlice(ctx, dense, lo, end, est, hasLease)
		if reserveErr != nil {
			return reserveErr
		}
		if flushed {
			continue
		}
		moved := end - lo
		for colIdx := range dense.Columns {
			if appendErr := vectorized.AppendColumnRange(c.pending.Columns[colIdx], dense.Columns[colIdx], lo, moved); appendErr != nil {
				return appendErr
			}
		}
		if dense.Owners.Len() > 0 {
			c.pending.Owners.PinAll(&dense.Owners)
		}
		c.pending.Len += moved
		c.size += est
		lo = end
		if c.pending.Len >= c.maxRows ||
			(c.chunkCap > 0 && (c.size >= c.chunkCap || (hasLease && c.pendingCapBytes+c.size >= c.chunkCap))) {
			if flushErr := c.flush(ctx); flushErr != nil {
				return flushErr
			}
		}
	}
	return nil
}

func (c *streamChunker) flush(ctx context.Context) error {
	if c.pending == nil || c.pending.Len == 0 {
		return nil
	}
	encodeNeed := estimateFrameEncodeBytes(c.pending, c.size)
	// Reserve headroom strictly before encoding while the buffered batch and encoded payload coexist.
	if err := query.Charge(ctx, encodeNeed); err != nil {
		c.releasePending()
		return streamFailure(fmt.Errorf("query response memory exhausted: %w", err))
	}
	encodeCharge := query.HoldCharge(ctx, encodeNeed)
	payload, err := c.encode(c.pending)
	c.releasePending()
	if err != nil {
		encodeCharge.Release()
		return err
	}
	if !c.hold {
		return c.send(ctx, payload, encodeCharge)
	}
	resp, ok := payload.(*streamv1.QueryResponse)
	if !ok {
		encodeCharge.Release()
		return fmt.Errorf("a traced stream chunk must be a query response, got %T", payload)
	}
	respSize := uint64(proto.Size(resp))
	if drawErr := encodeCharge.Draw(ctx, respSize); drawErr != nil {
		encodeCharge.Release()
		return streamFailure(fmt.Errorf("query response memory exhausted: %w", drawErr))
	}
	encodeCharge.Release()
	return c.sendResponse(ctx, resp, query.HoldCharge(ctx, respSize))
}

// finish sends the remaining rows. When the chunker holds the last chunk back, attach
// receives it before it is sent, and an empty chunk is made if nothing was produced.
func (c *streamChunker) finish(ctx context.Context, attach func(last *streamv1.QueryResponse)) error {
	if err := c.flush(ctx); err != nil {
		return err
	}
	if !c.hold {
		return nil
	}
	if c.held == nil {
		c.held = &streamv1.QueryResponse{}
	}
	last, lastCharge := c.held, c.heldCharge
	c.held, c.heldCharge = nil, nil
	attach(last)
	return c.send(ctx, last, lastCharge)
}

// sendResponse sends a ready proto chunk, holding it back with its charge while the trace is pending.
func (c *streamChunker) sendResponse(ctx context.Context, resp *streamv1.QueryResponse, respCharge *query.HeldCharge) error {
	if !c.hold {
		return c.send(ctx, resp, respCharge)
	}
	prev, prevCharge := c.held, c.heldCharge
	c.held, c.heldCharge = resp, respCharge
	if prev == nil {
		return nil
	}
	return c.send(ctx, prev, prevCharge)
}

func (c *streamChunker) send(ctx context.Context, payload any, held *query.HeldCharge) error {
	defer held.Release()
	if err := ctx.Err(); err != nil {
		return err
	}
	var charge *query.HeldCharge
	switch msg := payload.(type) {
	case []byte:
		size := uint64(len(msg))
		if err := held.Draw(ctx, size); err != nil {
			return streamFailure(fmt.Errorf("query response memory exhausted: %w", err))
		}
		held.Release()
		charge = query.HoldCharge(ctx, size)
	case proto.Message:
		// Account for the protobuf struct and its wire copy by drawing from the live
		// buffer charge so live bytes are not double-counted, then refund per chunk
		// once the sink finishes (or transfer ownership if the sink keeps it).
		const encodingCopies = 2
		size := uint64(proto.Size(msg)) * encodingCopies
		if err := held.Draw(ctx, size); err != nil {
			return streamFailure(fmt.Errorf("query response memory exhausted: %w", err))
		}
		held.Release()
		charge = query.HoldCharge(ctx, size)
	default:
		charged, err := query.ChargeResponseSize(ctx, payload)
		if err != nil {
			return streamFailure(fmt.Errorf("query response memory exhausted: %w", err))
		}
		held.Release()
		charge = query.HoldCharge(ctx, charged)
	}
	defer charge.Release()
	return c.sink.Send(ctx, bus.NewMessage(c.id, payload).WithCharge(charge))
}

// estimateRowBytes estimates the encoded size of one row of a dense batch.
func estimateRowBytes(batch *vectorized.RecordBatch, row int) uint64 {
	return estimateProjectedRowBytes(batch, nil, row)
}

// estimateProjectedRowBytes estimates the encoded size of one row across keptCols
// (or all columns when keptCols is nil).
func estimateProjectedRowBytes(batch *vectorized.RecordBatch, keptCols []int, row int) uint64 {
	var size uint64
	if keptCols == nil {
		for _, column := range batch.Columns {
			size += estimateColumnCellBytes(column, row)
		}
		return size
	}
	for _, colIdx := range keptCols {
		size += estimateColumnCellBytes(batch.Columns[colIdx], row)
	}
	return size
}

func estimateColumnCellBytes(column vectorized.Column, row int) uint64 {
	if column.IsNull(row) {
		return 1
	}
	switch typed := column.(type) {
	case *vectorized.TypedColumn[int64], *vectorized.TypedColumn[float64]:
		return 9
	case *vectorized.TypedColumn[string]:
		return 5 + uint64(len(typed.Data()[row]))
	case *vectorized.TypedColumn[[]byte]:
		return 5 + uint64(len(typed.Data()[row]))
	case *vectorized.TypedColumn[*modelv1.TagValue]:
		if value := typed.Data()[row]; value != nil {
			return 5 + uint64(proto.Size(value))
		}
		return 5
	default:
		return 17
	}
}
