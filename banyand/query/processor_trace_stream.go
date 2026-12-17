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
	"runtime/debug"
	"time"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/iter"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	logical_trace "github.com/apache/skywalking-banyandb/pkg/query/logical/trace"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

const (
	// defaultTraceChunkRows is the default cap of traces in one scan chunk.
	defaultTraceChunkRows = 256
	// defaultTraceChunkBytes is the default cap of the estimated encoded size of one scan chunk.
	defaultTraceChunkBytes = 4 << 20
)

var _ bus.StreamListener = (*traceQueryProcessor)(nil)

// RevStream implements bus.StreamListener. It admits, plans and executes the query as
// Rev does, then sends the traces to the sink in chunks as the iterator produces them.
func (p *traceQueryProcessor) RevStream(ctx context.Context, message bus.Message, sink bus.Sink) (err error) {
	queryCriteria, ok := message.Data().(*tracev1.QueryRequest)
	if !ok {
		return errors.New("invalid event data type")
	}
	budget := p.queryBudget
	if budget == nil {
		budget = protector.QueryBudgetFor(nil)
	}
	admittedCtx, release, admissionErr := budget.AdmitRequestContext(ctx, queryCriteria.GetLimit(), queryCriteria.GetOffset(), 20)
	if admissionErr != nil {
		return streamFailure(fmt.Errorf("query admission failed: %w", admissionErr))
	}
	defer release()
	defer func() {
		if r := recover(); r != nil {
			p.log.Error().Interface("err", r).RawJSON("req", logger.Proto(queryCriteria)).Str("stack", string(debug.Stack())).Msg("panic")
			err = fmt.Errorf("trace query panicked: %v", r)
		}
	}()
	// The scan may take as long as it advances. The time it waits for the requester to take a chunk does not count.
	scanCtx, clock := query.WithScanClock(admittedCtx)
	if execErr := p.executeQueryStream(scanCtx, message.ID(), queryCriteria, pausingSink{Sink: sink, clock: clock}); execErr != nil {
		if clock.Expired() && admittedCtx.Err() == nil {
			execErr = fmt.Errorf("trace scan timed out: %w: %w", context.DeadlineExceeded, execErr)
		}
		return streamFailure(execErr)
	}
	return nil
}

// pausingSink stops the scan clock while a chunk waits to be taken.
type pausingSink struct {
	bus.Sink
	clock *query.ScanClock
}

func (s pausingSink) Send(ctx context.Context, chunk bus.Message) error {
	s.clock.Pause()
	defer s.clock.Resume()
	return s.Sink.Send(ctx, chunk)
}

func (p *traceQueryProcessor) executeQueryStream(ctx context.Context, id bus.MessageID, queryCriteria *tracev1.QueryRequest, sink bus.Sink) error {
	n := time.Now()
	execPlan, setupErr := p.setupTraceExecutionPlan(queryCriteria)
	if setupErr != nil {
		return executor.InvalidQuery(setupErr)
	}
	traceExecContexts := make([]executor.TraceExecutionContext, len(execPlan.executionContexts))
	for i, ec := range execPlan.executionContexts {
		traceExecContexts[i] = ec
	}
	plan, err := logical_trace.Analyze(queryCriteria, execPlan.metadata, execPlan.schemas, traceExecContexts,
		execPlan.traceIDTagNames, execPlan.spanIDTagNames, execPlan.timestampTagNames)
	if err != nil {
		return executor.InvalidQuery(fmt.Errorf("fail to analyze the query request for trace %s: %w", queryCriteria.GetName(), err))
	}
	if !p.distributed {
		// In a standalone process the requester is the public API, which learns the plan first as it does from the
		// distributed query. All the data is here, so the results are those of the unary query.
		streamPlan := &executor.StreamPlan{Semantics: modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT}
		if err = sink.Send(ctx, bus.NewMessage(id, streamPlan)); err != nil {
			return err
		}
	}
	ctx, traceMonitor := p.setupTraceMonitor(ctx, queryCriteria, plan, n)
	te := plan.(executor.TraceExecutable)
	defer te.Close()
	// The chunker holds no more than a chunk of results.
	executeCtx := query.WithIncrementalResults(ctx)
	if !p.distributed {
		executeCtx = query.WithPublicStream(executeCtx)
	}
	resultIterator, err := te.Execute(executeCtx)
	if err != nil {
		p.log.Error().Err(err).RawJSON("req", logger.Proto(queryCriteria)).Msg("fail to execute the trace query plan")
		return finishStreamTrace(traceMonitor, 0, fmt.Errorf("execute the query plan for trace %s: %w", queryCriteria.GetName(), err))
	}

	limits := bus.ChunkLimitsFrom(ctx)
	maxRows, maxBytes := int(limits.MaxRows), limits.MaxBytes
	if maxRows <= 0 {
		maxRows = defaultTraceChunkRows
	}
	if maxBytes == 0 {
		maxBytes = defaultTraceChunkBytes
	}
	chunker := &traceChunker{sink: sink, id: id, maxRows: maxRows, maxBytes: maxBytes}
	defer chunker.release()
	var builder *traceFrameBuilder
	if p.distributed && traceMonitor == nil {
		builder = newTraceFrameBuilder(queryCriteria, execPlan)
		chunker.encode = func(rows []model.TraceResult) (any, error) {
			return logical_trace.EncodeTraceResultFrame(rows), nil
		}
	} else {
		// The traced and standalone path keeps the proto body, as the unary path does.
		chunker.hold = traceMonitor != nil
		chunker.encode = func(rows []model.TraceResult) (any, error) {
			traces, procErr := p.processTraceResults(iter.FromSlice(rows), queryCriteria, execPlan)
			if procErr != nil {
				return nil, procErr
			}
			return &tracev1.InternalQueryResponse{InternalTraces: traces}, nil
		}
	}
	spanCount, scanErr := scanTraceResults(ctx, resultIterator, builder, chunker)
	if scanErr != nil {
		p.log.Error().Err(scanErr).RawJSON("req", logger.Proto(queryCriteria)).Msg("fail to stream trace results")
		return finishStreamTrace(traceMonitor, spanCount, fmt.Errorf("process trace results for trace %s: %w", queryCriteria.GetName(), scanErr))
	}
	finishErr := chunker.finish(ctx, func(last any) {
		if resp, ok := last.(*tracev1.InternalQueryResponse); ok && traceMonitor != nil {
			traceMonitor.span.Tag("resp_count", fmt.Sprintf("%d", spanCount))
			traceMonitor.span.Stop()
			resp.TraceQueryResult = traceMonitor.tracer.ToProto()
		}
	})
	if finishErr != nil {
		return finishStreamTrace(traceMonitor, spanCount, finishErr)
	}
	p.logSlowTraceQuery(queryCriteria, spanCount, n)
	return nil
}

// scanTraceResults pulls the results into the chunker until the iterator ends, the
// context is canceled or an error occurs. It returns the number of spans read.
func scanTraceResults(ctx context.Context, resultIterator iter.Iterator[model.TraceResult], builder *traceFrameBuilder, chunker *traceChunker) (int, error) {
	spanCount := 0
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return spanCount, ctxErr
		}
		result, hasNext := resultIterator.Next()
		if result.Error != nil {
			return spanCount, result.Error
		}
		if !hasNext {
			return spanCount, nil
		}
		if result.TID == "" {
			result.Charge.Release()
			continue
		}
		spanCount += len(result.SpanIDs)
		if builder != nil {
			result = builder.build(&result)
		}
		if addErr := chunker.add(ctx, result); addErr != nil {
			return spanCount, addErr
		}
	}
}

// finishStreamTrace closes the data node's trace span on a failed scan and returns err.
func finishStreamTrace(tm *traceMonitor, count int, err error) error {
	if tm != nil {
		tm.span.Tag("resp_count", fmt.Sprintf("%d", count))
		tm.span.Error(err)
		tm.span.Stop()
	}
	return err
}

// traceChunker groups traces into chunks bounded by a row count and an estimated
// encoded size, and by the memory the waiting traces may take (see query.BatchBytes).
// A trace that alone exceeds a cap goes in its own chunk. The chunker releases the charges of the traces it was given.
type traceChunker struct {
	sink bus.Sink
	// encode turns a full chunk into the payload to send.
	encode func(rows []model.TraceResult) (any, error)
	// pending is the chunk held back when hold is set, so the last chunk can carry the query trace.
	pending  any
	rows     []model.TraceResult
	maxBytes uint64
	size     uint64
	// held is what the charges of the waiting traces add up to, and maxHeld how much of it this chunk may have.
	held    uint64
	maxHeld uint64
	id      bus.MessageID
	maxRows int
	hold    bool
}

func (c *traceChunker) add(ctx context.Context, result model.TraceResult) error {
	est := uint64(logical_trace.ResultFrameSize(&result))
	if len(c.rows) > 0 && (c.size+est > c.maxBytes || c.held+result.Charge.Size() > c.maxHeld) {
		if err := c.flush(ctx); err != nil {
			result.Charge.Release()
			return err
		}
	}
	if len(c.rows) == 0 {
		c.maxHeld = query.BatchBytes(ctx, query.ScanChunkRowBytes)
	}
	c.rows = append(c.rows, result)
	c.size += est
	c.held += result.Charge.Size()
	if len(c.rows) >= c.maxRows || c.size >= c.maxBytes || result.Charge != nil && c.held >= c.maxHeld {
		return c.flush(ctx)
	}
	return nil
}

// release gives up the waiting traces.
func (c *traceChunker) release() {
	for i := range c.rows {
		c.rows[i].Charge.Release()
	}
	clear(c.rows)
	c.rows = c.rows[:0]
	c.size, c.held = 0, 0
}

func (c *traceChunker) flush(ctx context.Context) error {
	if len(c.rows) == 0 {
		return nil
	}
	// The encoded chunk and the traces are in memory together.
	frame := query.HoldCharge(ctx, query.ChargeAvailable(ctx, c.size))
	defer frame.Release()
	payload, err := c.encode(c.rows)
	c.release()
	if _, isFrame := payload.([]byte); !isFrame {
		// A proto payload is charged when it is sent.
		frame.Release()
	}
	if err != nil {
		return err
	}
	if !c.hold {
		return c.send(ctx, payload)
	}
	prev := c.pending
	c.pending = payload
	if prev == nil {
		return nil
	}
	return c.send(ctx, prev)
}

// finish sends the remaining rows. When the chunker holds the last chunk back, attach
// receives it before it is sent, and an empty chunk is made if no trace was produced.
func (c *traceChunker) finish(ctx context.Context, attach func(last any)) error {
	if err := c.flush(ctx); err != nil {
		return err
	}
	if !c.hold {
		return nil
	}
	if c.pending == nil {
		empty, err := c.encode(nil)
		if err != nil {
			return err
		}
		c.pending = empty
	}
	attach(c.pending)
	last := c.pending
	c.pending = nil
	return c.send(ctx, last)
}

func (c *traceChunker) send(ctx context.Context, payload any) error {
	charged, err := query.ChargeResponseSize(ctx, payload)
	if err != nil {
		return fmt.Errorf("query response memory exhausted: %w", err)
	}
	// A sink that keeps the chunk takes over its charge. Otherwise the chunk is gone once the sink returns, so a long
	// stream does not add up its charges.
	charge := query.HoldCharge(ctx, charged)
	defer charge.Release()
	return c.sink.Send(ctx, bus.NewMessage(c.id, payload).WithCharge(charge))
}
