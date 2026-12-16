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

package trace

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/data"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/run"
)

const (
	// decodedSpanOverhead and decodedTagOverhead estimate the headers and objects a decoded
	// trace needs per span and per tag value on top of its encoded bytes.
	decodedSpanOverhead = 48
	decodedTagOverhead  = 96
)

// errTraceLimitReached stops a streaming merge once the limit is satisfied. It never leaves this package.
var errTraceLimitReached = errors.New("trace limit reached")

var (
	_ executor.TraceStreamExecutable = (*distributedPlan)(nil)
	_ executor.TraceStreamExecutable = (*distributedTraceLimit)(nil)
)

// ExecuteStream applies the offset and the limit to the merged entries and stops the node
// scans as soon as the limit is reached.
func (l *distributedTraceLimit) ExecuteStream(ctx context.Context, emit func(model.TraceResult) error) error {
	var skipped, returned uint32
	err := l.Parent.Input.(executor.TraceStreamExecutable).ExecuteStream(ctx, func(result model.TraceResult) error {
		if skipped < l.offset {
			skipped++
			return nil
		}
		if emitErr := emit(result); emitErr != nil {
			return emitErr
		}
		returned++
		if l.limit > 0 && returned >= l.limit {
			return errTraceLimitReached
		}
		return nil
	})
	if errors.Is(err, errTraceLimitReached) {
		return nil
	}
	return err
}

// ExecuteStream merges the node streams lazily. Trace IDs are merged within a run of equal sort
// keys, and an entry is emitted once every node has moved past its key. In trace ID order that is
// the same result as Execute; in key order a trace that nodes hold under different keys yields
// one entry per key. All node streams are closed when it returns.
func (p *distributedPlan) ExecuteStream(ctx context.Context, emit func(model.TraceResult) error) (err error) {
	dctx := executor.FromDistributedExecutionContext(ctx)
	queryRequest := p.scanRequest(dctx)
	merge := &traceStreamMerge{plan: p, emit: emit}
	if tracer := query.GetTracer(ctx); tracer != nil {
		queryRequest.Trace = true
		merge.span, _ = tracer.StartSpan(ctx, "distributed-client")
		merge.span.Tag("request", convert.BytesToString(logger.Proto(queryRequest)))
		defer func() {
			merge.span.Tagf("trace_entry_count", "%d", merge.emitted)
			if err != nil && !errors.Is(err, errTraceLimitReached) {
				merge.span.Error(err)
				return
			}
			merge.span.Stop()
		}()
	}
	scanCtx, cancelScan := context.WithCancel(ctx)
	defer cancelScan()
	streams, err := dctx.Scatter(scanCtx, data.TopicTraceQuery,
		bus.NewMessageWithNodeSelectors(bus.MessageID(dctx.TimeRange().Begin.Nanos), dctx.NodeSelectors(), dctx.TimeRange(), queryRequest),
		bus.ScatterOptions{ChargeChunks: true})
	if err != nil {
		return err
	}
	defer merge.close(ctx)
	for _, ns := range streams {
		merge.sources = append(merge.sources, &traceStreamSource{stream: ns})
	}
	if err = merge.readHeads(scanCtx, cancelScan); err != nil {
		return err
	}
	return merge.run(scanCtx)
}

// scanRequest is the query every data node runs for this plan.
func (p *distributedPlan) scanRequest(dctx executor.DistributedExecutionContext) *tracev1.QueryRequest {
	queryRequest := proto.Clone(p.queryTemplate).(*tracev1.QueryRequest)
	queryRequest.TimeRange = dctx.TimeRange()
	if p.maxTraceSize > 0 {
		queryRequest.Limit = p.maxTraceSize
	}
	return queryRequest
}

// traceStreamMerge is the state of one streaming merge. It holds at most one decoded chunk per
// node and the entries of the current run.
type traceStreamMerge struct {
	plan    *distributedPlan
	span    *query.Span
	emit    func(model.TraceResult) error
	sources []*traceStreamSource
	emitted int
	// charged is what the merge currently holds of the query's memory allowance.
	charged atomic.Uint64
}

// traceStreamSource is one node's ordered results. head is nil once the node has finished.
type traceStreamSource struct {
	stream bus.NodeStream
	head   *comparableTraceResult
	rows   []model.TraceResult
}

// traceRunEntry is one entry of the current run with the memory its parts were charged.
type traceRunEntry struct {
	result model.TraceResult
	size   uint64
}

// readHeads reads every node's first result concurrently, so one failing node ends the query
// without waiting for a slow one. That includes a node whose result makes its reader panic.
func (m *traceStreamMerge) readHeads(ctx context.Context, cancelScan context.CancelFunc) error {
	var once sync.Once
	var firstErr error
	fail := func(err error) {
		once.Do(func() {
			firstErr = err
			cancelScan()
		})
	}
	tasks := make([]*run.Task, 0, len(m.sources))
	for _, src := range m.sources {
		tasks = append(tasks, run.Go(ctx, "trace-stream-head", logger.GetLogger("trace-stream"), func(taskCtx context.Context) {
			defer func() {
				if cause := recover(); cause != nil {
					fail(fmt.Errorf("trace query on node %s panicked: %v", src.stream.Node(), cause))
					// The task still logs and reports it.
					panic(cause)
				}
			}()
			if err := m.advance(taskCtx, src); err != nil {
				fail(err)
			}
		}))
	}
	for _, task := range tasks {
		task.Wait()
	}
	return firstErr
}

func (m *traceStreamMerge) run(ctx context.Context) error {
	for {
		key := m.nextKey()
		if key == nil {
			return nil
		}
		entries, err := m.collectRun(ctx, key)
		if err != nil {
			return err
		}
		for i := range entries {
			if err = ctx.Err(); err != nil {
				return err
			}
			charge := m.hold(ctx, entries[i].size)
			entries[i].result.Charge = charge
			err = m.emit(entries[i].result)
			// This does nothing when the receiver still keeps the trace, for example in a queue, and took over its charge.
			charge.Release()
			if err != nil {
				return err
			}
			m.emitted++
			entries[i].result = model.TraceResult{}
		}
	}
}

// nextKey returns the first sort key among the heads, or nil when every node has finished.
func (m *traceStreamMerge) nextKey() []byte {
	var key []byte
	for _, src := range m.sources {
		if src.head == nil {
			continue
		}
		if key == nil || m.before(src.head.sortedField, key) {
			key = src.head.sortedField
		}
	}
	return key
}

func (m *traceStreamMerge) before(a, b []byte) bool {
	if m.plan.desc {
		return bytes.Compare(a, b) > 0
	}
	return bytes.Compare(a, b) < 0
}

// collectRun takes every result with the given key from all nodes, merging those of one trace
// ID in first-seen order. When it returns, no node can hold more of this run.
func (m *traceStreamMerge) collectRun(ctx context.Context, key []byte) ([]traceRunEntry, error) {
	var entries []traceRunEntry
	seen := make(map[string]int)
	for _, src := range m.sources {
		for src.head != nil && bytes.Equal(src.head.sortedField, key) {
			result := src.head.result
			size := decodedTraceSize(&result)
			if idx, ok := seen[result.TID]; ok {
				mergeTraceResultSpans(&entries[idx].result, &result)
				entries[idx].size += size
			} else {
				seen[result.TID] = len(entries)
				entries = append(entries, traceRunEntry{result: result, size: size})
			}
			if err := m.advance(ctx, src); err != nil {
				return nil, err
			}
		}
	}
	return entries, nil
}

// advance moves the source to its next result, reading from the node when the chunk is used up.
func (m *traceStreamMerge) advance(ctx context.Context, src *traceStreamSource) error {
	for len(src.rows) == 0 {
		msg, err := src.stream.Next(ctx)
		if errors.Is(err, io.EOF) {
			src.head, src.rows = nil, nil
			return nil
		}
		if err == nil {
			src.rows, err = m.decode(ctx, msg)
		}
		if err != nil {
			return fmt.Errorf("trace query on node %s: %w", src.stream.Node(), err)
		}
	}
	next := newComparableTraceResult(src.rows[0], m.plan.sortByTraceID, src.rows[0].GroupIndex)
	src.rows[0] = model.TraceResult{}
	src.rows = src.rows[1:]
	if src.head != nil && m.before(next.sortedField, src.head.sortedField) {
		return fmt.Errorf("trace query on node %s: trace %s with key %d is out of order after trace %s with key %d",
			src.stream.Node(), next.result.TID, next.result.Key, src.head.result.TID, src.head.result.Key)
	}
	src.head = next
	return nil
}

// decode converts one node chunk, charging the encoded body while it is decoded and the
// decoded traces until they are emitted. The charge that came with the chunk pays first.
func (m *traceStreamMerge) decode(ctx context.Context, msg bus.Message) ([]model.TraceResult, error) {
	held := msg.Charge()
	defer held.Release()
	payload := msg.Data()
	if payload == nil {
		return nil, nil
	}
	var bodySize uint64
	if body, ok := payload.([]byte); ok {
		bodySize = uint64(len(body))
		// The decoded traces copy the whole body, so this rejects an oversized chunk before the copy.
		if err := m.charge(ctx, held, 2*bodySize); err != nil {
			return nil, err
		}
		defer m.refund(ctx, 2*bodySize)
	}
	rows, subTrace, err := m.plan.decodeNodeResults(payload)
	if err != nil {
		return nil, err
	}
	if m.span != nil && subTrace != nil {
		m.span.AddSubTrace(subTrace)
	}
	var size uint64
	for i := range rows {
		size += decodedTraceSize(&rows[i])
	}
	// The body no longer needs its copy's share once the traces are charged for themselves.
	if err = m.charge(ctx, held, size); err != nil {
		return nil, err
	}
	return rows, nil
}

// charge accounts size bytes to the merge, taking them from held before it asks for more.
func (m *traceStreamMerge) charge(ctx context.Context, held *query.HeldCharge, size uint64) error {
	if err := held.Draw(ctx, size); err != nil {
		return err
	}
	m.charged.Add(size)
	return nil
}

func (m *traceStreamMerge) refund(ctx context.Context, size uint64) {
	query.Refund(ctx, size)
	m.charged.Add(-size)
}

// hold separates the charge of one emitted trace from that of the merge, so it can move with the trace.
func (m *traceStreamMerge) hold(ctx context.Context, size uint64) *query.HeldCharge {
	m.charged.Add(-size)
	return query.HoldCharge(ctx, size)
}

// close ends every node scan and returns what the merge still holds of the memory allowance.
func (m *traceStreamMerge) close(ctx context.Context) {
	for _, src := range m.sources {
		src.stream.Close()
		src.head, src.rows = nil, nil
	}
	m.refund(ctx, m.charged.Load())
}

// decodedTraceSize estimates the memory one decoded trace occupies.
func decodedTraceSize(result *model.TraceResult) uint64 {
	size := ResultFrameSize(result) + len(result.SpanIDs)*decodedSpanOverhead
	for i := range result.Tags {
		size += len(result.Tags[i].Values) * decodedTagOverhead
	}
	return uint64(size)
}
