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

package stream

import (
	"bytes"
	"container/heap"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"sync/atomic"

	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/data"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vstream "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream"
	streamframe "github.com/apache/skywalking-banyandb/pkg/query/vectorized/stream/frame"
	"github.com/apache/skywalking-banyandb/pkg/run"
)

const (
	defaultStreamEmitBatchRows  = 256
	defaultStreamEmitBatchBytes = 2 << 20
)

var _ executor.StreamStreamExecutable = (*distributedPlan)(nil)

// ExecuteStream merges distributed stream node streams lazily and emits each
// surviving element in sort order as soon as k-way ordering and deduplication allow.
func (t *distributedPlan) ExecuteStream(
	ctx context.Context,
	dedupWindow *modelv1.StreamDeduplicationWindow,
	emit func(executor.StreamElementResult) error,
) (err error) {
	if dedupWindow != nil && !t.sortByTime {
		return executor.InvalidQuery(errors.New("stream_deduplication_window requires timestamp order"))
	}
	dctx := executor.FromDistributedExecutionContext(ctx)
	queryRequest := proto.Clone(t.queryTemplate).(*streamv1.QueryRequest)
	queryRequest.TimeRange = dctx.TimeRange()
	if t.maxElementSize > 0 {
		queryRequest.Limit = t.maxElementSize
	}

	limits := bus.ChunkLimitsFrom(ctx)
	maxRows := defaultStreamEmitBatchRows
	if limits.MaxRows > 0 && int(limits.MaxRows) < maxRows {
		maxRows = int(limits.MaxRows)
	}
	maxBytes := limits.MaxBytes
	if maxBytes == 0 {
		maxBytes = defaultStreamEmitBatchBytes
	}
	merge := &streamStreamMerge{
		plan:          t,
		emit:          emit,
		maxBatchRows:  maxRows,
		maxBatchBytes: maxBytes,
	}
	if dedupWindow != nil {
		merge.windowDedup = NewStreamWindowDedup(dedupWindow.GetMaxTimestampDistanceNs(), t.desc)
	} else {
		merge.exactDedup = newExactStreamDedup()
	}

	if tracer := query.GetTracer(ctx); tracer != nil {
		queryRequest.Trace = true
		merge.span, _ = tracer.StartSpan(ctx, "distributed-client")
		merge.span.Tag("request", convert.BytesToString(logger.Proto(queryRequest)))
		defer func() {
			merge.span.Tagf("response_count", "%d", len(merge.sources))
			merge.span.Tagf("element_id_count", "%d", merge.distinct)
			if err != nil {
				merge.span.Error(err)
				return
			}
			merge.span.Stop()
		}()
	}

	topic := data.TopicStreamQuery
	var payload any = queryRequest
	if dedupWindow != nil {
		topic = data.TopicInternalStreamQuery
		payload = &streamv1.StreamQueryRequest{
			Query:   queryRequest,
			Options: &modelv1.StreamOptions{StreamDeduplicationWindow: dedupWindow},
		}
	}

	scanCtx, cancelScan := context.WithCancel(ctx)
	defer cancelScan()
	streams, err := dctx.Scatter(
		scanCtx,
		topic,
		bus.NewMessageWithNodeSelectors(bus.MessageID(dctx.TimeRange().Begin.Nanos), dctx.NodeSelectors(), dctx.TimeRange(), payload),
		bus.ScatterOptions{ChargeChunks: true, CancelOnClose: true},
	)
	if err != nil {
		return err
	}
	defer merge.close(ctx)

	merge.sources = make([]*streamNodeSource, 0, len(streams))
	for idx, ns := range streams {
		merge.sources = append(merge.sources, &streamNodeSource{
			stream:  ns,
			nodeIdx: idx,
		})
	}
	if err = merge.readHeads(scanCtx, cancelScan); err != nil {
		return err
	}
	return merge.run(scanCtx)
}

type streamStreamMerge struct {
	plan          *distributedPlan
	span          *query.Span
	emit          func(executor.StreamElementResult) error
	windowDedup   *WindowDedup
	exactDedup    *exactStreamDedup
	pendingCharge *query.HeldCharge
	sources       []*streamNodeSource
	pending       []*streamv1.Element
	distinct      uint64
	pendingBytes  uint64
	maxBatchBytes uint64
	maxBatchRows  int
	charged       atomic.Uint64
}

type streamNodeSource struct {
	stream         bus.NodeStream
	batch          *vectorized.RecordBatch
	head           *distributedRow
	projection     []model.TagProjection
	elements       []*streamv1.Element
	lastSortKey    []byte
	batchCharge    uint64
	elementsCharge uint64
	sortKeyCharge  uint64
	nodeIdx        int
	active         int
}

func (s *streamNodeSource) releaseChunk(ctx context.Context, m *streamStreamMerge) {
	s.head = nil
	if s.batch != nil {
		s.batch.ReleaseOwners()
		s.batch = nil
		m.refund(ctx, s.batchCharge)
		s.batchCharge = 0
	}
	if s.elements != nil {
		s.elements = nil
		m.refund(ctx, s.elementsCharge)
		s.elementsCharge = 0
	}
	s.projection = nil
	s.active = 0
}

type streamNodeHeap struct {
	sources []*streamNodeSource
	desc    bool
}

func (h *streamNodeHeap) Len() int { return len(h.sources) }

func (h *streamNodeHeap) Less(i, j int) bool {
	a, b := h.sources[i], h.sources[j]
	cmp := bytes.Compare(a.head.sortField, b.head.sortField)
	if cmp == 0 {
		return a.nodeIdx < b.nodeIdx
	}
	if h.desc {
		return cmp > 0
	}
	return cmp < 0
}

func (h *streamNodeHeap) Swap(i, j int) {
	h.sources[i], h.sources[j] = h.sources[j], h.sources[i]
}

func (h *streamNodeHeap) Push(x any) {
	h.sources = append(h.sources, x.(*streamNodeSource))
}

func (h *streamNodeHeap) Pop() any {
	n := len(h.sources) - 1
	item := h.sources[n]
	h.sources[n] = nil
	h.sources = h.sources[:n]
	return item
}

func (m *streamStreamMerge) before(a, b []byte) bool {
	if m.plan.desc {
		return bytes.Compare(a, b) > 0
	}
	return bytes.Compare(a, b) < 0
}

func (m *streamStreamMerge) readHeads(ctx context.Context, cancelScan context.CancelFunc) error {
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
		tasks = append(tasks, run.Go(ctx, "stream-stream-head", logger.GetLogger("stream-stream"), func(taskCtx context.Context) {
			defer func() {
				if cause := recover(); cause != nil {
					fail(fmt.Errorf("stream query on node %s panicked: %v", src.stream.Node(), cause))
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

func (m *streamStreamMerge) run(ctx context.Context) error {
	h := &streamNodeHeap{
		sources: make([]*streamNodeSource, 0, len(m.sources)),
		desc:    m.plan.desc,
	}
	for _, src := range m.sources {
		if src.head != nil {
			h.sources = append(h.sources, src)
		}
	}
	heap.Init(h)

	var (
		skipped uint32
		emitted uint32
		last    *streamNodeSource
	)
	for h.Len() > 0 || last != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		if last != nil {
			if err := m.advance(ctx, last); err != nil {
				return err
			}
			if last.head != nil {
				heap.Push(h, last)
			}
			last = nil
		}
		if h.Len() == 0 {
			break
		}
		top := heap.Pop(h).(*streamNodeSource)
		last = top

		keep, dedupErr := m.dedupRow(ctx, top.head)
		if dedupErr != nil {
			return dedupErr
		}
		if !keep {
			continue
		}
		m.distinct++
		if skipped < m.plan.offset {
			skipped++
			continue
		}
		if err := m.bufferElement(ctx, top); err != nil {
			return err
		}
		emitted++
		if m.plan.limit > 0 && emitted >= m.plan.limit {
			return m.flush()
		}
	}
	return m.flush()
}

// nativeElementReservation includes the selected input values, protobuf wrappers,
// pointer slices and the overlap while materialize detaches borrowed tag values.
// The input batch remains separately charged until its owner is released.
func nativeElementReservation(row *distributedRow) uint64 {
	view := *row.frame
	selection := [1]uint16{uint16(row.index)}
	view.Selection = selection[:]
	// Selection indices are uint16. A larger unselected batch must not wrap
	// the physical index and underestimate a different row's payload.
	if row.index > math.MaxUint16 {
		view.Selection = nil
	}
	estimate := vectorized.EstimatedActiveBytes(&view)
	wrappers := uint64(1 + len(row.projection))
	for _, projection := range row.projection {
		wrappers += uint64(len(projection.Names))
	}
	// 256 bytes per wrapper covers its Go struct, slice growth and allocation
	// rounding; two copies cover the temporary row and its detached clone.
	if estimate > math.MaxUint64/2 || wrappers > (math.MaxUint64-2*estimate)/512 {
		return math.MaxUint64
	}
	return 2*estimate + wrappers*512
}

func (m *streamStreamMerge) bufferElement(ctx context.Context, top *streamNodeSource) error {
	var elemCharge *query.HeldCharge
	native := top.head.frame != nil
	if native {
		reservation := nativeElementReservation(top.head)
		chargeErr := query.Charge(ctx, reservation)
		if chargeErr != nil && len(m.pending) > 0 && ctx.Err() == nil {
			if flushErr := m.flush(); flushErr != nil {
				return flushErr
			}
			chargeErr = query.Charge(ctx, reservation)
		}
		if chargeErr != nil {
			return chargeErr
		}
		elemCharge = query.HoldCharge(ctx, reservation)
	}
	// Until pending owns it, all error paths must release the reservation.
	defer func() { elemCharge.Release() }()
	element, matErr := m.plan.materialize(top.head)
	if matErr != nil {
		return fmt.Errorf("build element from stream frame: %w", matErr)
	}
	elemSize := uint64(proto.Size(element))
	batchCap := query.BatchBytes(ctx, m.maxBatchBytes)
	if len(m.pending) > 0 && batchCap > 0 && m.pendingBytes+elemSize > batchCap {
		if flushErr := m.flush(); flushErr != nil {
			return flushErr
		}
	}
	if !native {
		// Index keys can borrow the tag payload. Keep that payload charged while
		// the source needs it for ordering, even after the row moves downstream.
		if !m.plan.sortByTime {
			keyBytes := uint64(cap(top.head.sortField))
			if err := m.charge(ctx, nil, keyBytes); err != nil {
				return err
			}
			top.sortKeyCharge = keyBytes
		}
		var chargeErr error
		elemCharge, chargeErr = m.holdFromSource(ctx, top, elemSize)
		if chargeErr != nil {
			return chargeErr
		}
		// The source keeps only its ordering key. Retaining either pointer after
		// the output charge is released would keep an uncharged protobuf row alive.
		top.elements[top.active] = nil
		top.head.element = nil
	}
	m.pending = append(m.pending, element)
	m.pendingBytes += elemSize
	m.pendingCharge = m.pendingCharge.Join(elemCharge)
	elemCharge = nil
	if len(m.pending) >= m.maxBatchRows || (batchCap > 0 && m.pendingBytes >= batchCap) {
		return m.flush()
	}
	return nil
}

func (m *streamStreamMerge) dedupRow(ctx context.Context, row *distributedRow) (bool, error) {
	if m.windowDedup != nil {
		if row.frame != nil {
			return m.windowDedup.SeenUint64(ctx, row.id, row.ts)
		}
		return m.windowDedup.SeenString(ctx, row.elementID(), row.ts)
	}
	if row.frame != nil {
		return m.exactDedup.SeenUint64(ctx, row.id)
	}
	return m.exactDedup.SeenString(ctx, row.elementID())
}

func (m *streamStreamMerge) advance(ctx context.Context, src *streamNodeSource) error {
	if src.batch != nil && src.active+1 < src.batch.ActiveLen() {
		next := frameRowFromBatch(src.batch, src.projection, src.active+1, m.plan.sortByTime)
		if src.head != nil && m.before(next.sortField, src.head.sortField) {
			return fmt.Errorf("stream query on node %s: element %s is out of order", src.stream.Node(), next.elementID())
		}
		src.active++
		src.head = next
		return nil
	}
	if src.elements != nil && src.active+1 < len(src.elements) {
		next, err := protoRowFromElement(src.elements[src.active+1], m.plan.sortByTime, m.plan.sortTagSpec)
		if err != nil {
			return fmt.Errorf("stream query on node %s: %w", src.stream.Node(), err)
		}
		if src.head != nil && m.before(next.sortField, src.head.sortField) {
			return fmt.Errorf("stream query on node %s: element %s is out of order", src.stream.Node(), next.elementID())
		}
		m.refund(ctx, src.sortKeyCharge)
		src.sortKeyCharge = 0
		src.elements[src.active] = nil
		src.active++
		src.head = next
		return nil
	}

	// Flush ready elements before blocking on the next node chunk so slow nodes never stall delivery.
	if flushErr := m.flush(); flushErr != nil {
		return flushErr
	}
	if src.head != nil {
		if src.head.frame == nil {
			if src.sortKeyCharge == 0 {
				keyBytes := uint64(cap(src.head.sortField))
				if err := m.charge(ctx, nil, keyBytes); err != nil {
					return err
				}
				src.sortKeyCharge = keyBytes
			}
			src.lastSortKey = src.head.sortField
		} else {
			keyBytes := uint64(len(src.head.sortField))
			if err := m.charge(ctx, nil, keyBytes); err != nil {
				return err
			}
			src.sortKeyCharge = keyBytes
			src.lastSortKey = bytes.Clone(src.head.sortField)
		}
	}
	src.releaseChunk(ctx, m)

	for {
		msg, err := src.stream.Next(ctx)
		if errors.Is(err, io.EOF) {
			src.lastSortKey = nil
			m.refund(ctx, src.sortKeyCharge)
			src.sortKeyCharge = 0
			src.head = nil
			return nil
		}
		if err != nil {
			return fmt.Errorf("stream query on node %s: %w", src.stream.Node(), err)
		}
		hasRows, decErr := m.decodeChunk(ctx, src, msg)
		if decErr != nil {
			return fmt.Errorf("stream query on node %s: %w", src.stream.Node(), decErr)
		}
		if !hasRows {
			continue
		}
		var next *distributedRow
		var rowErr error
		if src.batch != nil {
			next = frameRowFromBatch(src.batch, src.projection, 0, m.plan.sortByTime)
		} else {
			next, rowErr = protoRowFromElement(src.elements[0], m.plan.sortByTime, m.plan.sortTagSpec)
			if rowErr != nil {
				src.releaseChunk(ctx, m)
				return fmt.Errorf("stream query on node %s: %w", src.stream.Node(), rowErr)
			}
		}
		if len(src.lastSortKey) > 0 && m.before(next.sortField, src.lastSortKey) {
			errID := next.elementID()
			src.releaseChunk(ctx, m)
			return fmt.Errorf("stream query on node %s: element %s is out of order", src.stream.Node(), errID)
		}
		src.lastSortKey = nil
		m.refund(ctx, src.sortKeyCharge)
		src.sortKeyCharge = 0
		src.head = next
		return nil
	}
}

func (m *streamStreamMerge) decodeChunk(ctx context.Context, src *streamNodeSource, msg bus.Message) (bool, error) {
	held := msg.Charge()
	defer held.Release()
	payload := msg.Data()
	if payload == nil {
		return false, nil
	}
	switch body := payload.(type) {
	case *streamv1.QueryResponse:
		if body.Trace != nil && m.span != nil {
			m.span.AddSubTrace(body.Trace)
		}
		if len(body.Elements) == 0 {
			return false, nil
		}
		var size uint64
		for _, el := range body.Elements {
			size += uint64(proto.Size(el))
		}
		if err := m.charge(ctx, held, size); err != nil {
			return false, err
		}
		src.elements = body.Elements
		src.elementsCharge = size
		src.active = 0
		return true, nil
	case []byte:
		if !data.StreamWireModeRaw() {
			return false, errors.New("unexpected raw stream frame body while wire mode is off")
		}
		bodySize := uint64(len(body))
		if err := m.charge(ctx, held, bodySize); err != nil {
			return false, err
		}
		defer m.refund(ctx, bodySize)

		decode := m.plan.decodeFrame
		if decode == nil {
			decode = streamframe.Decode
		}
		batch, decErr := decode(body)
		if decErr != nil {
			return false, fmt.Errorf("decode stream result frame: %w", decErr)
		}
		if batch.Schema.TimestampIndex() < 0 || batch.Schema.ElementIDIndex() < 0 {
			batch.ReleaseOwners()
			return false, errors.New("stream frame lacks a timestamp or element ID column")
		}
		if !m.plan.sortByTime && batch.Schema.OrderKeyIndex() < 0 {
			batch.ReleaseOwners()
			return false, errors.New("index-ordered stream frame lacks an order key column")
		}
		if batch.ActiveLen() == 0 {
			batch.ReleaseOwners()
			return false, nil
		}
		retained := max(bodySize, vectorized.EstimatedRetainedBytes(batch))
		if err := m.charge(ctx, held, retained); err != nil {
			batch.ReleaseOwners()
			return false, err
		}
		src.batch = batch
		src.batchCharge = retained
		src.projection = vstream.ProjectionFromBatchSchema(batch)
		src.active = 0
		return true, nil
	default:
		return false, fmt.Errorf("unexpected stream query response type %T", payload)
	}
}

func (m *streamStreamMerge) holdFromSource(ctx context.Context, src *streamNodeSource, size uint64) (*query.HeldCharge, error) {
	transferred := min(size, src.elementsCharge)
	if transferred > 0 {
		src.elementsCharge -= transferred
		m.charged.Add(^(transferred - 1))
	}
	if delta := size - transferred; delta > 0 {
		if err := query.Charge(ctx, delta); err != nil {
			if transferred > 0 {
				src.elementsCharge += transferred
				m.charged.Add(transferred)
			}
			return nil, err
		}
	}
	return query.HoldCharge(ctx, size), nil
}

func (m *streamStreamMerge) charge(ctx context.Context, held *query.HeldCharge, size uint64) error {
	if err := held.Draw(ctx, size); err != nil {
		return err
	}
	m.charged.Add(size)
	return nil
}

func (m *streamStreamMerge) refund(ctx context.Context, size uint64) {
	if size == 0 {
		return
	}
	query.Refund(ctx, size)
	m.charged.Add(^(size - 1))
}

func (m *streamStreamMerge) flush() error {
	if len(m.pending) == 0 {
		return nil
	}
	elements, charge := m.pending, m.pendingCharge
	m.pending, m.pendingCharge, m.pendingBytes = nil, nil, 0
	err := m.emit(executor.StreamElementResult{Elements: elements, Charge: charge})
	charge.Release()
	return err
}

func (m *streamStreamMerge) releasePending() {
	m.pendingCharge.Release()
	m.pending, m.pendingCharge, m.pendingBytes = nil, nil, 0
}

func (m *streamStreamMerge) close(ctx context.Context) {
	m.releasePending()
	for _, src := range m.sources {
		src.releaseChunk(ctx, m)
		src.lastSortKey = nil
		m.refund(ctx, src.sortKeyCharge)
		src.sortKeyCharge = 0
		src.stream.Close()
	}
	m.windowDedup.Close(ctx)
	m.exactDedup.Close(ctx)
	m.refund(ctx, m.charged.Load())
}
