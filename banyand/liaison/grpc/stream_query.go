// Licensed to the Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with this work for additional
// information regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file except
// in compliance with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed
// under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
// CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package grpc

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/accesslog"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

const (
	defaultStreamChunkBytes   uint64 = 2 << 20
	maxStreamChunkBytes       uint64 = 16 << 20
	maxStreamChunkRows        uint32 = 4096
	minStreamProgressInterval        = time.Second
	// streamFlushDelay bounds how long a merged row waits for its chunk to fill up.
	streamFlushDelay = 100 * time.Millisecond
	// defaultStreamSendTimeout bounds one blocked Send, so a client that stopped reading cannot hold the node scans.
	defaultStreamSendTimeout = time.Minute
)

var (
	errStreamSendStalled = errors.New("the client did not take an event in time")
	errStreamSender      = errors.New("the stream sender failed")
)

// streamSettings are the negotiated options of one streamed query.
type streamSettings struct {
	dedupWindow      *modelv1.StreamDeduplicationWindow
	maxBytes         uint64
	progressInterval time.Duration
	maxRows          uint32
}

// newStreamSettings applies the defaults and bounds to the requested options. defaultRows is the model's default chunk size.
func newStreamSettings(opts *modelv1.StreamOptions, defaultRows uint32, allowDedupWindow bool) streamSettings {
	s := streamSettings{
		maxRows:          defaultRows,
		maxBytes:         defaultStreamChunkBytes,
		progressInterval: time.Duration(opts.GetProgressIntervalMs()) * time.Millisecond,
	}
	if opts.GetMaxChunkRows() > 0 {
		s.maxRows = min(opts.GetMaxChunkRows(), maxStreamChunkRows)
	}
	if opts.GetMaxChunkBytes() > 0 {
		s.maxBytes = min(opts.GetMaxChunkBytes(), maxStreamChunkBytes)
	}
	if s.progressInterval > 0 {
		s.progressInterval = max(s.progressInterval, minStreamProgressInterval)
	}
	if allowDedupWindow {
		s.dedupWindow = opts.GetStreamDeduplicationWindow()
	}
	return s
}

func (s streamSettings) options() *modelv1.StreamOptions {
	return &modelv1.StreamOptions{
		MaxChunkRows:              s.maxRows,
		MaxChunkBytes:             s.maxBytes,
		ProgressIntervalMs:        uint32(s.progressInterval.Milliseconds()),
		StreamDeduplicationWindow: s.dedupWindow,
	}
}

// admitStreamQuery admits a streamed query. The window has the bounds of a unary query, but the memory is charged for
// what is in flight, not for the whole result.
func admitStreamQuery(ctx context.Context, budget *protector.QueryBudget, limit, offset uint32) (context.Context, func(), error) {
	if !query.IsUnboundedLimit(limit, offset) {
		if window, valid := query.AddWindow(limit, offset); !valid || window > uint64(maxQueryWindow) {
			return ctx, nil, status.Error(codes.InvalidArgument, "query limit and offset exceed the maximum window")
		}
	}
	if budget == nil {
		budget = protector.QueryBudgetFor(nil)
	}
	admittedCtx, release, err := budget.AdmitStreamContext(ctx)
	if err != nil {
		return ctx, nil, queryStatus(err)
	}
	return admittedCtx, release, nil
}

// streamScanStatus maps a failure of the running query to the status that ends the stream. ctx is the context of the RPC.
func streamScanStatus(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return status.FromContextError(ctxErr).Err()
	}
	// The client did not cancel, so a canceled open means a node that was not ready in time.
	if errors.Is(err, queue.ErrScatterFailed) {
		return status.Error(codes.Unavailable, err.Error())
	}
	if known := knownQueryStatus(err); known != nil {
		return known
	}
	var nodeErr *common.Error
	switch {
	case errors.As(err, &nodeErr) && nodeErr.Status() == modelv1.Status_STATUS_RESOURCE_EXHAUSTED,
		status.Code(err) == codes.ResourceExhausted:
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, errStreamSendStalled):
		return status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, executor.ErrInvalidQuery):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, queue.ErrScanIdleTimeout), errors.Is(err, queue.ErrStreamClosed),
		errors.Is(err, io.ErrUnexpectedEOF), status.Code(err) == codes.Unavailable,
		// The client is still here, so it was the connection of a removed node that closed.
		status.Code(err) == codes.Canceled:
		return status.Error(codes.Unavailable, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

// streamSender sends the events of one stream from a goroutine of its own. gRPC cannot interrupt a blocked Send, only
// the end of the handler can, so the handler waits for the result here and may give up on it.
type streamSender struct {
	events  chan proto.Message
	results chan error
	task    *run.Task
	timeout time.Duration
}

func newStreamSender(ctx context.Context, log *logger.Logger, timeout time.Duration, send func(proto.Message) error) *streamSender {
	s := &streamSender{events: make(chan proto.Message), results: make(chan error, 1), timeout: timeout}
	s.task = run.Go(ctx, "stream-query-send", log, func(context.Context) {
		for event := range s.events {
			s.results <- send(event)
		}
	})
	return s
}

// send delivers one event. After an error the sender must not be used again.
func (s *streamSender) send(ctx context.Context, event proto.Message) error {
	timer := time.NewTimer(s.timeout)
	defer timer.Stop()
	select {
	case s.events <- event:
	case <-s.task.Done():
		return errStreamSender
	}
	select {
	case err := <-s.results:
		return err
	case <-s.task.Done():
		return errStreamSender
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return fmt.Errorf("%w: %s", errStreamSendStalled, s.timeout)
	}
}

// close lets the goroutine end. One that is blocked in Send ends when the handler has returned.
func (s *streamSender) close() { close(s.events) }

// streamEvents builds the response events of one model. R is its row type.
type streamEvents[R proto.Message] struct {
	header   func(*modelv1.StreamHeader) proto.Message
	chunk    func([]R) proto.Message
	progress func(*modelv1.StreamProgress) proto.Message
	trailer  func(*modelv1.StreamTrailer) proto.Message
}

// resultStream turns the rows of a running query into the events of the public stream: one header, chunks bounded by
// rows and bytes, progress while no chunk is due, and one trailer.
type resultStream[R proto.Message] struct {
	start        time.Time
	lastEvent    time.Time
	pendingSince time.Time
	events       streamEvents[R]
	sender       *streamSender
	nodes        *executor.NodeProgress
	trace        *queryTrace
	// held is the charge of the message whose rows are being added. It covers them until each has its own charge.
	held         *query.HeldCharge
	pending      []R
	settings     streamSettings
	limit        uint64
	rows         uint64
	chunks       uint64
	bytes        uint64
	pendingBytes uint64
	charged      uint64
}

func (s *resultStream[R]) sendHeader(ctx context.Context, statuses map[string]modelv1.Status, shortCircuit bool, semantics modelv1.StreamResultSemantics) error {
	s.lastEvent = time.Now()
	return s.sender.send(ctx, s.events.header(&modelv1.StreamHeader{
		GroupStatuses:    statuses,
		ShortCircuit:     shortCircuit,
		EffectiveOptions: s.settings.options(),
		ResultSemantics:  semantics,
		EffectiveLimit:   s.limit,
	}))
}

// limitReached reports whether the rows taken so far satisfy the limit.
func (s *resultStream[R]) limitReached() bool { return s.rows+uint64(len(s.pending)) >= s.limit }

// chunkEventSize is the encoded size of a chunk event whose rows take rowBytes: the chunk message in its event field.
// Every response has its chunk in a field numbered below 16, and all of these have a tag of one size.
func chunkEventSize(rowBytes uint64) uint64 {
	return uint64(protowire.SizeTag(2) + protowire.SizeBytes(int(rowBytes)))
}

// add appends one row, sending the rows before it when it would push their chunk over the byte target or over the memory a
// batch may take now.
func (s *resultStream[R]) add(ctx context.Context, row R) error {
	size := proto.Size(row)
	entry := uint64(protowire.SizeTag(1) + protowire.SizeBytes(size))
	// The row itself and its encoded copy.
	charge := 2 * entry
	if len(s.pending) > 0 && (chunkEventSize(s.pendingBytes+entry) > s.settings.maxBytes ||
		s.charged+charge > query.BatchBytes(ctx, 2*s.settings.maxBytes)) {
		if err := s.flush(ctx); err != nil {
			return err
		}
	}
	err := s.held.Draw(ctx, charge)
	if err != nil && ctx.Err() == nil && len(s.pending) > 0 {
		// The waiting rows may be what is in the way.
		if err = s.flush(ctx); err == nil {
			err = s.held.Draw(ctx, charge)
		}
	}
	if err != nil {
		return fmt.Errorf("query response memory exhausted: %w", err)
	}
	s.charged += charge
	if len(s.pending) == 0 {
		s.pendingSince = time.Now()
	}
	s.pending = append(s.pending, row)
	s.pendingBytes += entry
	if uint32(len(s.pending)) >= s.settings.maxRows || chunkEventSize(s.pendingBytes) >= s.settings.maxBytes {
		return s.flush(ctx)
	}
	return nil
}

// flush sends the waiting rows. Only rows whose Send succeeded are counted.
func (s *resultStream[R]) flush(ctx context.Context) error {
	if len(s.pending) == 0 {
		return nil
	}
	event := s.events.chunk(s.pending)
	size := chunkEventSize(s.pendingBytes)
	if err := s.sender.send(ctx, event); err != nil {
		return err
	}
	s.rows += uint64(len(s.pending))
	s.chunks++
	s.bytes += size
	s.lastEvent = time.Now()
	query.Refund(ctx, s.charged)
	// The sent event may still be referenced by the transport's stats handlers, so the slice is not reused.
	s.pending, s.pendingBytes, s.charged = nil, 0, 0
	return nil
}

// nextDeadline is when the stream has something to do without a new row. Zero means never.
func (s *resultStream[R]) nextDeadline() time.Time {
	if len(s.pending) > 0 {
		return s.pendingSince.Add(streamFlushDelay)
	}
	if s.settings.progressInterval > 0 {
		return s.lastEvent.Add(s.settings.progressInterval)
	}
	return time.Time{}
}

// tick does what is due: it sends the rows that waited long enough, or else a progress event.
func (s *resultStream[R]) tick(ctx context.Context) error {
	deadline := s.nextDeadline()
	if deadline.IsZero() || time.Now().Before(deadline) {
		return nil
	}
	if len(s.pending) > 0 {
		return s.flush(ctx)
	}
	s.lastEvent = time.Now()
	return s.sender.send(ctx, s.events.progress(&modelv1.StreamProgress{
		NodesTotal: s.nodes.Total(),
		NodesDone:  s.nodes.Done(),
		RowsSent:   s.rows,
		BytesSent:  s.bytes,
	}))
}

// next waits for the next message of the query, sending what becomes due in the meantime.
func (s *resultStream[R]) next(ctx context.Context, source bus.NodeStream) (bus.Message, error) {
	for {
		if err := s.tick(ctx); err != nil {
			return bus.Message{}, err
		}
		deadline := s.nextDeadline()
		if deadline.IsZero() {
			return source.Next(ctx)
		}
		waitCtx, cancel := context.WithDeadline(ctx, deadline)
		msg, err := source.Next(waitCtx)
		waited := waitCtx.Err() != nil && ctx.Err() == nil
		cancel()
		// The query itself can fail with the same error, so only an elapsed wait is retried. A failed query
		// returns its error again.
		if waited && errors.Is(err, context.DeadlineExceeded) {
			continue
		}
		return msg, err
	}
}

// queryTrace is the execution trace of a traced streamed query.
type queryTrace struct {
	tracer   *query.Tracer
	span     *query.Span
	countTag string
}

// startTrace starts the execution trace that the trailer carries.
func (s *resultStream[R]) startTrace(ctx context.Context, req proto.Message, spanName, countTag string) {
	tracer, _ := query.NewTracer(ctx, s.start.Format(time.RFC3339Nano))
	span, _ := tracer.StartSpan(ctx, "%s", spanName)
	span.Tag("request", convert.BytesToString(logger.Proto(req)))
	s.trace = &queryTrace{tracer: tracer, span: span, countTag: countTag}
}

// sendTrailer sends the trailer with the execution trace, if any. nodeTrace is nil when nothing was scanned.
func (s *resultStream[R]) sendTrailer(ctx context.Context, stats *modelv1.StreamStats, completion modelv1.StreamCompletion,
	nodeTrace *commonv1.Trace,
) error {
	var executionTrace *commonv1.Trace
	if t := s.trace; t != nil {
		t.span.Tagf(t.countTag, "%d", s.rows)
		if nodeTrace != nil {
			t.span.AddSubTrace(nodeTrace)
		}
		t.span.Stop()
		executionTrace = t.tracer.ToProto()
	}
	return s.sender.send(ctx, s.events.trailer(&modelv1.StreamTrailer{Stats: stats, TraceQueryResult: executionTrace, Completion: completion}))
}

// shortCircuit sends the header and trailer of a query that scans nothing.
func (s *resultStream[R]) shortCircuit(ctx context.Context, statuses map[string]modelv1.Status) error {
	semantics := modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT
	if s.settings.dedupWindow != nil {
		semantics = modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_STREAM_TIMESTAMP_WINDOW
	}
	if err := s.sendHeader(ctx, statuses, true, semantics); err != nil {
		return err
	}
	return s.sendTrailer(ctx, &modelv1.StreamStats{DurationMs: uint64(time.Since(s.start).Milliseconds())},
		modelv1.StreamCompletion_STREAM_COMPLETION_SHORT_CIRCUITED, nil)
}

// complete sends the waiting rows and then the trailer.
func (s *resultStream[R]) complete(ctx context.Context, nodeTrace *commonv1.Trace) error {
	stats, completion, err := s.finish(ctx)
	if err != nil {
		return err
	}
	return s.sendTrailer(ctx, stats, completion, nodeTrace)
}

// finish sends the waiting rows and returns the statistics of the trailer.
func (s *resultStream[R]) finish(ctx context.Context) (*modelv1.StreamStats, modelv1.StreamCompletion, error) {
	if err := s.flush(ctx); err != nil {
		return nil, modelv1.StreamCompletion_STREAM_COMPLETION_UNSPECIFIED, err
	}
	completion := modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED
	if s.limitReached() {
		completion = modelv1.StreamCompletion_STREAM_COMPLETION_LIMIT_REACHED
	}
	return &modelv1.StreamStats{
		Rows:         s.rows,
		Chunks:       s.chunks,
		Bytes:        s.bytes,
		NodesQueried: s.nodes.Total(),
		DurationMs:   uint64(time.Since(s.start).Milliseconds()),
	}, completion, nil
}

// streamedQueryRequest is the unary request a streamed query wraps.
type streamedQueryRequest interface {
	proto.Message
	GetGroups() []string
	GetLimit() uint32
	GetOffset() uint32
	GetTimeRange() *modelv1.TimeRange
}

// streamQueryDeps are the parts of a model's service that every streamed query uses.
type streamQueryDeps struct {
	l           *logger.Logger
	metrics     *metrics
	queryBudget *protector.QueryBudget
	groupRepo   *groupRepo
	accessLog   accesslog.Log
	// sendTimeout bounds one blocked send. Zero selects the default.
	sendTimeout time.Duration
}

// streamQuery is one streamed query of a model.
type streamQuery[R proto.Message] struct {
	streamCall[R]
	req streamedQueryRequest
	// model labels the metrics and the access log.
	model string
	// defaultLimit is the limit of a request that sets none; defaultRows is the default chunk size.
	defaultLimit uint32
	defaultRows  uint32
	// allowDedupWindow permits StreamOptions.StreamDeduplicationWindow (stream queries only).
	allowDedupWindow bool
}

// streamCall is how one RPC delivers the events of a streamed query of any model.
type streamCall[R proto.Message] struct {
	start   time.Time
	options *modelv1.StreamOptions
	send    func(proto.Message) error
	events  streamEvents[R]
	// window overrides the request limit and offset for a BydbQL statement. Its limit 0 means no rows, while a
	// request's 0 means the default.
	window func() (limit, offset uint32)
}

// newStreamCall is the call of an RPC whose stream sends responses of type M.
func newStreamCall[R, M proto.Message](start time.Time, options *modelv1.StreamOptions, events streamEvents[R], send func(M) error) streamCall[R] {
	return streamCall[R]{start: start, options: options, events: events, send: func(event proto.Message) error { return send(event.(M)) }}
}

// runStreamQuery admits the query, tracks groups, metrics and access log, and runs body.
func runStreamQuery[R proto.Message](ctx context.Context, d streamQueryDeps, q streamQuery[R],
	body func(context.Context, *resultStream[R]) error,
) (err error) {
	if !q.allowDedupWindow && q.options.GetStreamDeduplicationWindow() != nil {
		return status.Error(codes.InvalidArgument, "stream_deduplication_window applies to stream queries only")
	}
	limit, offset := cmp.Or(q.req.GetLimit(), q.defaultLimit), q.req.GetOffset()
	if q.window != nil {
		limit, offset = q.window()
	}
	// No rows means no scan: no admission and no window check.
	if limit > 0 {
		var release func()
		if ctx, release, err = admitStreamQuery(ctx, d.queryBudget, limit, offset); err != nil {
			return err
		}
		defer release()
	}
	releaseGroups, err := d.groupRepo.acquireGroups(q.req.GetGroups())
	if err != nil {
		return err
	}
	defer releaseGroups()
	for _, g := range q.req.GetGroups() {
		d.metrics.totalStarted.Inc(1, g, q.model, streamQueryMethod)
	}
	defer func() { d.record(q.model, q.req, q.start, err) }()
	if err = timestamp.CheckTimeRange(q.req.GetTimeRange()); err != nil {
		return status.Errorf(codes.InvalidArgument, "%v is invalid :%s", q.req.GetTimeRange(), err)
	}
	timeout := d.sendTimeout
	if timeout <= 0 {
		timeout = defaultStreamSendTimeout
	}
	sender := newStreamSender(ctx, d.l, timeout, q.send)
	defer sender.close()
	out := &resultStream[R]{
		start:    q.start,
		events:   q.events,
		sender:   sender,
		settings: newStreamSettings(q.options, q.defaultRows, q.allowDedupWindow),
		limit:    uint64(limit),
	}
	return streamScanStatus(ctx, body(ctx, out))
}

func (d streamQueryDeps) record(model string, req streamedQueryRequest, start time.Time, err error) {
	duration := time.Since(start)
	for _, g := range req.GetGroups() {
		d.metrics.totalFinished.Inc(1, g, model, streamQueryMethod)
		if err != nil {
			d.metrics.totalErr.Inc(1, g, model, streamQueryMethod)
		}
		d.metrics.totalLatency.Inc(duration.Seconds(), g, model, streamQueryMethod)
	}
	if d.accessLog != nil {
		if errAccessLog := d.accessLog.WriteQuery(model, start, duration, req, err); errAccessLog != nil {
			d.l.Error().Err(errAccessLog).Msg("query access log error")
		}
	}
}
