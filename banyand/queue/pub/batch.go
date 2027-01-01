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

package pub

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.uber.org/multierr"

	"github.com/apache/skywalking-banyandb/api/common"
	apidata "github.com/apache/skywalking-banyandb/api/data"
	clusterv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/cluster/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/run"
)

const (
	defaultMaxRetries        = 3
	defaultPerRequestTimeout = 2 * time.Second
	defaultBackoffBase       = 500 * time.Millisecond
	defaultBackoffMax        = 30 * time.Second

	// Local send-side failures (before the frame leaves the publisher).
	sendErrReasonNonTransient   = "non_transient"
	sendErrReasonCanceled       = "canceled"
	sendErrReasonStreamCanceled = "stream_canceled"
	sendErrReasonRetryExhausted = "retry_exhausted"
	// Remote-side failures (observed after the frame was written to the stream).
	sendErrReasonRecvError      = "recv_error"      // s.Recv returned an error (connection/protocol layer).
	sendErrReasonServerRejected = "server_rejected" // Server responded with a non-empty Error (includes failover statuses).
	// Failures specific to the non-batched publish path (query/control operations).
	sendErrReasonSendError    = "send_error"    // Opening the stream or writing the first frame failed.
	sendErrReasonDecodeError  = "decode_error"  // The response body could not be decoded.
	sendErrReasonInvalidTopic = "invalid_topic" // No response codec is registered for the topic.
	// Failure specific to Scatter.
	sendErrReasonIdleTimeout = "idle_timeout" // A scan stream delivered neither a chunk nor a heartbeat in time.
)

type writeStream struct {
	client         clusterv1.Service_SendClient
	ctxDoneCh      <-chan struct{}
	cancel         context.CancelFunc
	batchStart     time.Time
	firstFrameAt   time.Time
	timing         *batchTiming
	group          string
	firstFrameSent bool // false until the first frame is sent; the first frame carries the sender_* identity labels
}

type batchTiming struct {
	sealedAt          time.Time
	terminalAt        time.Time
	mu                sync.Mutex
	admissionObserved bool
}

func (bt *batchTiming) seal(sealedAt time.Time) (duration time.Duration, admissionReady, sealed bool) {
	if bt == nil {
		return 0, false, false
	}
	bt.mu.Lock()
	defer bt.mu.Unlock()
	if !bt.sealedAt.IsZero() {
		return 0, false, false
	}
	bt.sealedAt = sealedAt
	duration, admissionReady = bt.readyAdmissionDurationLocked()
	return duration, admissionReady, true
}

func (bt *batchTiming) recordTerminal(terminalAt time.Time) (duration time.Duration, admissionReady, recorded bool) {
	if bt == nil {
		return 0, false, false
	}
	bt.mu.Lock()
	defer bt.mu.Unlock()
	if !bt.terminalAt.IsZero() {
		return 0, false, false
	}
	bt.terminalAt = terminalAt
	duration, admissionReady = bt.readyAdmissionDurationLocked()
	return duration, admissionReady, true
}

func (bt *batchTiming) readyAdmissionDurationLocked() (time.Duration, bool) {
	if bt.sealedAt.IsZero() || bt.terminalAt.IsZero() || bt.admissionObserved {
		return 0, false
	}
	bt.admissionObserved = true
	if bt.terminalAt.Before(bt.sealedAt) {
		return 0, true
	}
	return bt.terminalAt.Sub(bt.sealedAt), true
}

type batchPublisher struct {
	pub         *pub
	streams     map[string]writeStream
	topic       *bus.Topic
	failedNodes map[string]*common.Error
	f           batchFuture
	timeout     time.Duration
}

// NewBatchPublisher returns a new batch publisher.
// The timeout bounds acknowledgement after Close seals the batch, not the time between Publish calls.
func (p *pub) NewBatchPublisher(timeout time.Duration) queue.BatchPublisher {
	return &batchPublisher{
		pub:     p,
		streams: make(map[string]writeStream),
		timeout: timeout,
		f:       batchFuture{errNodes: make(map[string]struct{}), errors: make(map[string]batchEvent), l: p.log},
	}
}

func (bp *batchPublisher) Publish(ctx context.Context, topic bus.Topic, messages ...bus.Message) (bus.Future, error) {
	if bp.topic == nil {
		bp.topic = &topic
		// A caller may carry its own logger in ctx, as a native log write does,
		// so that what this batch logs about its nodes is not logged again
		// where that caller's logs go.
		bp.f.l = logger.FetchOrDefault(ctx, "queue-pub", bp.f.l)
	}
	var err error
	for _, m := range messages {
		r, errM2R := messageToRequest(topic, m)
		if errM2R != nil {
			err = multierr.Append(err, fmt.Errorf("failed to marshal message %T: %w", m, errM2R))
			continue
		}
		node := m.Node()

		// Check circuit breaker before attempting send
		if !bp.pub.connMgr.IsRequestAllowed(node) {
			err = multierr.Append(err, fmt.Errorf("circuit breaker open for node %s", node))
			continue
		}
		stop, errPublish := bp.publishOne(ctx, topic, m, r, node)
		if stop {
			return nil, ctx.Err()
		}
		err = multierr.Append(err, errPublish)
	}
	return nil, err
}

// publishOne sends a message that the node's circuit breaker has allowed, opening the node's stream for this batch
// if it has none. An allowed request may hold the breaker's single half-open probe, and a probe that is never given
// back keeps a healthy node rejected until a restart, so publishOne releases it unless it records a success or a
// failure for the node. stop reports that the caller's context was done before the message could be sent.
func (bp *batchPublisher) publishOne(ctx context.Context, topic bus.Topic, m bus.Message, r *clusterv1.SendRequest, node string) (stop bool, err error) {
	outcomeRecorded := false
	defer func() {
		if !outcomeRecorded {
			bp.pub.connMgr.ReleaseHalfOpenProbe(node)
		}
	}()
	sent, recorded, err := bp.sendOnStream(ctx, node, r)
	outcomeRecorded = recorded
	if sent {
		return false, nil
	}

	select {
	case <-ctx.Done():
		return true, err
	default:
	}
	if bp.failedNodes != nil {
		if ce := bp.failedNodes[node]; ce != nil {
			err = multierr.Append(err, ce)
		}
		return false, err
	}
	nodeClient, errClient := bp.writableClient(ctx, node, topic)
	if errClient != nil {
		return false, multierr.Append(err, errClient)
	}

	streamCtx, cancel := context.WithCancel(ctx)
	stream, errCreateStream := nodeClient.client.Send(streamCtx)
	if errCreateStream != nil {
		// Release the stream context when Send fails because no response listener will own it.
		cancel()
		return false, multierr.Append(err, fmt.Errorf("failed to get stream for node %s: %w", node, errCreateStream))
	}
	ws := writeStream{
		client:     stream,
		ctxDoneCh:  streamCtx.Done(),
		cancel:     cancel,
		batchStart: time.Now(),
		group:      m.Group(),
		timing:     &batchTiming{},
	}
	events := bp.startStream(node, ws)
	_, recorded, errSend := bp.sendOnStream(ctx, node, r)
	outcomeRecorded = outcomeRecorded || recorded
	err = multierr.Append(err, errSend)
	run.Go(ctx, "batch-stream-recv", bp.pub.log, func(runCtx context.Context) {
		bp.listenBatchResponse(runCtx, ws.client, ws.cancel, events, node, ws.batchStart, ws.group, ws.timing)
	})
	return false, err
}

// sendOnStream sends r on the node's open stream of this batch, if it has one, and records the result with the
// node's circuit breaker. A stream that cannot take r is dropped from the batch. recorded reports whether a success
// or a failure was recorded; a canceled caller or stream records neither.
func (bp *batchPublisher) sendOnStream(ctx context.Context, node string, r *clusterv1.SendRequest) (sent, recorded bool, err error) {
	stream, ok := bp.streams[node]
	if !ok {
		return false, false, nil
	}
	defer func() {
		if !sent {
			delete(bp.streams, node)
		}
	}()
	select {
	case <-ctx.Done():
		return false, false, nil
	case <-stream.client.Context().Done():
		return false, false, nil
	default:
	}
	// Stamp sender identity on the first frame of each stream.
	if !stream.firstFrameSent {
		r.SenderNode = bp.pub.selfNode
		r.SenderRole = bp.pub.selfRole
		r.SenderTier = bp.pub.selfTier
	} else {
		r.SenderNode = ""
		r.SenderRole = ""
		r.SenderTier = ""
	}
	if errSend := bp.retrySend(ctx, stream.client, r, node); errSend != nil {
		// Record failure for circuit breaker (only for transient/internal errors)
		bp.pub.connMgr.RecordFailure(node, errSend)
		return false, true, fmt.Errorf("failed to send message to node %s: %w", node, errSend)
	}
	if !stream.firstFrameSent {
		stream.firstFrameSent = true
		stream.firstFrameAt = time.Now()
		bp.streams[node] = stream
	}
	// Record success for circuit breaker
	bp.pub.connMgr.RecordSuccess(node)
	return true, true, nil
}

// writableClient returns the node's client if the node accepts writes on topic. A node that does not is kept in
// failedNodes, so the rest of the batch does not try it again.
func (bp *batchPublisher) writableClient(ctx context.Context, node string, topic bus.Topic) (*client, error) {
	nodeClient, ok := bp.pub.connMgr.GetClient(node)
	if !ok {
		return nil, fmt.Errorf("failed to get client for node %s", node)
	}
	succeed, ce := bp.pub.checkWritable(ctx, node, topic)
	if succeed {
		return nodeClient, nil
	}
	if bp.failedNodes == nil {
		bp.failedNodes = make(map[string]*common.Error)
	}
	bp.failedNodes[node] = ce
	return nil, ce
}

// startStream registers the node's new stream for this batch, counts the batch as started, and returns the channel
// the stream's terminal result is collected from.
func (bp *batchPublisher) startStream(node string, ws writeStream) chan batchEvent {
	bp.streams[node] = ws
	var batchOp string
	var batchInfo nodeInfo
	if bp.topic != nil {
		batchOp = apidata.OperationOf(*bp.topic)
	}
	if bp.pub != nil {
		batchInfo = bp.pub.getNodeInfo(node)
	}
	if bp.hasMetrics() {
		bp.pub.metrics.totalBatchStarted.Inc(1, batchOp, ws.group, node, batchInfo.role, batchInfo.tier)
	}
	if bp.hasMigrationMetrics() {
		bp.pub.migrationMetrics.totalBatchStarted.Inc(1, batchOp, ws.group, node, batchInfo.role, batchInfo.tier)
	}
	// Buffer the one terminal result so cancellation cannot drop it before Close collects it.
	events := make(chan batchEvent, 1)
	bp.f.events = append(bp.f.events, events)
	return events
}

func (bp *batchPublisher) hasMetrics() bool {
	return bp.pub != nil && bp.pub.metrics != nil
}

func (bp *batchPublisher) hasMigrationMetrics() bool {
	return bp.pub != nil && bp.pub.migrationMetrics != nil
}

func (bp *batchPublisher) batchMetricMetadata(nodeName string) (operation string, info nodeInfo) {
	if bp.topic != nil {
		operation = apidata.OperationOf(*bp.topic)
	}
	if bp.pub != nil {
		info = bp.pub.getNodeInfo(nodeName)
	}
	return operation, info
}

func (bp *batchPublisher) observeBatchOpenDuration(nodeName string, stream writeStream, sealedAt time.Time) {
	if !stream.firstFrameSent || stream.firstFrameAt.IsZero() || sealedAt.Before(stream.firstFrameAt) {
		return
	}
	operation, info := bp.batchMetricMetadata(nodeName)
	durationSeconds := sealedAt.Sub(stream.firstFrameAt).Seconds()
	if bp.hasMetrics() && bp.pub.metrics.batchOpenDuration != nil {
		bp.pub.metrics.batchOpenDuration.Observe(durationSeconds, operation, stream.group, nodeName, info.role, info.tier)
	}
	if bp.hasMigrationMetrics() && bp.pub.migrationMetrics.batchOpenDuration != nil {
		bp.pub.migrationMetrics.batchOpenDuration.Observe(durationSeconds, operation, stream.group, nodeName, info.role, info.tier)
	}
}

func (bp *batchPublisher) observeBatchAdmissionDuration(nodeName, group string, duration time.Duration) {
	operation, info := bp.batchMetricMetadata(nodeName)
	if bp.hasMetrics() && bp.pub.metrics.batchAdmissionDuration != nil {
		bp.pub.metrics.batchAdmissionDuration.Observe(duration.Seconds(), operation, group, nodeName, info.role, info.tier)
	}
	if bp.hasMigrationMetrics() && bp.pub.migrationMetrics.batchAdmissionDuration != nil {
		bp.pub.migrationMetrics.batchAdmissionDuration.Observe(duration.Seconds(), operation, group, nodeName, info.role, info.tier)
	}
}

func (bp *batchPublisher) sealBatchStream(nodeName string, stream writeStream, sealedAt time.Time) {
	duration, ready, sealed := stream.timing.seal(sealedAt)
	if !sealed {
		return
	}
	if ready {
		bp.observeBatchAdmissionDuration(nodeName, stream.group, duration)
	}
	bp.observeBatchOpenDuration(nodeName, stream, sealedAt)
}

func (bp *batchPublisher) recordBatchTerminal(nodeName, group string, timing *batchTiming, terminalAt time.Time) bool {
	duration, ready, recorded := timing.recordTerminal(terminalAt)
	if ready {
		bp.observeBatchAdmissionDuration(nodeName, group, duration)
	}
	return recorded
}

func (bp *batchPublisher) recordBatchAdmissionTimeout(nodeName string, stream writeStream) {
	operation, info := bp.batchMetricMetadata(nodeName)
	if bp.hasMetrics() && bp.pub.metrics.batchAdmissionTimeoutTotal != nil {
		bp.pub.metrics.batchAdmissionTimeoutTotal.Inc(1, operation, stream.group, nodeName, info.role, info.tier)
	}
	if bp.hasMigrationMetrics() && bp.pub.migrationMetrics.batchAdmissionTimeoutTotal != nil {
		bp.pub.migrationMetrics.batchAdmissionTimeoutTotal.Inc(1, operation, stream.group, nodeName, info.role, info.tier)
	}
}

// listenBatchResponse receives the server response and records failover events and end-to-end failure metrics.
func (bp *batchPublisher) listenBatchResponse(ctx context.Context, s clusterv1.Service_SendClient, deferFn func(),
	bc chan batchEvent, curNode string, batchStart time.Time, group string, timing *batchTiming,
) {
	defer func() {
		bp.recordBatchTerminal(curNode, group, timing, time.Now())
		close(bc)
		deferFn()
	}()
	// ctx.Done() fires before any Recv; do NOT tick batch finished/latency here.
	select {
	case <-ctx.Done():
		bc <- batchEvent{n: curNode, contextErr: ctx.Err()}
		return
	default:
	}

	var topic bus.Topic
	if bp.topic != nil {
		topic = *bp.topic
	}
	operation := apidata.OperationOf(topic)
	var info nodeInfo
	if bp.pub != nil {
		info = bp.pub.getNodeInfo(curNode)
	}

	resp, errRecv := s.Recv()
	bp.recordBatchTerminal(curNode, group, timing, time.Now())
	if errRecv != nil {
		if bp.hasMetrics() {
			bp.pub.metrics.totalErr.Inc(1, operation, group, curNode, info.role, info.tier, sendErrReasonRecvError)
		}
		if bp.hasMigrationMetrics() {
			bp.pub.migrationMetrics.totalErr.Inc(1, operation, group, curNode, info.role, info.tier, sendErrReasonRecvError)
		}
		// A caller stopping its own request says nothing about the destination's health.
		// Use the caller context: the stream context also closes when the connection fails.
		if contextErr := ctx.Err(); contextErr != nil {
			bc <- batchEvent{n: curNode, contextErr: contextErr}
			return
		}
		if grpchelper.IsFailoverError(errRecv) {
			// Record circuit breaker failure before creating failover event
			if bp.pub != nil {
				bp.pub.connMgr.RecordFailure(curNode, errRecv)
			}
			bc <- batchEvent{n: curNode, e: common.NewErrorWithStatus(modelv1.Status_STATUS_INTERNAL_ERROR, errRecv.Error())}
		}
		return
	}
	if resp == nil || resp.Error == "" || resp.Status == modelv1.Status_STATUS_SUCCEED {
		if bp.hasMetrics() {
			bp.pub.metrics.totalBatchFinished.Inc(1, operation, group, curNode, info.role, info.tier)
			bp.pub.metrics.totalBatchLatency.Observe(time.Since(batchStart).Seconds(), operation, group, curNode, info.role, info.tier)
		}
		if bp.hasMigrationMetrics() {
			bp.pub.migrationMetrics.totalBatchFinished.Inc(1, operation, group, curNode, info.role, info.tier)
			bp.pub.migrationMetrics.totalBatchLatency.Observe(time.Since(batchStart).Seconds(), operation, group, curNode, info.role, info.tier)
		}
		return
	}
	if bp.hasMetrics() {
		bp.pub.metrics.totalErr.Inc(1, operation, group, curNode, info.role, info.tier, sendErrReasonServerRejected)
		bp.pub.metrics.totalBatchFinished.Inc(1, operation, group, curNode, info.role, info.tier)
		bp.pub.metrics.totalBatchLatency.Observe(time.Since(batchStart).Seconds(), operation, group, curNode, info.role, info.tier)
	}
	if bp.hasMigrationMetrics() {
		bp.pub.migrationMetrics.totalErr.Inc(1, operation, group, curNode, info.role, info.tier, sendErrReasonServerRejected)
		bp.pub.migrationMetrics.totalBatchFinished.Inc(1, operation, group, curNode, info.role, info.tier)
		bp.pub.migrationMetrics.totalBatchLatency.Observe(time.Since(batchStart).Seconds(), operation, group, curNode, info.role, info.tier)
	}
	ce := common.NewErrorWithStatus(resp.Status, resp.Error)
	// Only failover statuses trigger circuit-breaker accounting; other server-side
	// rejections (e.g. invalid argument) are surfaced to the caller but do not count
	// toward node health.
	if isFailoverStatus(resp.Status) && bp.pub != nil {
		bp.pub.connMgr.RecordFailure(curNode, ce)
	}
	// Always surface a batchEvent for any non-empty resp.Error so that Close() exposes
	// the rejection to the caller.
	bc <- batchEvent{n: curNode, e: ce}
}

func (bp *batchPublisher) Close() (cee map[string]*common.Error, err error) {
	for nodeName := range bp.streams {
		stream := bp.streams[nodeName]
		bp.sealBatchStream(nodeName, stream, time.Now())
		select {
		case <-stream.ctxDoneCh:
			// The stream is already over. Half-closing it after a caller cancellation can reach the
			// destination before gRPC resets the stream, and the destination then acknowledges the batch.
			continue
		default:
		}
		err = multierr.Append(err, stream.client.CloseSend())
	}
	if len(bp.streams) > 0 {
		admissionTimer := time.NewTimer(bp.timeout)
		defer admissionTimer.Stop()
		admissionTimedOut := false
		for nodeName := range bp.streams {
			select {
			case <-bp.streams[nodeName].ctxDoneCh:
			case <-admissionTimer.C:
				timedOutAt := time.Now()
				for pendingNodeName, pendingStream := range bp.streams {
					select {
					case <-pendingStream.ctxDoneCh:
						continue
					default:
					}
					timedOut := bp.recordBatchTerminal(pendingNodeName, pendingStream.group, pendingStream.timing, timedOutAt)
					if !timedOut {
						continue
					}
					bp.recordBatchAdmissionTimeout(pendingNodeName, pendingStream)
					if pendingStream.cancel != nil {
						pendingStream.cancel()
					}
				}
				admissionTimedOut = true
			}
			if admissionTimedOut {
				break
			}
		}
	}
	batchEvents := bp.f.get()
	if len(batchEvents) < 1 {
		return nil, err
	}
	cee = make(map[string]*common.Error, len(batchEvents))
	for n, be := range batchEvents {
		if be.contextErr != nil {
			err = multierr.Append(err, fmt.Errorf("batch for node %s: %w", n, be.contextErr))
		}
		if be.e != nil {
			cee[n] = be.e
		}
	}
	if len(cee) < 1 {
		return nil, err
	}
	if bp.pub.closer.AddRunning() {
		run.Go(context.Background(), "batch-failover", bp.pub.log, func(ctx context.Context) {
			defer bp.pub.closer.Done()
			for n, event := range batchEvents {
				if event.e == nil {
					continue
				}
				// Record circuit breaker failure before failover
				bp.pub.connMgr.RecordFailure(n, event.e)
				if bp.topic == nil {
					bp.pub.failover(ctx, n, event.e, apidata.TopicCommon)
					continue
				}
				bp.pub.failover(ctx, n, event.e, *bp.topic)
			}
		})
	}
	return cee, err
}

type batchEvent struct {
	e          *common.Error
	contextErr error
	n          string
}

type batchFuture struct {
	errNodes map[string]struct{}
	errors   map[string]batchEvent
	l        *logger.Logger
	events   []chan batchEvent
}

func (b *batchFuture) get() map[string]batchEvent {
	var wg sync.WaitGroup
	var mux sync.Mutex
	wg.Add(len(b.events))
	for _, e := range b.events {
		go func(e chan batchEvent, mux *sync.Mutex) {
			defer wg.Done()
			for evt := range e {
				func() {
					mux.Lock()
					defer mux.Unlock()
					if evt.e != nil {
						b.l.Error().Str("err_msg", evt.e.Error()).Str("code", modelv1.Status_name[int32(evt.e.Status())]).Msgf("node %s returns error", evt.n)
					}
					previous := b.errors[evt.n]
					evt.contextErr = multierr.Append(previous.contextErr, evt.contextErr)
					if evt.e == nil {
						evt.e = previous.e
					}
					b.errors[evt.n] = evt
				}()
			}
		}(e, &mux)
	}
	wg.Wait()
	mux.Lock()
	defer mux.Unlock()
	if len(b.errors) < 1 {
		return nil
	}
	result := make(map[string]batchEvent, len(b.errors))
	for k, v := range b.errors {
		result[k] = v
	}
	return result
}

func isFailoverStatus(s modelv1.Status) bool {
	return s == modelv1.Status_STATUS_DISK_FULL
}

// retrySend implements bounded retries for client streaming sends with exponential backoff and jitter.
func (bp *batchPublisher) retrySend(ctx context.Context, stream clusterv1.Service_SendClient, r *clusterv1.SendRequest, node string) error {
	var lastErr error
	start := time.Now()

	var topic bus.Topic
	if bp.topic != nil {
		topic = *bp.topic
	}
	operation := apidata.OperationOf(topic)
	var info nodeInfo
	if bp.pub != nil {
		info = bp.pub.getNodeInfo(node)
	}
	group := r.GetGroup()

	observeLatency := func() {
		if bp.hasMetrics() {
			bp.pub.metrics.totalLatency.Observe(time.Since(start).Seconds(), operation, group, node, info.role, info.tier)
		}
		if bp.hasMigrationMetrics() {
			bp.pub.migrationMetrics.totalLatency.Observe(time.Since(start).Seconds(), operation, group, node, info.role, info.tier)
		}
	}

	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		// Create per-attempt timeout context
		attemptCtx, cancel := context.WithTimeout(ctx, defaultPerRequestTimeout)

		// Check if parent context is canceled or stream context is done
		select {
		case <-ctx.Done():
			cancel()
			if bp.hasMetrics() {
				bp.pub.metrics.totalErr.Inc(1, operation, group, node, info.role, info.tier, sendErrReasonCanceled)
			}
			if bp.hasMigrationMetrics() {
				bp.pub.migrationMetrics.totalErr.Inc(1, operation, group, node, info.role, info.tier, sendErrReasonCanceled)
			}
			observeLatency()
			return ctx.Err()
		case <-stream.Context().Done():
			cancel()
			if bp.hasMetrics() {
				bp.pub.metrics.totalErr.Inc(1, operation, group, node, info.role, info.tier, sendErrReasonStreamCanceled)
			}
			if bp.hasMigrationMetrics() {
				bp.pub.migrationMetrics.totalErr.Inc(1, operation, group, node, info.role, info.tier, sendErrReasonStreamCanceled)
			}
			observeLatency()
			return stream.Context().Err()
		case <-attemptCtx.Done():
			cancel()
			if attempt == 0 {
				// First attempt timed out before we could even try
				lastErr = attemptCtx.Err()
				continue
			}
		default:
		}

		// Attempt to send
		sendErr := stream.Send(r)
		cancel()

		if sendErr == nil {
			if bp.hasMetrics() {
				bp.pub.metrics.totalStarted.Inc(1, operation, group, node, info.role, info.tier)
				bp.pub.metrics.totalFinished.Inc(1, operation, group, node, info.role, info.tier)
			}
			if bp.hasMigrationMetrics() {
				bp.pub.migrationMetrics.totalStarted.Inc(1, operation, group, node, info.role, info.tier)
				bp.pub.migrationMetrics.totalFinished.Inc(1, operation, group, node, info.role, info.tier)
			}
			// Success writing to the local stream; end-to-end ack is observed in listenBatchResponse.
			observeLatency()
			return nil
		}

		lastErr = sendErr

		// Check if error is retryable
		if !grpchelper.IsTransientError(sendErr) {
			// Non-transient error, don't retry
			if bp.hasMetrics() {
				bp.pub.metrics.totalErr.Inc(1, operation, group, node, info.role, info.tier, sendErrReasonNonTransient)
			}
			if bp.hasMigrationMetrics() {
				bp.pub.migrationMetrics.totalErr.Inc(1, operation, group, node, info.role, info.tier, sendErrReasonNonTransient)
			}
			observeLatency()
			return sendErr
		}

		// If this was the last attempt, don't sleep
		if attempt >= defaultMaxRetries {
			break
		}

		// Calculate backoff with jitter
		backoff := grpchelper.JitteredBackoff(defaultBackoffBase, defaultBackoffMax, attempt, grpchelper.DefaultJitterFactor)

		// Sleep with backoff, but respect context cancellation
		select {
		case <-time.After(backoff):
			// Continue to next attempt
		case <-ctx.Done():
			if bp.hasMetrics() {
				bp.pub.metrics.totalErr.Inc(1, operation, group, node, info.role, info.tier, sendErrReasonCanceled)
			}
			if bp.hasMigrationMetrics() {
				bp.pub.migrationMetrics.totalErr.Inc(1, operation, group, node, info.role, info.tier, sendErrReasonCanceled)
			}
			observeLatency()
			return ctx.Err()
		case <-stream.Context().Done():
			if bp.hasMetrics() {
				bp.pub.metrics.totalErr.Inc(1, operation, group, node, info.role, info.tier, sendErrReasonStreamCanceled)
			}
			if bp.hasMigrationMetrics() {
				bp.pub.migrationMetrics.totalErr.Inc(1, operation, group, node, info.role, info.tier, sendErrReasonStreamCanceled)
			}
			observeLatency()
			return stream.Context().Err()
		}
	}

	// All retries exhausted
	if bp.hasMetrics() {
		bp.pub.metrics.totalErr.Inc(1, operation, group, node, info.role, info.tier, sendErrReasonRetryExhausted)
	}
	if bp.hasMigrationMetrics() {
		bp.pub.migrationMetrics.totalErr.Inc(1, operation, group, node, info.role, info.tier, sendErrReasonRetryExhausted)
	}
	observeLatency()
	return fmt.Errorf("retry exhausted for node %s after %d attempts, last error: %w", node, defaultMaxRetries+1, lastErr)
}
