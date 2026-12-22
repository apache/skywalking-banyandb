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

package grpc

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/accesslog"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/convert"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/ql"
	"github.com/apache/skywalking-banyandb/pkg/query/vectorized"
	vmeasure "github.com/apache/skywalking-banyandb/pkg/query/vectorized/measure"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

type measureTagFamilySpec struct {
	*measurev1.TagFamilySpec
}

func (m measureTagFamilySpec) GetName() string {
	return m.TagFamilySpec.GetName()
}

func (m measureTagFamilySpec) GetTagNames() []string {
	return m.TagFamilySpec.GetTagNames()
}

type measureService struct {
	measurev1.UnimplementedMeasureServiceServer
	ingestionAccessLog accesslog.Log
	queryAccessLog     accesslog.Log
	pipeline           queue.Client
	broadcaster        queue.Client
	*discoveryService
	l               *logger.Logger
	metrics         *metrics
	queryBudget     *protector.QueryBudget
	protector       protector.Memory
	writeConfig     *writeSessionConfig
	writeTimeout    time.Duration
	maxWaitDuration time.Duration
	// sendTimeout bounds one blocked Send of StreamQuery. Zero selects the default.
	sendTimeout time.Duration
}

func (ms *measureService) setLogger(log *logger.Logger) {
	ms.l = log
}

func (ms *measureService) activeIngestionAccessLog(root string, sampled bool) (err error) {
	if ms.ingestionAccessLog, err = accesslog.
		NewFileLog(root, "measure-ingest-%s", 10*time.Minute, ms.log, sampled); err != nil {
		return err
	}
	return nil
}

func (ms *measureService) activeQueryAccessLog(root string, sampled bool) (err error) {
	if ms.queryAccessLog, err = accesslog.
		NewFileLog(root, "measure-query-%s", 10*time.Minute, ms.log, sampled); err != nil {
		return err
	}
	return nil
}

// measureResponseSender receives the responses of a measure Write stream.
type measureResponseSender interface {
	Send(*measurev1.WriteResponse) error
}

// measureSessionSender queues responses on a write session instead of writing them to the stream.
type measureSessionSender struct {
	session *writeSession
}

func (t measureSessionSender) Send(resp *measurev1.WriteResponse) error {
	t.session.Reply(writeReply{metadata: resp.GetMetadata(), id: resp.GetMessageId(), status: resp.GetStatusCode()})
	return nil
}

func (ms *measureService) memoryHigh() bool {
	return ms.protector != nil && ms.protector.State() == protector.StateHigh
}

type measureRecv struct {
	req *measurev1.WriteRequest
	err error
}

func (ms *measureService) Write(measure measurev1.MeasureService_WriteServer) error {
	ms.metrics.totalStreamStarted.Inc(1, "measure", "write")
	start := time.Now()
	var cfg writeSessionConfig
	if ms.writeConfig != nil {
		cfg = *ms.writeConfig
	}
	session := newWriteSession(measure.Context(), cfg, writeSessionDeps{
		newPublisher: func() queue.BatchPublisher { return ms.pipeline.NewBatchPublisher(ms.writeTimeout) },
		send:         func(reply writeReply) error { return ms.sendResponse(measure, reply) },
		memoryHigh:   ms.memoryHigh,
		release:      ms.groupRepo.releaseRequest,
		log:          ms.l,
		metrics:      ms.metrics,
		service:      "measure",
		topic:        data.TopicMeasureWrite,
	})
	requestCount := 0
	err := ms.receiveWrites(measure, session, &requestCount)
	finishErr := session.Finish()
	if err == nil {
		err = finishErr
	}
	if dl := ms.l.Debug(); dl.Enabled() {
		dl.Int("total_requests", requestCount).Msg("completed measure write stream")
	}
	recordWriteStreamErr(ms.metrics, "measure", err, finishErr)
	ms.metrics.totalStreamFinished.Inc(1, "measure", "write")
	ms.metrics.totalStreamLatency.Inc(time.Since(start).Seconds(), "measure", "write")
	return err
}

// receiveWrites reads the client's rows into the session until the client half-closes (nil), the stream breaks,
// or the session fails. Rows are validated and routed here; their acknowledgement is the session's business.
func (ms *measureService) receiveWrites(measure measurev1.MeasureService_WriteServer, session *writeSession, requestCount *int) error {
	ctx := measure.Context()
	recvCh := make(chan measureRecv)
	stop := make(chan struct{})
	defer close(stop)
	// Recv runs on its own goroutine so that a session failure ends the stream even when the client is idle.
	run.Go(ctx, "measure-write-recv", ms.l, func(context.Context) {
		for {
			req, err := measure.Recv()
			select {
			case recvCh <- measureRecv{req: req, err: err}:
			case <-stop:
				return
			}
			if err != nil {
				return
			}
		}
	})
	sender := measureSessionSender{session: session}

	var metadata *commonv1.Metadata
	var spec *measurev1.DataPointSpec
	var specEntityLocator *specLocator
	var specShardingKeyLocator *specLocator
	var epoch uint64
	isFirstRequest := true

	for {
		var in measureRecv
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-session.Fatal():
			return session.Err()
		case in = <-recvCh:
		}
		writeRequest, err := in.req, in.err
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			if status.Code(err) != codes.Canceled && status.Code(err) != codes.DeadlineExceeded {
				ms.l.Error().Err(err).Stringer("written", writeRequest).Msg("failed to receive message")
			}
			return err
		}

		if writeRequest.GetMetadata() != nil {
			// Clients may repeat the metadata on every message; only a different target starts a new batch.
			if metadata == nil || !proto.Equal(metadata, writeRequest.GetMetadata()) {
				epoch++
			}
			metadata = writeRequest.GetMetadata()
		} else if isFirstRequest {
			ms.l.Error().Msg("metadata is required for the first request of gRPC stream")
			ms.sendReply(nil, modelv1.Status_STATUS_METADATA_REQUIRED, writeRequest.GetMessageId(), sender)
			return errors.New("metadata is required for the first request of gRPC stream")
		}
		isFirstRequest = false
		if writeRequest.GetDataPointSpec() != nil {
			if !proto.Equal(spec, writeRequest.GetDataPointSpec()) {
				epoch++
			}
			spec = writeRequest.GetDataPointSpec()
			specEntityLocator, specShardingKeyLocator = ms.buildSpecLocators(metadata, spec)
		}

		*requestCount++
		ms.metrics.totalStreamMsgReceived.Inc(1, metadata.Group, "measure", "write")

		if acquireErr := ms.groupRepo.acquireRequest(metadata.Group); acquireErr != nil {
			ms.sendReply(metadata, modelv1.Status_STATUS_INTERNAL_ERROR, writeRequest.GetMessageId(), sender)
			continue
		}

		if ms.validateWriteRequest(writeRequest, metadata, sender) != modelv1.Status_STATUS_SUCCEED {
			ms.groupRepo.releaseRequest(metadata.Group)
			continue
		}

		tagValues, shardID, err := ms.navigateWithRetry(writeRequest, metadata, specEntityLocator, specShardingKeyLocator)
		if err != nil {
			ms.l.Error().Err(err).RawJSON("written", logger.Proto(writeRequest)).Msg("failed to navigate to the write target")
			ms.sendReply(metadata, modelv1.Status_STATUS_INTERNAL_ERROR, writeRequest.GetMessageId(), sender)
			ms.groupRepo.releaseRequest(metadata.Group)
			continue
		}

		if writeRequest.DataPoint.Version == 0 {
			if writeRequest.MessageId == 0 {
				writeRequest.MessageId = uint64(time.Now().UnixNano())
			}
			writeRequest.DataPoint.Version = int64(writeRequest.MessageId)
		}

		if ms.ingestionAccessLog != nil {
			if errAccessLog := ms.ingestionAccessLog.Write(writeRequest); errAccessLog != nil {
				ms.l.Error().Err(errAccessLog).RawJSON("written", logger.Proto(writeRequest)).Msg("failed to write access log")
			}
		}

		if err = ms.appendRow(session, writeRequest, metadata, spec, shardID, tagValues, epoch); err != nil {
			ms.groupRepo.releaseRequest(metadata.Group)
			if !errors.Is(err, errWriteRowRejected) {
				return err
			}
			ms.l.Error().Err(err).RawJSON("written", logger.Proto(writeRequest)).Msg("failed to publish the write request")
			ms.sendReply(metadata, modelv1.Status_STATUS_INTERNAL_ERROR, writeRequest.GetMessageId(), sender)
		}
	}
}

// appendRow locates the row's node and appends it to that node's open batch. A nil error means the session owns
// the row and will release its group request when the batch is acknowledged. A rejection that concerns only this
// row wraps errWriteRowRejected; any other error means the session has failed or the stream is gone.
func (ms *measureService) appendRow(session *writeSession, writeRequest *measurev1.WriteRequest, metadata *commonv1.Metadata,
	spec *measurev1.DataPointSpec, shardID common.ShardID, tagValues pbv1.EntityValues, epoch uint64,
) error {
	nodeID, err := ms.nodeRegistry.Locate(metadata.GetGroup(), metadata.GetName(), uint32(shardID), 0)
	if err != nil {
		return fmt.Errorf("%w: %w", errWriteRowRejected, err)
	}
	err = session.Append(nodeID, metadata.GetGroup(), epoch, writeAck{metadata: metadata, id: writeRequest.GetMessageId()},
		func(first bool) ([]byte, error) {
			request := &measurev1.WriteRequest{
				MessageId: writeRequest.GetMessageId(),
				DataPoint: writeRequest.GetDataPoint(),
			}
			if first {
				request.Metadata = metadata
				request.DataPointSpec = spec
			}
			return proto.Marshal(&measurev1.InternalWriteRequest{
				Request:      request,
				ShardId:      uint32(shardID),
				EntityValues: tagValues[1:].Encode(),
			})
		})
	if errors.Is(err, errWriteRowSerialize) {
		return fmt.Errorf("%w: %w", errWriteRowRejected, err)
	}
	return err
}

func (ms *measureService) buildSpecLocators(metadata *commonv1.Metadata, spec *measurev1.DataPointSpec) (*specLocator, *specLocator) {
	if spec == nil {
		return nil, nil
	}
	id := getID(metadata)
	measure, ok := ms.entityRepo.getMeasure(id)
	if !ok {
		return nil, nil
	}
	specFamilies := make([]tagFamilySpec, len(spec.GetTagFamilySpec()))
	for i, f := range spec.GetTagFamilySpec() {
		specFamilies[i] = measureTagFamilySpec{f}
	}
	entityLocator := newSpecLocator(measure.GetTagFamilies(), measure.GetEntity().GetTagNames(), specFamilies)
	var shardingKeyLocator *specLocator
	shardingKey := measure.GetShardingKey()
	if shardingKey != nil && len(shardingKey.GetTagNames()) > 0 {
		shardingKeyLocator = newSpecLocator(measure.GetTagFamilies(), shardingKey.GetTagNames(), specFamilies)
	}
	return entityLocator, shardingKeyLocator
}

func (ms *measureService) validateWriteRequest(writeRequest *measurev1.WriteRequest,
	metadata *commonv1.Metadata, measure measureResponseSender,
) modelv1.Status {
	if errTime := timestamp.CheckPb(writeRequest.DataPoint.Timestamp); errTime != nil {
		ms.l.Error().Err(errTime).Stringer("written", writeRequest).Msg("the data point time is invalid")
		ms.sendReply(metadata, modelv1.Status_STATUS_INVALID_TIMESTAMP, writeRequest.GetMessageId(), measure)
		return modelv1.Status_STATUS_INVALID_TIMESTAMP
	}

	if metadata.ModRevision > 0 {
		id := getID(metadata)
		measureCache, existed := ms.entityRepo.getLocator(id)
		if !existed {
			ms.l.Error().Stringer("written", writeRequest).Msg("measure schema not found")
			ms.sendReply(metadata, modelv1.Status_STATUS_NOT_FOUND, writeRequest.GetMessageId(), measure)
			return modelv1.Status_STATUS_NOT_FOUND
		}
		// Read the cache revision from the per-node NodeRepoRegistry — the
		// same view AwaitRevisionApplied / AwaitSchemaApplied consult — so the
		// gate's verdict is in lockstep with the barrier on this node and the
		// data-node executor cannot miss a key the gate just certified. The
		// locator's ModRevision is the legacy fallback for fixtures where the
		// metadata service does not implement metadata.Service.
		reg := schemaRevisionRegistry(ms.metadataRepo)
		clientRev := metadata.ModRevision
		cacheRev := resolveSchemaRevision(reg, schema.KindMeasure, metadata.GetGroup(), metadata.GetName(), measureCache.ModRevision)
		if clientRev < cacheRev {
			ms.l.Error().Stringer("written", writeRequest).Msg("the measure schema is expired")
			ms.metrics.emitStatusExpired(rpcLabelMeasureWrite, metadata.GetGroup())
			ms.sendReply(metadata, modelv1.Status_STATUS_EXPIRED_SCHEMA, writeRequest.GetMessageId(), measure)
			return modelv1.Status_STATUS_EXPIRED_SCHEMA
		}
		if clientRev > cacheRev {
			reached := awaitRevisionReached(func() int64 {
				fallback := int64(0)
				if loc, ok := ms.entityRepo.getLocator(id); ok {
					fallback = loc.ModRevision
				}
				return resolveSchemaRevision(reg, schema.KindMeasure, metadata.GetGroup(), metadata.GetName(), fallback)
			}, clientRev, ms.maxWaitDuration)
			if !reached {
				ms.metrics.emitStatusNotAppliedTimeout(rpcLabelMeasureWrite, metadata.GetGroup())
				ms.sendReply(metadata, modelv1.Status_STATUS_SCHEMA_NOT_APPLIED, writeRequest.GetMessageId(), measure)
				return modelv1.Status_STATUS_SCHEMA_NOT_APPLIED
			}
		}
	}

	return modelv1.Status_STATUS_SUCCEED
}

func (ms *measureService) navigateWithRetry(writeRequest *measurev1.WriteRequest, metadata *commonv1.Metadata,
	specEntityLocator *specLocator, specShardingKeyLocator *specLocator,
) (tagValues pbv1.EntityValues, shardID common.ShardID, err error) {
	if ms.maxWaitDuration > 0 {
		retryInterval := 10 * time.Millisecond
		startTime := time.Now()
		for {
			tagValues, shardID, err = ms.navigate(metadata, writeRequest, specEntityLocator, specShardingKeyLocator)
			if err == nil || !errors.Is(err, errNotExist) || time.Since(startTime) > ms.maxWaitDuration {
				return
			}
			time.Sleep(retryInterval)
			retryInterval = time.Duration(float64(retryInterval) * 1.5)
			if retryInterval > time.Second {
				retryInterval = time.Second
			}
		}
	}
	return ms.navigate(metadata, writeRequest, specEntityLocator, specShardingKeyLocator)
}

func (ms *measureService) navigate(metadata *commonv1.Metadata, writeRequest *measurev1.WriteRequest,
	specEntityLocator *specLocator, specShardingKeyLocator *specLocator,
) (pbv1.EntityValues, common.ShardID, error) {
	tagFamilies := writeRequest.GetDataPoint().GetTagFamilies()
	return ms.navigateByLocator(metadata, tagFamilies, specEntityLocator, specShardingKeyLocator)
}

func (ms *measureService) sendReply(metadata *commonv1.Metadata, status modelv1.Status, messageID uint64, sender measureResponseSender) {
	if metadata == nil {
		ms.l.Error().Stringer("status", status).Msg("metadata is nil, cannot send reply")
		return
	}
	if errResp := sender.Send(&measurev1.WriteResponse{Metadata: metadata, Status: status.String(), StatusCode: status, MessageId: messageID}); errResp != nil {
		if dl := ms.l.Debug(); dl.Enabled() {
			dl.Err(errResp).Msg("failed to queue measure write response")
		}
	}
}

// sendResponse writes one queued response to the client. It runs on the write session's sender goroutine only.
func (ms *measureService) sendResponse(measure measurev1.MeasureService_WriteServer, reply writeReply) error {
	group := reply.metadata.GetGroup()
	if reply.status != modelv1.Status_STATUS_SUCCEED {
		ms.metrics.totalStreamMsgReceivedErr.Inc(1, group, "measure", "write")
	}
	ms.metrics.totalStreamMsgSent.Inc(1, group, "measure", "write")
	errResp := measure.Send(&measurev1.WriteResponse{
		Metadata:     reply.metadata,
		MessageId:    reply.id,
		Status:       reply.status.String(),
		StatusCode:   reply.status,
		RetryAfterMs: reply.retryAfterMs,
	})
	if errResp != nil {
		if dl := ms.l.Debug(); dl.Enabled() {
			dl.Err(errResp).Msg("failed to send measure write response")
		}
		ms.metrics.totalStreamMsgSentErr.Inc(1, group, "measure", "write")
	}
	return errResp
}

var emptyMeasureQueryResponse = &measurev1.QueryResponse{DataPoints: make([]*measurev1.DataPoint, 0)}

func (ms *measureService) Query(ctx context.Context, req *measurev1.QueryRequest) (*measurev1.QueryResponse, error) {
	return ms.query(ctx, req, false)
}

// query shares admission, lifecycle gates and response accounting across both callers.
func (ms *measureService) query(ctx context.Context, req *measurev1.QueryRequest, batches bool) (resp *measurev1.QueryResponse, err error) {
	return ms.queryWithRawPlan(ctx, req, batches, nil, false)
}

func (ms *measureService) queryWithRawPlan(ctx context.Context, req *measurev1.QueryRequest,
	batches bool, rawPlan *ql.RawPlan, fromQL bool,
) (resp *measurev1.QueryResponse, err error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "query request is nil")
	}
	budget := ms.queryBudget
	if budget == nil {
		budget = protector.QueryBudgetFor(nil)
	}
	// Admit a scan to preserve historical measure limit and offset semantics.
	ctx, release, admissionErr := budget.AdmitMeasureContext(ctx)
	if admissionErr != nil {
		return nil, queryStatus(admissionErr)
	}
	defer release()
	ctx = vectorized.WithQueryMemoryScope(ctx)
	defer func() { err = queryStatus(err) }()
	return ms.executeQueryWithRawPlan(ctx, req, batches, rawPlan, fromQL)
}

// finalizeMeasureResponse runs after trace assembly and before query metrics.
func finalizeMeasureResponse(ctx context.Context, resp **measurev1.QueryResponse, queryErr *error) {
	if *queryErr != nil {
		return
	}
	release, err := vectorized.ReserveResponseEncoding(ctx, *resp)
	defer release()
	if err != nil {
		*resp = nil
		*queryErr = err
	}
}

func (ms *measureService) executeQueryWithRawPlan(ctx context.Context, req *measurev1.QueryRequest,
	batches bool, rawPlan *ql.RawPlan, fromQL bool,
) (resp *measurev1.QueryResponse, err error) {
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	releaseGroups, acquireErr := ms.groupRepo.acquireGroups(req.Groups)
	if acquireErr != nil {
		return nil, acquireErr
	}
	defer releaseGroups()
	for _, g := range req.Groups {
		ms.metrics.totalStarted.Inc(1, g, "measure", "query")
	}
	start := time.Now()
	defer func() {
		duration := time.Since(start)
		for _, g := range req.Groups {
			ms.metrics.totalFinished.Inc(1, g, "measure", "query")
			if err != nil {
				ms.metrics.totalErr.Inc(1, g, "measure", "query")
			}
			ms.metrics.totalLatency.Inc(duration.Seconds(), g, "measure", "query")
		}
		// Log query with timing information at the end
		if ms.queryAccessLog != nil {
			if errAccessLog := ms.queryAccessLog.WriteQuery("measure", start, duration, req, err); errAccessLog != nil {
				ms.l.Error().Err(errAccessLog).Msg("query access log error")
			}
		}
	}()
	defer finalizeMeasureResponse(ctx, &resp, &err)
	if err = timestamp.CheckTimeRange(req.GetTimeRange()); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v is invalid :%s", req.GetTimeRange(), err)
	}
	now := time.Now()
	var tracer *query.Tracer
	var span *query.Span
	if req.Trace {
		tracer, _ = query.NewTracer(ctx, now.Format(time.RFC3339Nano))
		span, _ = tracer.StartSpan(ctx, "measure-grpc")
		span.Tag("request", convert.BytesToString(logger.Proto(req)))
		defer func() {
			if err != nil {
				span.Error(err)
				span.Stop()
			} else {
				span.Tagf("response_data_point_count", "%d", len(resp.GetDataPoints()))
				span.AddSubTrace(resp.Trace)
				span.Stop()
				resp.Trace = tracer.ToProto()
			}
		}()
	}
	defer finalizeEmptyQLCountDistinct(ctx, req, &resp, &err, fromQL, rawPlan)
	gatedStatuses, shortCircuit := ms.gateQuery(req, rpcLabelMeasureQuery)
	if shortCircuit {
		return &measurev1.QueryResponse{GroupStatuses: gatedStatuses}, nil
	}
	if ms.applyClamp(req) {
		return emptyPlannedMeasure(ctx, gatedStatuses, rawPlan)
	}
	if isEmptyRawQuery(rawPlan) {
		return emptyPlannedMeasure(ctx, gatedStatuses, rawPlan)
	}
	if ms.canUseNativeAggregate(req, rawPlan) {
		return ms.executeNativeAggregate(ctx, req, gatedStatuses, rawPlan)
	}
	var payload any = req
	if batches {
		payload = measureBatchRequest(req, rawPlan)
	}
	feat, err := ms.broadcaster.Publish(ctx, data.TopicMeasureQuery, bus.NewMessage(bus.MessageID(now.UnixNano()), payload))
	if err != nil {
		return nil, err
	}
	msg, err := feat.Get()
	if err != nil {
		if errors.Is(err, io.EOF) {
			if rawPlan != nil && rawPlan.Aggregate != nil {
				return emptyPlannedMeasure(ctx, gatedStatuses, rawPlan)
			}
			return emptyMeasureQueryResponse, nil
		}
		return nil, err
	}
	resp, err = measureQueryResponseWithPlan(ctx, msg.Data(), gatedStatuses, rawPlan)
	return resp, err
}

// gateQuery gates req on the schema revisions of its groups and records the statuses under rpcLabel.
func (ms *measureService) gateQuery(req *measurev1.QueryRequest, rpcLabel string) (map[string]modelv1.Status, bool) {
	gatedStatuses, shortCircuit := checkQueryGate(req.Groups, req.Name, req.GroupModRevisions, ms.gateRevision(), ms.maxWaitDuration)
	recordQueryGateStatuses(ms.metrics, rpcLabel, gatedStatuses)
	return gatedStatuses, shortCircuit
}

// gateRevision resolves the schema revision of a measure for the query gate.
func (ms *measureService) gateRevision() func(name, group string) (int64, bool) {
	registry := schemaRevisionRegistry(ms.metadataRepo)
	return func(name, group string) (int64, bool) {
		locator, found := ms.entityRepo.getLocator(identity{name: name, group: group})
		return resolveQueryGateRevision(registry, schema.KindMeasure, group, name, locator.ModRevision, found)
	}
}

// applyClamp moves the begin of req's time range up to the creation of its measures, and reports whether that
// leaves the range empty.
func (ms *measureService) applyClamp(req *measurev1.QueryRequest) bool {
	// Gate the clamp on the same opt-in trigger as the query gate (GroupModRevisions
	// non-empty). Schema-aware clients that pass per-group revisions also accept
	// pre-creation filtering; legacy clients that omit GroupModRevisions retain the
	// pre-Step-1.6 behavior where data with timestamps preceding CreatedAt is still
	// returned. This keeps backward compatibility for fixtures that write historical
	// data into a freshly-created measure.
	if req.TimeRange != nil && len(req.GroupModRevisions) > 0 {
		createdAts := make([]time.Time, 0, len(req.Groups))
		for _, group := range req.Groups {
			measureEntity, measureOK := ms.entityRepo.getMeasure(identity{name: req.Name, group: group})
			if measureOK && measureEntity.GetCreatedAt() != nil {
				createdAts = append(createdAts, measureEntity.GetCreatedAt().AsTime())
			}
		}
		endTime := time.Time{}
		if req.TimeRange.GetEnd() != nil {
			endTime = req.TimeRange.GetEnd().AsTime()
		}
		originalBegin := req.TimeRange.GetBegin().AsTime()
		newBegin, rangeEmpty := clampTimeRangeBegin(originalBegin, endTime, createdAts)
		if rangeEmpty {
			return true
		}
		if newBegin != originalBegin {
			req.TimeRange.Begin = timestamppb.New(newBegin)
		}
	}
	return false
}

func measureQueryResponse(ctx context.Context, data any, gatedStatuses map[string]modelv1.Status) (*measurev1.QueryResponse, error) {
	switch result := data.(type) {
	case vmeasure.BatchQueryResult:
		resp, err := collectMeasureBatches(ctx, result)
		if err != nil {
			return nil, queryStatus(err)
		}
		resp.GroupStatuses = gatedStatuses
		return resp, nil
	case *measurev1.QueryResponse:
		if len(gatedStatuses) > 0 {
			result.GroupStatuses = gatedStatuses
		}
		return result, nil
	case *common.Error:
		return nil, dataNodeQueryError(result)
	case error:
		return nil, queryStatus(result)
	}
	return nil, nil
}

// collectMeasureBatches serializes only final egress rows after NativeScan consumes batches.
func collectMeasureBatches(ctx context.Context, result vmeasure.BatchQueryResult) (_ *measurev1.QueryResponse, err error) {
	scan := ql.NewNativeScan(result)
	defer func() {
		if closeErr := scan.Close(); err == nil {
			err = closeErr
		}
	}()
	resp := &measurev1.QueryResponse{}
	if err = forEachDataPoint(ctx, result, scan, func(point *measurev1.DataPoint) error {
		resp.DataPoints = append(resp.DataPoints, point)
		return nil
	}); err != nil {
		return nil, err
	}
	resp.Trace = result.QueryTrace()
	return resp, nil
}

// forEachDataPoint reads the data points of result through scan and hands each to emit. The iterator is closed when
// it returns, so the query trace of result is complete.
func forEachDataPoint(ctx context.Context, result vmeasure.BatchQueryResult, scan vectorized.PullOperator,
	emit func(*measurev1.DataPoint) error,
) (err error) {
	iter, err := result.NativeIteratorFrom(ctx, scan)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := iter.Close(); err == nil {
			err = closeErr
		}
	}()
	for iter.Next() {
		if err = ctx.Err(); err != nil {
			return err
		}
		current := iter.Current()
		if len(current) == 0 {
			continue
		}
		if err = emit(current[0].GetDataPoint()); err != nil {
			return err
		}
	}
	if errIterator, ok := iter.(interface{ Err() error }); ok {
		if err = errIterator.Err(); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (ms *measureService) TopN(ctx context.Context, topNRequest *measurev1.TopNRequest) (resp *measurev1.TopNResponse, err error) {
	releaseGroups, acquireErr := ms.groupRepo.acquireGroups(topNRequest.GetGroups())
	if acquireErr != nil {
		return nil, acquireErr
	}
	defer releaseGroups()
	for _, g := range topNRequest.GetGroups() {
		ms.metrics.totalStarted.Inc(1, g, "topn", "query")
	}
	start := time.Now()
	defer func() {
		duration := time.Since(start)
		for _, g := range topNRequest.GetGroups() {
			ms.metrics.totalFinished.Inc(1, g, "topn", "query")
			if err != nil {
				ms.metrics.totalErr.Inc(1, g, "topn", "query")
			}
			ms.metrics.totalLatency.Inc(duration.Seconds(), g, "topn", "query")
		}
		// Log query with timing information at the end
		if ms.queryAccessLog != nil {
			if errAccessLog := ms.queryAccessLog.WriteQuery("measure", start, duration, topNRequest, err); errAccessLog != nil {
				ms.l.Error().Err(errAccessLog).Msg("query access log error")
			}
		}
	}()
	if err = timestamp.CheckTimeRange(topNRequest.GetTimeRange()); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v is invalid :%s", topNRequest.GetTimeRange(), err)
	}
	now := time.Now()
	var topNTracer *query.Tracer
	var topNSpan *query.Span
	var responseListCount int
	if topNRequest.Trace {
		topNTracer, _ = query.NewTracer(ctx, now.Format(time.RFC3339Nano))
		topNSpan, _ = topNTracer.StartSpan(ctx, "topn-grpc")
		topNSpan.Tag("request", convert.BytesToString(logger.Proto(topNRequest)))
		defer func() {
			if err != nil {
				topNSpan.Error(err)
			} else {
				topNSpan.Tagf("response_list_count", "%d", responseListCount)
				topNSpan.AddSubTrace(resp.Trace)
				resp.Trace = topNTracer.ToProto()
			}
			topNSpan.Stop()
		}()
	}
	message := bus.NewMessage(bus.MessageID(now.UnixNano()), topNRequest)
	feat, errQuery := ms.broadcaster.Publish(ctx, data.TopicTopNQuery, message)
	if errQuery != nil {
		return nil, errQuery
	}
	msg, errFeat := feat.Get()
	if errFeat != nil {
		return nil, errFeat
	}
	data := msg.Data()
	switch d := data.(type) {
	case *measurev1.TopNResponse:
		responseListCount = len(d.Lists)
		return d, nil
	case *common.Error:
		return nil, dataNodeQueryError(d)
	}
	return nil, nil
}

func (ms *measureService) closeIngestionAccessLog() {
	closeAccessLog(ms.ingestionAccessLog)
}

func (ms *measureService) closeQueryAccessLog() {
	closeAccessLog(ms.queryAccessLog)
}
