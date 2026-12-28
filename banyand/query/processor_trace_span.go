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
	"io"
	"runtime/debug"

	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/banyand/trace"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	logical_trace "github.com/apache/skywalking-banyandb/pkg/query/logical/trace"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

var _ bus.StreamListener = (*traceSpanQueryProcessor)(nil)

// traceSpanQueryProcessor serves data.TopicTraceSpanQuery: the spans of one exactly identified trace, read block by
// block and sent as native READY, BATCH and END_TRACE records. It never assembles the whole trace.
type traceSpanQueryProcessor struct {
	traceService trace.Service
	*queryService
	*bus.UnImplementedHealthyListener
}

// RevStream implements bus.StreamListener. It admits and validates the request, sends READY, then forwards the batches
// of each requested group in request order and ends with one END_TRACE.
func (p *traceSpanQueryProcessor) RevStream(ctx context.Context, message bus.Message, sink bus.Sink) (err error) {
	req, ok := message.Data().(*tracev1.QueryRequest)
	if !ok {
		return errors.New("invalid event data type")
	}
	budget := p.queryBudget
	if budget == nil {
		budget = protector.QueryBudgetFor(nil)
	}
	admittedCtx, release, admissionErr := budget.AdmitRequestContext(ctx, 1, 0, 20)
	if admissionErr != nil {
		return streamFailure(fmt.Errorf("query admission failed: %w", admissionErr))
	}
	defer release()
	defer func() {
		if r := recover(); r != nil {
			p.log.Error().Interface("err", r).RawJSON("req", logger.Proto(req)).Str("stack", string(debug.Stack())).Msg("panic")
			err = fmt.Errorf("trace span query panicked: %v", r)
		}
	}()
	scanCtx, clock := query.WithScanClock(admittedCtx)
	if execErr := p.execute(scanCtx, message.ID(), req, pausingSink{Sink: sink, clock: clock}); execErr != nil {
		if clock.Expired() && admittedCtx.Err() == nil {
			execErr = fmt.Errorf("trace span scan timed out: %w: %w", context.DeadlineExceeded, execErr)
		}
		return streamFailure(execErr)
	}
	return nil
}

// spanQueryGroup is one requested group the span stream reads.
type spanQueryGroup struct {
	querier trace.SpanQuerier
	name    string
}

func (p *traceSpanQueryProcessor) execute(ctx context.Context, id bus.MessageID, req *tracev1.QueryRequest, sink bus.Sink) error {
	groups, spec, columns, err := p.plan(req)
	if err != nil {
		return executor.InvalidQuery(err)
	}
	if err = sendSpanReady(ctx, id, &data.TraceSpanReady{
		Version:     data.TraceSpanProtocolVersion,
		TraceID:     spec.TraceID,
		ExcludeSpan: spec.ExcludeSpan,
		Columns:     columns,
	}, sink); err != nil {
		return err
	}
	limits := bus.ChunkLimitsFrom(ctx)
	opts := model.TraceSpanQueryOptions{
		Name:          req.GetName(),
		TraceID:       spec.TraceID,
		TimeRange:     &spec.TimeRange,
		Tags:          spec.Tags,
		ExcludeSpan:   spec.ExcludeSpan,
		MaxBatchBytes: limits.MaxBytes,
		MaxBatchRows:  int(limits.MaxRows),
	}
	var spans, batches uint64
	for _, group := range groups {
		groupSpans, groupBatches, readErr := p.readGroup(ctx, id, group, opts, sink)
		spans += groupSpans
		batches += groupBatches
		if readErr != nil {
			return fmt.Errorf("read the spans of trace %s in group %s: %w", spec.TraceID, group.name, readErr)
		}
	}
	return sink.Send(ctx, bus.NewMessage(id, data.EncodeTraceSpanEnd(&data.TraceSpanEnd{Spans: spans, Batches: batches})))
}

// sendSpanReady encodes the READY record and sends it. Its trace ID and column names are as long as the request made them, so
// the frame is reserved before it is built and stays charged until the sink is done with it.
func sendSpanReady(ctx context.Context, id bus.MessageID, ready *data.TraceSpanReady, sink bus.Sink) error {
	size := uint64(data.TraceSpanReadySize(ready))
	if err := query.Charge(ctx, size); err != nil {
		return fmt.Errorf("reserve a span READY frame of %d bytes: %w", size, err)
	}
	frameCharge := query.HoldCharge(ctx, size)
	defer frameCharge.Release()
	frame := data.EncodeTraceSpanReady(ready)
	return sink.Send(ctx, bus.NewMessage(id, frame).WithCharge(frameCharge))
}

// maxSpanQueryGroups is the number of groups a query request may name. Scan does not validate the request it carries.
const maxSpanQueryGroups = 64

// plan resolves the groups, proves the request is an exact single trace ID lookup and fixes the projection layout.
func (p *traceSpanQueryProcessor) plan(req *tracev1.QueryRequest) ([]spanQueryGroup, *logical_trace.SpanQuerySpec, []data.TraceSpanColumn, error) {
	if len(req.GetGroups()) == 0 {
		return nil, nil, nil, errors.New("the request names no group")
	}
	if len(req.GetGroups()) > maxSpanQueryGroups {
		return nil, nil, nil, fmt.Errorf("the request names %d groups, more than the %d allowed", len(req.GetGroups()), maxSpanQueryGroups)
	}
	groups := make([]spanQueryGroup, 0, len(req.GetGroups()))
	tagTypes := make(map[string]databasev1.TagType)
	var traceIDTag, spanIDTag string
	for i, groupName := range req.GetGroups() {
		meta := &commonv1.Metadata{Name: req.GetName(), Group: groupName}
		ec, err := p.traceService.Trace(meta)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("fail to get execution context for trace %s: %w", meta.GetName(), err)
		}
		schema := ec.GetSchema()
		if i == 0 {
			traceIDTag, spanIDTag = schema.GetTraceIdTagName(), schema.GetSpanIdTagName()
		} else if schema.GetTraceIdTagName() != traceIDTag || schema.GetSpanIdTagName() != spanIDTag {
			return nil, nil, nil, fmt.Errorf("the identity tags of group %s differ from those of group %s", groupName, req.GetGroups()[0])
		}
		for _, spec := range schema.GetTags() {
			if known, exists := tagTypes[spec.GetName()]; exists && known != spec.GetType() {
				return nil, nil, nil, fmt.Errorf("tag %s has different types in the requested groups", spec.GetName())
			}
			tagTypes[spec.GetName()] = spec.GetType()
		}
		querier, ok := ec.(trace.SpanQuerier)
		if !ok {
			return nil, nil, nil, fmt.Errorf("trace %s in group %s cannot stream spans", meta.GetName(), groupName)
		}
		groups = append(groups, spanQueryGroup{name: groupName, querier: querier})
	}
	spec, err := logical_trace.AnalyzeSpanQuery(req, traceIDTag, spanIDTag, tagTypes)
	if err != nil {
		return nil, nil, nil, err
	}
	if len(spec.Tags) > data.TraceSpanMaxColumns {
		return nil, nil, nil, fmt.Errorf("the projection of %d tags exceeds the %d a span stream carries", len(spec.Tags), data.TraceSpanMaxColumns)
	}
	columns := make([]data.TraceSpanColumn, len(spec.Tags))
	for i, name := range spec.Tags {
		columns[i] = data.TraceSpanColumn{Name: name, Type: tagTypes[name]}
	}
	return groups, spec, columns, nil
}

// readGroup forwards the batches of one group, and returns the spans and batches it sent.
func (p *traceSpanQueryProcessor) readGroup(ctx context.Context, id bus.MessageID, group spanQueryGroup,
	opts model.TraceSpanQueryOptions, sink bus.Sink,
) (spans, batches uint64, err error) {
	stream, err := group.querier.QuerySpans(ctx, opts)
	if err != nil {
		return 0, 0, err
	}
	defer stream.Close()
	ended := false
	for {
		event, nextErr := stream.Next(ctx)
		if nextErr != nil {
			event.Batch.Release()
			if errors.Is(nextErr, io.EOF) {
				if !ended {
					return spans, batches, errors.New("span source ended before END_TRACE")
				}
				return spans, batches, nil
			}
			return spans, batches, nextErr
		}
		if ended {
			event.Batch.Release()
			return spans, batches, errors.New("span source sent an event after END_TRACE")
		}
		switch event.Kind {
		case model.TraceSpanEventEndTrace:
			if event.Batch != nil {
				event.Batch.Release()
				return spans, batches, errors.New("span source END_TRACE carries a batch")
			}
			if event.Spans != spans || event.Batches != batches {
				return spans, batches, fmt.Errorf("span source END_TRACE counts %d spans and %d batches, received %d spans and %d batches",
					event.Spans, event.Batches, spans, batches)
			}
			// Read through successful EOF so a late source error cannot become global completion.
			ended = true
			continue
		case model.TraceSpanEventBatch:
			if event.Batch == nil {
				return spans, batches, errors.New("span source sent a nil batch")
			}
		default:
			event.Batch.Release()
			return spans, batches, fmt.Errorf("span source sent unknown event kind %d", event.Kind)
		}
		count := uint64(len(event.Batch.SpanIDs))
		if sendErr := sendSpanBatch(ctx, id, event.Batch, opts.ExcludeSpan, sink); sendErr != nil {
			return spans, batches, sendErr
		}
		spans += count
		batches++
	}
}

// sendSpanBatch encodes the batch and sends it. The frame is reserved before it is built, while the batch still holds its own
// charge, so the two never go over the lease together. The batch is gone once it is encoded.
func sendSpanBatch(ctx context.Context, id bus.MessageID, batch *model.TraceSpanBatch, excludeSpan bool, sink bus.Sink) error {
	defer batch.Release()
	wire := &data.TraceSpanBatch{SpanIDs: batch.SpanIDs, Spans: batch.Spans, Columns: batch.Columns}
	if excludeSpan {
		wire.Spans = nil
	} else if wire.Spans == nil {
		wire.Spans = [][]byte{}
	}
	size := uint64(data.TraceSpanBatchSize(wire))
	if err := query.Charge(ctx, size); err != nil {
		return fmt.Errorf("reserve a span frame of %d bytes: %w", size, err)
	}
	frameCharge := query.HoldCharge(ctx, size)
	defer frameCharge.Release()
	frame, err := data.EncodeTraceSpanBatch(wire)
	if err != nil {
		return err
	}
	batch.Release()
	// The frame stays charged until the sink returns, or longer when the sink keeps it.
	return sink.Send(ctx, bus.NewMessage(id, frame).WithCharge(frameCharge))
}
