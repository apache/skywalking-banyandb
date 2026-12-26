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
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/data"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/trace"
	"github.com/apache/skywalking-banyandb/pkg/query"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

type spanLifecycleStep struct {
	err   error
	event model.TraceSpanEvent
}

type spanLifecycleStream struct {
	steps  []spanLifecycleStep
	closed int
}

func (s *spanLifecycleStream) Next(context.Context) (model.TraceSpanEvent, error) {
	if len(s.steps) == 0 {
		return model.TraceSpanEvent{}, io.EOF
	}
	step := s.steps[0]
	s.steps = s.steps[1:]
	return step.event, step.err
}

func (s *spanLifecycleStream) Close() {
	s.closed++
	for _, step := range s.steps {
		step.event.Batch.Release()
	}
	s.steps = nil
}

type spanLifecycleTrace struct {
	trace.Trace
	stream *spanLifecycleStream
}

func (t *spanLifecycleTrace) GetSchema() *databasev1.Trace { return spanTestSchema("g1") }

func (t *spanLifecycleTrace) QuerySpans(context.Context, model.TraceSpanQueryOptions) (model.TraceSpanStream, error) {
	return t.stream, nil
}

// A clean source EOF is successful only after one matching END_TRACE. Otherwise the processor must not manufacture
// a successful global END_TRACE from a truncated or malformed source stream.
func TestTraceSpanQueryValidatesSourceLifecycle(t *testing.T) {
	sourceErr := errors.New("source failed after end")
	tests := []struct {
		name          string
		steps         func(*model.TraceSpanBatch) []spanLifecycleStep
		wantErr       string
		wantSourceErr bool
	}{
		{name: "empty", steps: func(_ *model.TraceSpanBatch) []spanLifecycleStep {
			return []spanLifecycleStep{{event: model.TraceSpanEvent{Kind: model.TraceSpanEventEndTrace}}}
		}},
		{name: "normal", steps: func(batch *model.TraceSpanBatch) []spanLifecycleStep {
			return []spanLifecycleStep{
				{event: model.TraceSpanEvent{Kind: model.TraceSpanEventBatch, Batch: batch}},
				{event: model.TraceSpanEvent{Kind: model.TraceSpanEventEndTrace, Spans: 1, Batches: 1}},
			}
		}},
		{name: "missing end", wantErr: "before END_TRACE", steps: func(batch *model.TraceSpanBatch) []spanLifecycleStep {
			return []spanLifecycleStep{{event: model.TraceSpanEvent{Kind: model.TraceSpanEventBatch, Batch: batch}}}
		}},
		{name: "empty missing end", wantErr: "before END_TRACE", steps: func(_ *model.TraceSpanBatch) []spanLifecycleStep { return nil }},
		{name: "duplicate end", wantErr: "after END_TRACE", steps: func(_ *model.TraceSpanBatch) []spanLifecycleStep {
			return []spanLifecycleStep{
				{event: model.TraceSpanEvent{Kind: model.TraceSpanEventEndTrace}},
				{event: model.TraceSpanEvent{Kind: model.TraceSpanEventEndTrace}},
			}
		}},
		{name: "batch after end", wantErr: "after END_TRACE", steps: func(batch *model.TraceSpanBatch) []spanLifecycleStep {
			return []spanLifecycleStep{
				{event: model.TraceSpanEvent{Kind: model.TraceSpanEventEndTrace}},
				{event: model.TraceSpanEvent{Kind: model.TraceSpanEventBatch, Batch: batch}},
			}
		}},
		{name: "span count mismatch", wantErr: "counts", steps: func(_ *model.TraceSpanBatch) []spanLifecycleStep {
			return []spanLifecycleStep{{event: model.TraceSpanEvent{Kind: model.TraceSpanEventEndTrace, Spans: 1}}}
		}},
		{name: "batch count mismatch", wantErr: "counts", steps: func(_ *model.TraceSpanBatch) []spanLifecycleStep {
			return []spanLifecycleStep{{event: model.TraceSpanEvent{Kind: model.TraceSpanEventEndTrace, Batches: 1}}}
		}},
		{name: "late source error", wantErr: sourceErr.Error(), wantSourceErr: true, steps: func(_ *model.TraceSpanBatch) []spanLifecycleStep {
			return []spanLifecycleStep{
				{event: model.TraceSpanEvent{Kind: model.TraceSpanEventEndTrace}},
				{err: sourceErr},
			}
		}},
		{name: "unknown event", wantErr: "unknown", steps: func(batch *model.TraceSpanBatch) []spanLifecycleStep {
			return []spanLifecycleStep{{event: model.TraceSpanEvent{Kind: 99, Batch: batch}}}
		}},
		{name: "nil batch", wantErr: "nil batch", steps: func(_ *model.TraceSpanBatch) []spanLifecycleStep {
			return []spanLifecycleStep{{event: model.TraceSpanEvent{Kind: model.TraceSpanEventBatch}}}
		}},
		{name: "end carrying batch", wantErr: "carries a batch", steps: func(batch *model.TraceSpanBatch) []spanLifecycleStep {
			return []spanLifecycleStep{{event: model.TraceSpanEvent{Kind: model.TraceSpanEventEndTrace, Batch: batch}}}
		}},
		{name: "error carrying batch", wantErr: sourceErr.Error(), wantSourceErr: true, steps: func(batch *model.TraceSpanBatch) []spanLifecycleStep {
			return []spanLifecycleStep{{event: model.TraceSpanEvent{Kind: model.TraceSpanEventBatch, Batch: batch}, err: sourceErr}}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lease := &spanChargeLease{limit: 1 << 20}
			ctx := query.WithBudgetLease(context.Background(), lease)
			batch := &model.TraceSpanBatch{SpanIDs: []string{"span-1"}, Spans: [][]byte{[]byte("payload")}}
			stream := &spanLifecycleStream{steps: tt.steps(batch)}
			for _, step := range stream.steps {
				if step.event.Batch == batch {
					require.NoError(t, query.Charge(ctx, 128))
					batch.Charge = query.HoldCharge(ctx, 128)
					break
				}
			}
			proc := newSpanProcessor(nil, map[string]trace.Trace{"g1": &spanLifecycleTrace{stream: stream}})
			sink := &recordingSink{}
			err := proc.execute(ctx, 1, spanQueryRequest([]string{"g1"}, "trace-A"), sink)
			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.wantErr)
			}
			if tt.wantSourceErr {
				require.ErrorIs(t, err, sourceErr)
			}
			require.Equal(t, 1, stream.closed, "the reader must close on every exit")
			require.Zero(t, lease.Used(), "all returned batches must release their charges, including malformed events")
			var checker data.TraceSpanStreamChecker
			for _, frame := range sink.chunks {
				record, decodeErr := data.DecodeTraceSpanFrame(frame)
				require.NoError(t, decodeErr)
				require.NoError(t, checker.Accept(record))
				if tt.wantErr != "" {
					require.NotEqual(t, data.TraceSpanRecordEndTrace, record.Kind, "an invalid source must not produce global success")
				}
			}
			if tt.wantErr == "" {
				require.NoError(t, checker.Complete())
			}
		})
	}
}
