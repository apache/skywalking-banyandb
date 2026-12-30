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
	"errors"
	"fmt"
	"io"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/apache/skywalking-banyandb/api/data"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/bus"
	"github.com/apache/skywalking-banyandb/pkg/query/executor"
	logical_stream "github.com/apache/skywalking-banyandb/pkg/query/logical/stream"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

const defaultStreamStreamRows uint32 = 4096

var streamStreamEvents = streamEvents[*streamv1.Element]{
	header: func(h *modelv1.StreamHeader) proto.Message {
		return &streamv1.StreamQueryResponse{Event: &streamv1.StreamQueryResponse_Header{Header: h}}
	},
	chunk: func(elements []*streamv1.Element) proto.Message {
		return &streamv1.StreamQueryResponse{Event: &streamv1.StreamQueryResponse_Chunk{Chunk: &streamv1.ElementChunk{Elements: elements}}}
	},
	progress: func(p *modelv1.StreamProgress) proto.Message {
		return &streamv1.StreamQueryResponse{Event: &streamv1.StreamQueryResponse_Progress{Progress: p}}
	},
	trailer: func(t *modelv1.StreamTrailer) proto.Message {
		return &streamv1.StreamQueryResponse{Event: &streamv1.StreamQueryResponse_Trailer{Trailer: t}}
	},
}

// StreamQuery runs the query of Query and sends its elements as the merge completes them.
func (s *streamService) StreamQuery(request *streamv1.StreamQueryRequest, stream streamv1.StreamService_StreamQueryServer) error {
	start := time.Now()
	req := request.GetQuery()
	if req == nil {
		return status.Error(codes.InvalidArgument, "query request is nil")
	}
	return s.streamQuery(stream.Context(), req, newStreamCall(start, request.GetOptions(), streamStreamEvents, stream.Send))
}

// streamQuery runs an authorized query and sends its events with the call.
func (s *streamService) streamQuery(ctx context.Context, req *streamv1.QueryRequest, call streamCall[*streamv1.Element]) error {
	if call.options.GetStreamDeduplicationWindow() != nil && req.GetOrderBy().GetIndexRuleName() != "" {
		return status.Error(codes.InvalidArgument, "stream_deduplication_window requires timestamp order")
	}
	if req.GetTimeRange() == nil {
		req.TimeRange = timestamp.DefaultTimeRange
	}
	return runStreamQuery(ctx, s.streamDeps(), streamQuery[*streamv1.Element]{
		streamCall:       call,
		req:              req,
		model:            "stream",
		defaultLimit:     logical_stream.DefaultLimit,
		defaultRows:      defaultStreamStreamRows,
		allowDedupWindow: true,
	}, func(runCtx context.Context, out *resultStream[*streamv1.Element]) error {
		return s.streamElements(runCtx, req, out)
	})
}

func (s *streamService) streamDeps() streamQueryDeps {
	return streamQueryDeps{
		l: s.l, metrics: s.metrics, queryBudget: s.queryBudget, groupRepo: s.groupRepo,
		accessLog: s.queryAccessLog, sendTimeout: s.sendTimeout,
	}
}

func (s *streamService) streamElements(ctx context.Context, req *streamv1.QueryRequest, out *resultStream[*streamv1.Element]) error {
	if req.Trace {
		out.startTrace(ctx, req, "stream-grpc", "response_element_count")
	}
	gatedStatuses, shortCircuit := s.gateQuery(req, rpcLabelStreamStreamQuery)
	semantics := modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT
	if out.settings.dedupWindow != nil {
		semantics = modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_STREAM_TIMESTAMP_WINDOW
	}
	// Native limit=0 resolves to DefaultLimit in runStreamQuery, so out.limit == 0 only occurs for BydbQL LIMIT 0.
	if shortCircuit || out.limit == 0 || s.applyClamp(req) {
		return out.shortCircuit(ctx, gatedStatuses)
	}

	scatterReq := &streamv1.StreamQueryRequest{Query: req, Options: out.settings.options()}
	streams, err := s.broadcaster.Scatter(ctx, data.TopicStreamQuery, bus.NewMessage(bus.MessageID(out.start.UnixNano()), scatterReq),
		bus.ScatterOptions{Prefetch: 1, MaxChunkRows: out.settings.maxRows, MaxChunkBytes: out.settings.maxBytes})
	if err != nil {
		if errors.Is(err, io.EOF) {
			if hdrErr := out.sendHeader(ctx, gatedStatuses, false, semantics); hdrErr != nil {
				return hdrErr
			}
			return out.complete(ctx, nil)
		}
		return fmt.Errorf("%w: %w", queue.ErrScatterFailed, err)
	}
	for _, ns := range streams {
		defer ns.Close()
	}
	if len(streams) != 1 {
		return fmt.Errorf("a local query must have one stream, got %d", len(streams))
	}
	nodeTrace, err := s.relayElements(ctx, req, gatedStatuses, streams[0], out)
	if err != nil {
		return err
	}
	return out.complete(ctx, nodeTrace)
}

func (s *streamService) relayElements(ctx context.Context, req *streamv1.QueryRequest, statuses map[string]modelv1.Status,
	source bus.NodeStream, out *resultStream[*streamv1.Element],
) (*commonv1.Trace, error) {
	defer func() {
		out.held.Release()
		out.held = nil
	}()
	first, err := source.Next(ctx)
	if err != nil {
		return nil, err
	}
	plan, ok := first.Data().(*executor.StreamPlan)
	if !ok {
		return nil, fmt.Errorf("unexpected first message %T of a streamed query", first.Data())
	}
	out.nodes = plan.Nodes
	if err = out.sendHeader(ctx, statuses, false, plan.Semantics); err != nil {
		return nil, err
	}
	var nodeTrace *commonv1.Trace
	for {
		msg, nextErr := out.next(ctx, source)
		if errors.Is(nextErr, io.EOF) {
			return nodeTrace, nil
		}
		if nextErr != nil {
			return nil, nextErr
		}
		resp, isResponse := msg.Data().(*streamv1.QueryResponse)
		if !isResponse {
			return nil, fmt.Errorf("unexpected message %T of a streamed query", msg.Data())
		}
		if resp.Trace != nil {
			nodeTrace = resp.Trace
		}
		out.held = msg.Charge()
		for _, elem := range resp.Elements {
			if out.limitReached() {
				break
			}
			if err = out.add(ctx, elem); err != nil {
				return nil, err
			}
		}
		out.held.Release()
		out.held = nil
		if out.limitReached() {
			if err = out.flush(ctx); err != nil {
				return nil, err
			}
			if !req.Trace {
				return nil, nil
			}
		}
	}
}
