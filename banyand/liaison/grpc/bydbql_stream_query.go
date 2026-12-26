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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/pkg/bydbql"
)

// bydbQLStreamEvents builds the events of a BydbQL stream whose rows have one model type.
func bydbQLStreamEvents[R proto.Message](resultType bydbqlv1.StreamQueryResultType, chunk func([]R) *bydbqlv1.StreamQueryResponse) streamEvents[R] {
	return streamEvents[R]{
		header: func(h *modelv1.StreamHeader) proto.Message {
			return &bydbqlv1.StreamQueryResponse{Event: &bydbqlv1.StreamQueryResponse_Header{
				Header: &bydbqlv1.StreamQueryHeader{Header: h, ResultType: resultType},
			}}
		},
		chunk: func(rows []R) proto.Message { return chunk(rows) },
		progress: func(p *modelv1.StreamProgress) proto.Message {
			return &bydbqlv1.StreamQueryResponse{Event: &bydbqlv1.StreamQueryResponse_Progress{Progress: p}}
		},
		trailer: func(t *modelv1.StreamTrailer) proto.Message {
			return &bydbqlv1.StreamQueryResponse{Event: &bydbqlv1.StreamQueryResponse_Trailer{Trailer: t}}
		},
	}
}

var bydbQLMeasureStreamEvents = bydbQLStreamEvents(bydbqlv1.StreamQueryResultType_STREAM_QUERY_RESULT_TYPE_MEASURE,
	func(points []*measurev1.DataPoint) *bydbqlv1.StreamQueryResponse {
		return &bydbqlv1.StreamQueryResponse{Event: &bydbqlv1.StreamQueryResponse_MeasureChunk{MeasureChunk: &measurev1.DataPointChunk{DataPoints: points}}}
	})

var bydbQLStreamStreamEvents = bydbQLStreamEvents(bydbqlv1.StreamQueryResultType_STREAM_QUERY_RESULT_TYPE_STREAM,
	func(elements []*streamv1.Element) *bydbqlv1.StreamQueryResponse {
		return &bydbqlv1.StreamQueryResponse{Event: &bydbqlv1.StreamQueryResponse_StreamChunk{StreamChunk: &streamv1.ElementChunk{Elements: elements}}}
	})

var bydbQLTraceStreamEvents = bydbQLStreamEvents(bydbqlv1.StreamQueryResultType_STREAM_QUERY_RESULT_TYPE_TRACE,
	func(traces []*tracev1.Trace) *bydbqlv1.StreamQueryResponse {
		return &bydbqlv1.StreamQueryResponse{Event: &bydbqlv1.StreamQueryResponse_TraceChunk{TraceChunk: &tracev1.TraceChunk{Traces: traces}}}
	})

// StreamQuery runs the statement of Query and sends its rows as the query of its model completes them.
// A type without an incremental executor is refused before any output: its result is never collected first.
func (b *bydbQLService) StreamQuery(request *bydbqlv1.StreamQueryRequest, stream bydbqlv1.BydbQLService_StreamQueryServer) (err error) {
	req := request.GetQuery()
	if req == nil {
		return status.Error(codes.InvalidArgument, "query request is nil")
	}
	ctx := stream.Context()
	call := b.startCall(req, streamQueryMethod, bydbqlv1.BydbQLService_StreamQuery_FullMethodName)
	defer func() { b.finishCall(call, err) }()
	result, rawPlan, planHandle, err := b.prepareCall(ctx, call)
	defer planHandle.Release()
	if err != nil {
		return err
	}
	switch result.Type {
	case bydbql.QueryTypeStream:
		streamCall := newStreamCall(call.start, request.GetOptions(), bydbQLStreamStreamEvents, stream.Send)
		if result.Empty {
			streamCall.window = func() (uint32, uint32) { return 0, 0 }
		}
		return b.streamSvc.streamQuery(ctx, result.QueryRequest.(*streamv1.QueryRequest), streamCall)
	case bydbql.QueryTypeTrace:
		traceCall := newStreamCall(call.start, request.GetOptions(), bydbQLTraceStreamEvents, stream.Send)
		if result.Empty {
			traceCall.window = func() (uint32, uint32) { return 0, 0 }
		}
		return b.traceSvc.streamQuery(ctx, result.QueryRequest.(*tracev1.QueryRequest), traceCall)
	case bydbql.QueryTypeMeasure:
		measureReq := result.QueryRequest.(*measurev1.QueryRequest)
		// The checks and the plan of queryQLMeasure, run incrementally.
		if err = b.validateQLIndexes(ctx, measureReq, rawPlan); err != nil {
			return planQueryStatus(err)
		}
		return b.measureSvc.streamQuery(ctx, measureReq, measureStreamCall{
			streamCall: newStreamCall(call.start, request.GetOptions(), bydbQLMeasureStreamEvents, stream.Send),
			plan:       rawPlan,
			fromQL:     true,
		})
	default:
		return status.Errorf(codes.Unimplemented, "%s queries cannot be streamed, use BydbQLService.Query", result.Type)
	}
}
