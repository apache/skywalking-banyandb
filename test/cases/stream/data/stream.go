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

package data

import (
	"cmp"
	"context"
	"time"

	gm "github.com/onsi/gomega"
	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	logical_stream "github.com/apache/skywalking-banyandb/pkg/query/logical/stream"
	"github.com/apache/skywalking-banyandb/pkg/test/helpers"
)

const (
	defaultStreamChunkRows  uint32 = 4096
	defaultStreamChunkBytes uint64 = 2 << 20
)

// CollectStream runs a streamed stream query to its end and verifies the event
// grammar, chunk bounds, and trailer stats.
func CollectStream(ctx context.Context, innerGm gm.Gomega, conn *grpclib.ClientConn,
	request *streamv1.StreamQueryRequest,
) (*helpers.StreamResult[*streamv1.Element], error) {
	stream, err := streamv1.NewStreamServiceClient(conn).StreamQuery(ctx, request)
	if err != nil {
		return &helpers.StreamResult[*streamv1.Element]{}, err
	}
	return helpers.CollectStreamEvents(innerGm, helpers.StreamContract{
		Options:           request.GetOptions(),
		Limit:             uint64(cmp.Or(request.GetQuery().GetLimit(), logical_stream.DefaultLimit)),
		DefaultChunkRows:  defaultStreamChunkRows,
		DefaultChunkBytes: defaultStreamChunkBytes,
	}, func() (*helpers.StreamEvent[*streamv1.Element], error) {
		event, recvErr := stream.Recv()
		return &helpers.StreamEvent[*streamv1.Element]{
			Header:  event.GetHeader(),
			Trailer: event.GetTrailer(),
			Rows:    event.GetChunk().GetElements(),
			Size:    uint64(proto.Size(event)),
		}, recvErr
	})
}

// CollectQLStream runs a streamed BydbQL stream query to its end and verifies the event
// grammar, chunk bounds, and trailer stats.
func CollectQLStream(ctx context.Context, innerGm gm.Gomega, conn *grpclib.ClientConn,
	request *bydbqlv1.StreamQueryRequest, limit uint64,
) (*helpers.StreamResult[*streamv1.Element], error) {
	stream, err := bydbqlv1.NewBydbQLServiceClient(conn).StreamQuery(ctx, request)
	if err != nil {
		return &helpers.StreamResult[*streamv1.Element]{}, err
	}
	return helpers.CollectStreamEvents(innerGm, helpers.StreamContract{
		Options:           request.GetOptions(),
		Limit:             limit,
		DefaultChunkRows:  defaultStreamChunkRows,
		DefaultChunkBytes: defaultStreamChunkBytes,
	}, func() (*helpers.StreamEvent[*streamv1.Element], error) {
		event, recvErr := stream.Recv()
		if header := event.GetHeader(); header != nil {
			innerGm.Expect(header.GetResultType()).To(gm.Equal(bydbqlv1.StreamQueryResultType_STREAM_QUERY_RESULT_TYPE_STREAM))
		}
		return &helpers.StreamEvent[*streamv1.Element]{
			Header:  event.GetHeader().GetHeader(),
			Trailer: event.GetTrailer(),
			Rows:    event.GetStreamChunk().GetElements(),
			Size:    uint64(proto.Size(event)),
		}, recvErr
	})
}

// VerifyStreamFn verifies that StreamService.StreamQuery and BydbQLService.StreamQuery
// return the wanted result and match unary Query across all chunk option sets.
var VerifyStreamFn = func(innerGm gm.Gomega, sharedContext helpers.SharedContext, args helpers.Args) {
	i, err := inputFS.ReadFile("input/" + args.Input + ".yaml")
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	query := &streamv1.QueryRequest{}
	helpers.UnmarshalYAML(i, query)
	query.TimeRange = helpers.TimeRange(args, sharedContext)
	query.Stages = args.Stages
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if args.WantErr {
		result, streamErr := CollectStream(ctx, innerGm, sharedContext.Connection, &streamv1.StreamQueryRequest{Query: query})
		innerGm.Expect(streamErr).To(gm.HaveOccurred())
		if args.WantErrCode != codes.OK {
			innerGm.Expect(status.Code(streamErr)).To(gm.Equal(args.WantErrCode))
		}
		innerGm.Expect(result.Rows).To(gm.BeEmpty())
		innerGm.Expect(result.Trailer).To(gm.BeNil())
		qlResult, qlErr := CollectQLStream(ctx, innerGm, sharedContext.Connection,
			&bydbqlv1.StreamQueryRequest{Query: qlRequest(innerGm, args, query)},
			uint64(cmp.Or(query.GetLimit(), logical_stream.DefaultLimit)))
		innerGm.Expect(qlErr).To(gm.HaveOccurred())
		if args.WantErrCode != codes.OK {
			innerGm.Expect(status.Code(qlErr)).To(gm.Equal(args.WantErrCode))
		}
		innerGm.Expect(qlResult.Rows).To(gm.BeEmpty())
		innerGm.Expect(qlResult.Trailer).To(gm.BeNil())
		return
	}
	unary, err := streamv1.NewStreamServiceClient(sharedContext.Connection).Query(ctx, query)
	innerGm.Expect(err).NotTo(gm.HaveOccurred(), query.String())
	if args.WantEmpty {
		innerGm.Expect(unary.Elements).To(gm.BeEmpty())
	} else if !expectWanted(innerGm, args, unary) {
		return
	}
	for _, options := range helpers.StreamOptionSets {
		streamed, streamErr := CollectStream(ctx, innerGm, sharedContext.Connection, &streamv1.StreamQueryRequest{Query: query, Options: options})
		innerGm.Expect(streamErr).NotTo(gm.HaveOccurred(), "options %v", options)
		innerGm.Expect(streamed.Header.GetResultSemantics()).To(gm.Equal(modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT))
		if args.WantEmpty {
			innerGm.Expect(streamed.Rows).To(gm.BeEmpty())
			continue
		}
		gotResp := &streamv1.QueryResponse{Elements: streamed.Rows}
		expectWanted(innerGm, args, gotResp)
		compareStreamResponses(innerGm, args, gotResp, unary, true)
	}
	traced := proto.CloneOf(query)
	traced.Trace = true
	streamed, err := CollectStream(ctx, innerGm, sharedContext.Connection, &streamv1.StreamQueryRequest{Query: traced})
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	innerGm.Expect(streamed.Trailer.GetTraceQueryResult().GetSpans()).NotTo(gm.BeEmpty())
	verifyQLStream(ctx, innerGm, sharedContext.Connection, args, query)
}

func verifyQLStream(ctx context.Context, innerGm gm.Gomega, conn *grpclib.ClientConn, args helpers.Args, query *streamv1.QueryRequest) {
	// Skip synthetic MinInt64..MaxInt64 time ranges outside protobuf's timestamp bounds for TIME BETWEEN parameters.
	if tr := query.GetTimeRange(); tr.GetBegin().CheckValid() != nil || tr.GetEnd().CheckValid() != nil {
		return
	}
	request := qlRequest(innerGm, args, query)
	unary, err := bydbqlv1.NewBydbQLServiceClient(conn).Query(ctx, request)
	innerGm.Expect(err).NotTo(gm.HaveOccurred(), request.GetQuery())
	limit := uint64(cmp.Or(query.GetLimit(), logical_stream.DefaultLimit))
	for _, options := range helpers.StreamOptionSets {
		streamed, streamErr := CollectQLStream(ctx, innerGm, conn, &bydbqlv1.StreamQueryRequest{Query: request, Options: options}, limit)
		innerGm.Expect(streamErr).NotTo(gm.HaveOccurred(), "%s, options %v", request.GetQuery(), options)
		innerGm.Expect(streamed.Header.GetResultSemantics()).To(gm.Equal(modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT))
		if args.WantEmpty {
			innerGm.Expect(streamed.Rows).To(gm.BeEmpty())
			continue
		}
		gotResp := &streamv1.QueryResponse{Elements: streamed.Rows}
		expectWanted(innerGm, args, gotResp)
		compareStreamResponses(innerGm, args, gotResp, unary.GetStreamResult(), true)
	}
}

// qlRequest returns the .ql statement of args over the time range of query. The files have a window relative to now, so
// that window is replaced by two bound parameters.
func qlRequest(innerGm gm.Gomega, args helpers.Args, query *streamv1.QueryRequest) *bydbqlv1.QueryRequest {
	statement, params := readQL(innerGm, args)
	statement, params, err := helpers.QLOverTimeRange(statement, params, query.GetTimeRange())
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	return &bydbqlv1.QueryRequest{Query: statement, Params: params}
}
