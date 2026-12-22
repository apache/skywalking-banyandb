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
	"regexp"
	"slices"
	"strconv"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	gm "github.com/onsi/gomega"
	grpclib "google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"

	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/test/helpers"
)

const (
	// defaultStreamLimit is the limit of a request that sets none, as docs/interacting/client.md documents it.
	defaultStreamLimit = 100
	defaultChunkRows   = 1024
	defaultChunkBytes  = 2 << 20
)

// StreamedQuery is the checked result of one successful streamed query.
type StreamedQuery struct {
	Header     *modelv1.StreamHeader
	Trailer    *modelv1.StreamTrailer
	DataPoints []*measurev1.DataPoint
}

// CollectStream runs a streamed query to its end and checks the order of the events, the bounds of every chunk and the
// statistics of the trailer. It returns the status error of a failed query, which must not have had a trailer.
func CollectStream(ctx context.Context, innerGm gm.Gomega, conn *grpclib.ClientConn, request *measurev1.StreamQueryRequest) (*StreamedQuery, error) {
	stream, err := measurev1.NewMeasureServiceClient(conn).StreamQuery(ctx, request)
	if err != nil {
		return &StreamedQuery{}, err
	}
	return collectEvents(innerGm, request.GetOptions(), uint64(cmp.Or(request.GetQuery().GetLimit(), defaultStreamLimit)), func() (*measureEvent, error) {
		event, recvErr := stream.Recv()
		return &measureEvent{
			Header: event.GetHeader(), Trailer: event.GetTrailer(), Rows: event.GetChunk().GetDataPoints(), Size: uint64(proto.Size(event)),
		}, recvErr
	})
}

// measureEvent is one event of either measure API.
type measureEvent = helpers.StreamEvent[*measurev1.DataPoint]

func collectEvents(innerGm gm.Gomega, options *modelv1.StreamOptions, limit uint64, recv func() (*measureEvent, error)) (*StreamedQuery, error) {
	result, err := helpers.CollectStreamEvents(innerGm, helpers.StreamContract{
		Options: options, DefaultChunkRows: defaultChunkRows, DefaultChunkBytes: defaultChunkBytes, Limit: limit,
	}, recv)
	return &StreamedQuery{Header: result.Header, Trailer: result.Trailer, DataPoints: result.Rows}, err
}

// CollectQLStream is CollectStream for a BydbQL measure statement with the given effective limit.
func CollectQLStream(ctx context.Context, innerGm gm.Gomega, conn *grpclib.ClientConn, request *bydbqlv1.StreamQueryRequest, limit uint64) (*StreamedQuery, error) {
	stream, err := bydbqlv1.NewBydbQLServiceClient(conn).StreamQuery(ctx, request)
	if err != nil {
		return &StreamedQuery{}, err
	}
	return collectEvents(innerGm, request.GetOptions(), limit, func() (*measureEvent, error) {
		event, recvErr := stream.Recv()
		if header := event.GetHeader(); header != nil {
			innerGm.Expect(header.GetResultType()).To(gm.Equal(bydbqlv1.StreamQueryResultType_STREAM_QUERY_RESULT_TYPE_MEASURE))
		}
		return &measureEvent{
			Header: event.GetHeader().GetHeader(), Trailer: event.GetTrailer(), Rows: event.GetMeasureChunk().GetDataPoints(), Size: uint64(proto.Size(event)),
		}, recvErr
	})
}

var (
	qlLimitClause = regexp.MustCompile(`(?i)\bLIMIT\s+(\d+)`)
	qlDistinct    = regexp.MustCompile(`(?i)\bDISTINCT\b`)
)

// qlLimit is the effective limit of a statement: n for LIMIT n. The planner chooses it in the other cases, so it is not
// checked here: without LIMIT it is the default limit of the request or, for a statement that runs a plan, the list-all
// one, both pinned by the liaison unit tests; a count distinct reads every partial, so its limit is the list-all one;
// and LIMIT 0 asks either for no row or, in a legacy count, for the default page.
func qlLimit(innerGm gm.Gomega, statement string) uint64 {
	match := qlLimitClause.FindStringSubmatch(statement)
	if match == nil || qlDistinct.MatchString(statement) {
		return helpers.AnyLimit
	}
	limit, err := strconv.ParseUint(match[1], 10, 32)
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	if limit == 0 {
		return helpers.AnyLimit
	}
	return limit
}

// VerifyStreamFn verifies that the streamed query returns the wanted result and that of the unary query, for every
// chunk size.
var VerifyStreamFn = func(innerGm gm.Gomega, sharedContext helpers.SharedContext, args helpers.Args) {
	i, err := inputFS.ReadFile("input/" + args.Input + ".yaml")
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	query := &measurev1.QueryRequest{}
	helpers.UnmarshalYAML(i, query)
	query.TimeRange = helpers.TimeRange(args, sharedContext)
	query.Stages = args.Stages
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if args.WantErr {
		_, streamErr := CollectStream(ctx, innerGm, sharedContext.Connection, &measurev1.StreamQueryRequest{Query: query})
		innerGm.Expect(streamErr).To(gm.HaveOccurred())
		return
	}
	unary, err := measurev1.NewMeasureServiceClient(sharedContext.Connection).Query(ctx, query)
	innerGm.Expect(err).NotTo(gm.HaveOccurred(), query.String())
	for _, options := range helpers.StreamOptionSets {
		streamed, streamErr := CollectStream(ctx, innerGm, sharedContext.Connection, &measurev1.StreamQueryRequest{Query: query, Options: options})
		innerGm.Expect(streamErr).NotTo(gm.HaveOccurred(), "options %v", options)
		if !expectStreamed(innerGm, args, query, unary.GetDataPoints(), streamed, options) {
			return
		}
	}
	verifyQLStream(ctx, innerGm, sharedContext.Connection, args, query)
	traced := proto.Clone(query).(*measurev1.QueryRequest)
	traced.Trace = true
	streamed, err := CollectStream(ctx, innerGm, sharedContext.Connection, &measurev1.StreamQueryRequest{Query: traced})
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	innerGm.Expect(streamed.Trailer.GetTraceQueryResult().GetSpans()).NotTo(gm.BeEmpty())
}

// verifyQLStream verifies the BydbQL form of the query in the same way: its stream returns the result of the unary
// BydbQL query, for every chunk size. The statement runs over the time range of query, where the data is.
func verifyQLStream(ctx context.Context, innerGm gm.Gomega, conn *grpclib.ClientConn, args helpers.Args, query *measurev1.QueryRequest) {
	if args.SkipQL {
		return
	}
	statement, params := readQL(innerGm, args)
	statement, params, err := helpers.QLOverTimeRange(statement, params, query.GetTimeRange())
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	request := &bydbqlv1.QueryRequest{Query: statement, Params: params}
	unary, err := bydbqlv1.NewBydbQLServiceClient(conn).Query(ctx, request)
	innerGm.Expect(err).NotTo(gm.HaveOccurred(), request.GetQuery())
	for _, options := range helpers.StreamOptionSets {
		streamed, streamErr := CollectQLStream(ctx, innerGm, conn, &bydbqlv1.StreamQueryRequest{Query: request, Options: options}, qlLimit(innerGm, statement))
		innerGm.Expect(streamErr).NotTo(gm.HaveOccurred(), "options %v", options)
		expectUnary(innerGm, args, unary.GetMeasureResult().GetDataPoints(), streamed,
			"the streamed BydbQL result (+) must be the unary one (-), options %v: %s", options, request.GetQuery())
	}
}

// expectStreamed compares a streamed result with the fixture and with the unary result of the same query. It returns
// false when the fixture check failed, as expectWanted does.
func expectStreamed(innerGm gm.Gomega, args helpers.Args, query *measurev1.QueryRequest, unary []*measurev1.DataPoint,
	streamed *StreamedQuery, options *modelv1.StreamOptions,
) bool {
	if args.WantEmpty {
		innerGm.Expect(streamed.Header.GetResultSemantics()).To(gm.Equal(modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT))
		innerGm.Expect(streamed.DataPoints).To(gm.BeEmpty())
		return true
	}
	if !expectWanted(innerGm, args, query, &measurev1.QueryResponse{DataPoints: clonePoints(streamed.DataPoints)}) {
		return false
	}
	expectUnary(innerGm, args, unary, streamed, "the streamed result (+) must be the unary result (-), options %v", options)
	return true
}

// expectUnary checks that a stream is query equivalent and returns the rows of the unary query, in any order when
// the query does not fix one.
func expectUnary(innerGm gm.Gomega, args helpers.Args, unary []*measurev1.DataPoint, streamed *StreamedQuery, description ...any) {
	innerGm.Expect(streamed.Header.GetResultSemantics()).To(gm.Equal(modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT))
	want, got := clonePoints(unary), clonePoints(streamed.DataPoints)
	if args.DisOrder {
		slices.SortFunc(want, compareBySeries)
		slices.SortFunc(got, compareBySeries)
	}
	innerGm.Expect(gocmp.Diff(want, got, protocmp.Transform())).To(gm.BeEmpty(), description...)
}

func clonePoints(points []*measurev1.DataPoint) []*measurev1.DataPoint {
	out := make([]*measurev1.DataPoint, 0, len(points))
	for _, point := range points {
		out = append(out, proto.Clone(point).(*measurev1.DataPoint))
	}
	return out
}

// compareBySeries orders the rows of a query whose order is unspecified, for the unary and the streamed checks.
func compareBySeries(a, b *measurev1.DataPoint) int {
	if a.Sid != b.Sid {
		return cmp.Compare(a.Sid, b.Sid)
	}
	return a.Timestamp.AsTime().Compare(b.Timestamp.AsTime())
}
