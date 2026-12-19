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
	"errors"
	"io"
	"regexp"
	"slices"
	"strings"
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
	defaultStreamLimit = 100
	defaultChunkRows   = 1024
	defaultChunkBytes  = 2 << 20
)

// streamOptionSets are the chunk sizes every streamed query is checked with. The result must not depend on them.
var streamOptionSets = []*modelv1.StreamOptions{
	nil,
	{MaxChunkRows: 1},
	{MaxChunkRows: 7},
	{MaxChunkBytes: 1 << 10},
	{MaxChunkBytes: 64 << 10},
	{MaxChunkRows: 2, MaxChunkBytes: 1 << 10},
}

// StreamedQuery is the checked result of one successful streamed query.
type StreamedQuery struct {
	Header     *modelv1.StreamHeader
	Trailer    *modelv1.StreamTrailer
	DataPoints []*measurev1.DataPoint
}

// measureEvent is one event of a streamed measure result, of MeasureService or of BydbQLService.
type measureEvent struct {
	header  *modelv1.StreamHeader
	trailer *modelv1.StreamTrailer
	points  []*measurev1.DataPoint
	size    int
}

// CollectStream runs a streamed query to its end and checks the order of the events, the bounds of every chunk and the
// statistics of the trailer. It returns the status error of a failed query, which must not have had a trailer.
func CollectStream(ctx context.Context, innerGm gm.Gomega, conn *grpclib.ClientConn, request *measurev1.StreamQueryRequest) (*StreamedQuery, error) {
	stream, err := measurev1.NewMeasureServiceClient(conn).StreamQuery(ctx, request)
	if err != nil {
		return &StreamedQuery{}, err
	}
	result, err := collectEvents(innerGm, request.GetOptions(), func() (measureEvent, error) {
		event, recvErr := stream.Recv()
		return measureEvent{header: event.GetHeader(), trailer: event.GetTrailer(), points: event.GetChunk().GetDataPoints(), size: proto.Size(event)}, recvErr
	})
	if err != nil {
		return result, err
	}
	expectCompletion(innerGm, result, uint64(cmp.Or(request.GetQuery().GetLimit(), defaultStreamLimit)))
	return result, nil
}

// CollectQLStream is CollectStream for a BydbQL measure statement. Its limit is the one of the statement.
func CollectQLStream(ctx context.Context, innerGm gm.Gomega, conn *grpclib.ClientConn, request *bydbqlv1.StreamQueryRequest) (*StreamedQuery, error) {
	stream, err := bydbqlv1.NewBydbQLServiceClient(conn).StreamQuery(ctx, request)
	if err != nil {
		return &StreamedQuery{}, err
	}
	result, err := collectEvents(innerGm, request.GetOptions(), func() (measureEvent, error) {
		event, recvErr := stream.Recv()
		if header := event.GetHeader(); header != nil {
			innerGm.Expect(header.GetResultType()).To(gm.Equal(bydbqlv1.StreamQueryResultType_STREAM_QUERY_RESULT_TYPE_MEASURE))
		}
		return measureEvent{
			header: event.GetHeader().GetHeader(), trailer: event.GetTrailer(), points: event.GetMeasureChunk().GetDataPoints(), size: proto.Size(event),
		}, recvErr
	})
	if err != nil {
		return result, err
	}
	expectCompletion(innerGm, result, result.Header.GetEffectiveLimit())
	return result, nil
}

func collectEvents(innerGm gm.Gomega, options *modelv1.StreamOptions, recv func() (measureEvent, error)) (*StreamedQuery, error) {
	maxRows := cmp.Or(options.GetMaxChunkRows(), defaultChunkRows)
	maxBytes := cmp.Or(options.GetMaxChunkBytes(), defaultChunkBytes)
	result := &StreamedQuery{}
	var chunks, chunkBytes uint64
	for {
		event, recvErr := recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			innerGm.Expect(result.Trailer).To(gm.BeNil(), "a failed stream must not have a trailer")
			return result, recvErr
		}
		innerGm.Expect(result.Trailer).To(gm.BeNil(), "the trailer must be the last event")
		if event.header != nil {
			innerGm.Expect(result.Header).To(gm.BeNil(), "the header must be sent once")
			result.Header = event.header
			continue
		}
		innerGm.Expect(result.Header).NotTo(gm.BeNil(), "the header must be the first event")
		if event.trailer != nil {
			result.Trailer = event.trailer
			continue
		}
		innerGm.Expect(event.points).NotTo(gm.BeEmpty(), "a chunk must not be empty, and progress was not requested")
		innerGm.Expect(len(event.points)).To(gm.BeNumerically("<=", maxRows))
		if len(event.points) > 1 {
			innerGm.Expect(uint64(event.size)).To(gm.BeNumerically("<=", maxBytes))
		}
		chunks++
		chunkBytes += uint64(event.size)
		result.DataPoints = append(result.DataPoints, event.points...)
	}
	innerGm.Expect(result.Trailer).NotTo(gm.BeNil(), "a successful stream must have a trailer")
	stats := result.Trailer.GetStats()
	innerGm.Expect(stats.GetRows()).To(gm.Equal(uint64(len(result.DataPoints))))
	innerGm.Expect(stats.GetChunks()).To(gm.Equal(chunks))
	innerGm.Expect(stats.GetBytes()).To(gm.Equal(chunkBytes))
	return result, nil
}

func expectCompletion(innerGm gm.Gomega, result *StreamedQuery, limit uint64) {
	innerGm.Expect(result.Header.GetEffectiveLimit()).To(gm.Equal(limit))
	if result.Header.GetShortCircuit() {
		return
	}
	completion := modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED
	if result.Trailer.GetStats().GetRows() == limit {
		completion = modelv1.StreamCompletion_STREAM_COMPLETION_LIMIT_REACHED
	}
	innerGm.Expect(result.Trailer.GetCompletion()).To(gm.Equal(completion))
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
	for _, options := range streamOptionSets {
		streamed, streamErr := CollectStream(ctx, innerGm, sharedContext.Connection, &measurev1.StreamQueryRequest{Query: query, Options: options})
		innerGm.Expect(streamErr).NotTo(gm.HaveOccurred(), "options %v", options)
		innerGm.Expect(streamed.Header.GetResultSemantics()).To(gm.Equal(modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT))
		if args.WantEmpty {
			innerGm.Expect(streamed.DataPoints).To(gm.BeEmpty())
			continue
		}
		if !expectWanted(innerGm, args, query, &measurev1.QueryResponse{DataPoints: clonePoints(streamed.DataPoints)}) {
			return
		}
		want, got := clonePoints(unary.GetDataPoints()), clonePoints(streamed.DataPoints)
		if args.DisOrder {
			slices.SortFunc(want, compareBySeries)
			slices.SortFunc(got, compareBySeries)
		}
		innerGm.Expect(gocmp.Diff(want, got, protocmp.Transform())).To(gm.BeEmpty(),
			"the streamed result (+) must be the unary result (-), options %v", options)
	}
	verifyQLStream(ctx, innerGm, sharedContext.Connection, args, query)
	traced := proto.Clone(query).(*measurev1.QueryRequest)
	traced.Trace = true
	streamed, err := CollectStream(ctx, innerGm, sharedContext.Connection, &measurev1.StreamQueryRequest{Query: traced})
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	innerGm.Expect(streamed.Trailer.GetTraceQueryResult().GetSpans()).NotTo(gm.BeEmpty())
}

// qlTimeClause matches the TIME clause of the .ql files.
var qlTimeClause = regexp.MustCompile(`(?i)TIME\s*>\s*('[^']*'|\?)`)

// verifyQLStream verifies the BydbQL form of the query in the same way: its stream returns the result of the unary
// BydbQL query, for every chunk size. The statement runs over the time range of query, where the data is.
func verifyQLStream(ctx context.Context, innerGm gm.Gomega, conn *grpclib.ClientConn, args helpers.Args, query *measurev1.QueryRequest) {
	if args.SkipQL {
		return
	}
	statement, params := readQL(innerGm, args)
	window := qlTimeClause.FindStringIndex(statement)
	innerGm.Expect(window).NotTo(gm.BeNil(), "no TIME clause in %s", statement)
	if strings.HasSuffix(statement[:window[1]], "?") {
		params = params[1:]
	}
	request := &bydbqlv1.QueryRequest{Query: statement[:window[0]] + "TIME BETWEEN ? AND ?" + statement[window[1]:], Params: append([]*modelv1.TagValue{
		{Value: &modelv1.TagValue_Timestamp{Timestamp: query.GetTimeRange().GetBegin()}},
		{Value: &modelv1.TagValue_Timestamp{Timestamp: query.GetTimeRange().GetEnd()}},
	}, params...)}
	unary, err := bydbqlv1.NewBydbQLServiceClient(conn).Query(ctx, request)
	innerGm.Expect(err).NotTo(gm.HaveOccurred(), request.GetQuery())
	for _, options := range streamOptionSets {
		streamed, streamErr := CollectQLStream(ctx, innerGm, conn, &bydbqlv1.StreamQueryRequest{Query: request, Options: options})
		innerGm.Expect(streamErr).NotTo(gm.HaveOccurred(), "options %v", options)
		innerGm.Expect(streamed.Header.GetResultSemantics()).To(gm.Equal(modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT))
		want, got := clonePoints(unary.GetMeasureResult().GetDataPoints()), clonePoints(streamed.DataPoints)
		if args.DisOrder {
			slices.SortFunc(want, compareBySeries)
			slices.SortFunc(got, compareBySeries)
		}
		innerGm.Expect(gocmp.Diff(want, got, protocmp.Transform())).To(gm.BeEmpty(),
			"the streamed BydbQL result (+) must be the unary one (-), options %v: %s", options, request.GetQuery())
	}
}

func clonePoints(points []*measurev1.DataPoint) []*measurev1.DataPoint {
	out := make([]*measurev1.DataPoint, 0, len(points))
	for _, point := range points {
		out = append(out, proto.Clone(point).(*measurev1.DataPoint))
	}
	return out
}

// compareBySeries orders the rows of a query whose order is unspecified, as the unary check does.
func compareBySeries(a, b *measurev1.DataPoint) int {
	if a.Sid != b.Sid {
		return cmp.Compare(a.Sid, b.Sid)
	}
	return a.Timestamp.AsTime().Compare(b.Timestamp.AsTime())
}
