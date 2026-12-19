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
	"slices"
	"time"

	gocmp "github.com/google/go-cmp/cmp"
	gm "github.com/onsi/gomega"
	grpclib "google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"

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

// CollectStream runs a streamed query to its end and checks the order of the events, the bounds of every chunk and the
// statistics of the trailer. It returns the status error of a failed query, which must not have had a trailer.
func CollectStream(ctx context.Context, innerGm gm.Gomega, conn *grpclib.ClientConn, request *measurev1.StreamQueryRequest) (*StreamedQuery, error) {
	stream, err := measurev1.NewMeasureServiceClient(conn).StreamQuery(ctx, request)
	if err != nil {
		return &StreamedQuery{}, err
	}
	maxRows := cmp.Or(request.GetOptions().GetMaxChunkRows(), defaultChunkRows)
	maxBytes := cmp.Or(request.GetOptions().GetMaxChunkBytes(), defaultChunkBytes)
	result := &StreamedQuery{}
	var chunks, chunkBytes uint64
	for {
		event, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			innerGm.Expect(result.Trailer).To(gm.BeNil(), "a failed stream must not have a trailer")
			return result, recvErr
		}
		innerGm.Expect(result.Trailer).To(gm.BeNil(), "the trailer must be the last event")
		if header := event.GetHeader(); header != nil {
			innerGm.Expect(result.Header).To(gm.BeNil(), "the header must be sent once")
			result.Header = header
			continue
		}
		innerGm.Expect(result.Header).NotTo(gm.BeNil(), "the header must be the first event")
		if trailer := event.GetTrailer(); trailer != nil {
			result.Trailer = trailer
			continue
		}
		points := event.GetChunk().GetDataPoints()
		innerGm.Expect(points).NotTo(gm.BeEmpty(), "a chunk must not be empty, and progress was not requested")
		innerGm.Expect(len(points)).To(gm.BeNumerically("<=", maxRows))
		if len(points) > 1 {
			innerGm.Expect(uint64(proto.Size(event))).To(gm.BeNumerically("<=", maxBytes))
		}
		chunks++
		chunkBytes += uint64(proto.Size(event))
		result.DataPoints = append(result.DataPoints, points...)
	}
	innerGm.Expect(result.Trailer).NotTo(gm.BeNil(), "a successful stream must have a trailer")
	stats := result.Trailer.GetStats()
	innerGm.Expect(stats.GetRows()).To(gm.Equal(uint64(len(result.DataPoints))))
	innerGm.Expect(stats.GetChunks()).To(gm.Equal(chunks))
	innerGm.Expect(stats.GetBytes()).To(gm.Equal(chunkBytes))
	limit := uint64(cmp.Or(request.GetQuery().GetLimit(), defaultStreamLimit))
	innerGm.Expect(result.Header.GetEffectiveLimit()).To(gm.Equal(limit))
	if !result.Header.GetShortCircuit() {
		completion := modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED
		if stats.GetRows() == limit {
			completion = modelv1.StreamCompletion_STREAM_COMPLETION_LIMIT_REACHED
		}
		innerGm.Expect(result.Trailer.GetCompletion()).To(gm.Equal(completion))
	}
	return result, nil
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
	traced := proto.Clone(query).(*measurev1.QueryRequest)
	traced.Trace = true
	streamed, err := CollectStream(ctx, innerGm, sharedContext.Connection, &measurev1.StreamQueryRequest{Query: traced})
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	innerGm.Expect(streamed.Trailer.GetTraceQueryResult().GetSpans()).NotTo(gm.BeEmpty())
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
