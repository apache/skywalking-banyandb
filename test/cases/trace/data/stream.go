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

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/pkg/test/helpers"
)

const (
	defaultStreamLimit = 20
	defaultChunkRows   = 256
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
	Header  *modelv1.StreamHeader
	Trailer *modelv1.StreamTrailer
	Traces  []*tracev1.Trace
}

// CollectStream runs a streamed query to its end and checks the order of the events, the bounds of every chunk and the
// statistics of the trailer. It returns the status error of a failed query, which must not have had a trailer.
func CollectStream(ctx context.Context, innerGm gm.Gomega, conn *grpclib.ClientConn, request *tracev1.StreamQueryRequest) (*StreamedQuery, error) {
	stream, err := tracev1.NewTraceServiceClient(conn).StreamQuery(ctx, request)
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
		traces := event.GetChunk().GetTraces()
		innerGm.Expect(traces).NotTo(gm.BeEmpty(), "a chunk must not be empty, and progress was not requested")
		innerGm.Expect(len(traces)).To(gm.BeNumerically("<=", maxRows))
		if len(traces) > 1 {
			innerGm.Expect(uint64(proto.Size(event))).To(gm.BeNumerically("<=", maxBytes))
		}
		chunks++
		chunkBytes += uint64(proto.Size(event))
		result.Traces = append(result.Traces, traces...)
	}
	innerGm.Expect(result.Trailer).NotTo(gm.BeNil(), "a successful stream must have a trailer")
	stats := result.Trailer.GetStats()
	innerGm.Expect(stats.GetRows()).To(gm.Equal(uint64(len(result.Traces))))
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
	i, err := inputFS.ReadFile("input/" + args.Input + ".yml")
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	query := &tracev1.QueryRequest{}
	helpers.UnmarshalYAML(i, query)
	query.TimeRange = helpers.TimeRange(args, sharedContext)
	query.Stages = args.Stages
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if args.WantErr {
		result, streamErr := CollectStream(ctx, innerGm, sharedContext.Connection, &tracev1.StreamQueryRequest{Query: query})
		innerGm.Expect(streamErr).To(gm.HaveOccurred())
		// A filter that only the storage can reject fails after the header, but never after a trace.
		innerGm.Expect(result.Traces).To(gm.BeEmpty())
		return
	}
	unary, err := tracev1.NewTraceServiceClient(sharedContext.Connection).Query(ctx, query)
	innerGm.Expect(err).NotTo(gm.HaveOccurred(), query.String())
	if args.WantEmpty {
		innerGm.Expect(unary.Traces).To(gm.BeEmpty())
	} else {
		expectWanted(innerGm, args, proto.Clone(unary).(*tracev1.QueryResponse))
	}
	for _, options := range streamOptionSets {
		streamed, streamErr := CollectStream(ctx, innerGm, sharedContext.Connection, &tracev1.StreamQueryRequest{Query: query, Options: options})
		innerGm.Expect(streamErr).NotTo(gm.HaveOccurred(), "options %v", options)
		traces := streamed.Traces
		if streamed.Header.GetResultSemantics() != modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT {
			innerGm.Expect(query.GetOrderBy().GetIndexRuleName()).NotTo(gm.BeEmpty(), "trace ID order gives the unary result")
			innerGm.Expect(len(query.GetGroups())+len(query.GetStages())).To(gm.BeNumerically(">", 1), "one group in one stage gives the unary result")
			traces = RegroupTraces(traces)
		}
		if args.WantEmpty {
			innerGm.Expect(traces).To(gm.BeEmpty())
			continue
		}
		expectWanted(innerGm, args, &tracev1.QueryResponse{Traces: cloneTraces(traces)})
		innerGm.Expect(gocmp.Diff(normalizeSpans(unary.Traces), normalizeSpans(traces), protocmp.Transform())).To(gm.BeEmpty(),
			"the streamed result (+) must be the unary result (-), options %v", options)
	}
	traced := proto.Clone(query).(*tracev1.QueryRequest)
	traced.Trace = true
	streamed, err := CollectStream(ctx, innerGm, sharedContext.Connection, &tracev1.StreamQueryRequest{Query: traced})
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	innerGm.Expect(streamed.Trailer.GetTraceQueryResult().GetSpans()).NotTo(gm.BeEmpty())
}

// RegroupTraces merges the entries with one trace ID into the first of them, as a client does that needs the whole
// traces of a query with the semantics TRACE_EQUAL_KEY_RUNS.
func RegroupTraces(entries []*tracev1.Trace) []*tracev1.Trace {
	var out []*tracev1.Trace
	byID := make(map[string]*tracev1.Trace)
	for _, entry := range entries {
		merged, ok := byID[entry.GetTraceId()]
		if !ok {
			merged = proto.Clone(entry).(*tracev1.Trace)
			byID[entry.GetTraceId()] = merged
			out = append(out, merged)
			continue
		}
		merged.Spans = append(merged.Spans, entry.GetSpans()...)
	}
	return out
}

func cloneTraces(traces []*tracev1.Trace) []*tracev1.Trace {
	out := make([]*tracev1.Trace, 0, len(traces))
	for _, trace := range traces {
		out = append(out, proto.Clone(trace).(*tracev1.Trace))
	}
	return out
}

// normalizeSpans copies the traces in their order, with their spans, whose order is unspecified, sorted.
func normalizeSpans(traces []*tracev1.Trace) []*tracev1.Trace {
	out := cloneTraces(traces)
	for _, trace := range out {
		slices.SortFunc(trace.Spans, compareSpans)
	}
	return out
}
