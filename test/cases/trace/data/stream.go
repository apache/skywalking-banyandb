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
	"io/fs"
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
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/pkg/test/helpers"
)

// qlTimeClause matches the TIME clause of the .ql files.
var qlTimeClause = regexp.MustCompile(`TIME\s*>\s*('[^']*'|\?)`)

const (
	defaultStreamLimit = 20
	defaultChunkRows   = 256
	defaultChunkBytes  = 2 << 20
)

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
	return collectEvents(innerGm, request.GetOptions(), uint64(cmp.Or(request.GetQuery().GetLimit(), defaultStreamLimit)), func() (*traceEvent, error) {
		event, recvErr := stream.Recv()
		return &traceEvent{
			Header: event.GetHeader(), Trailer: event.GetTrailer(), Rows: event.GetChunk().GetTraces(), Size: uint64(proto.Size(event)),
		}, recvErr
	})
}

// CollectQLStream is CollectStream for a BydbQL trace statement with the given effective limit.
func CollectQLStream(ctx context.Context, innerGm gm.Gomega, conn *grpclib.ClientConn, request *bydbqlv1.StreamQueryRequest, limit uint64) (*StreamedQuery, error) {
	stream, err := bydbqlv1.NewBydbQLServiceClient(conn).StreamQuery(ctx, request)
	if err != nil {
		return &StreamedQuery{}, err
	}
	return collectEvents(innerGm, request.GetOptions(), limit, func() (*traceEvent, error) {
		event, recvErr := stream.Recv()
		if header := event.GetHeader(); header != nil {
			innerGm.Expect(header.GetResultType()).To(gm.Equal(bydbqlv1.StreamQueryResultType_STREAM_QUERY_RESULT_TYPE_TRACE))
		}
		return &traceEvent{
			Header: event.GetHeader().GetHeader(), Trailer: event.GetTrailer(), Rows: event.GetTraceChunk().GetTraces(), Size: uint64(proto.Size(event)),
		}, recvErr
	})
}

// traceEvent is one event of either trace API.
type traceEvent = helpers.StreamEvent[*tracev1.Trace]

func collectEvents(innerGm gm.Gomega, options *modelv1.StreamOptions, limit uint64, recv func() (*traceEvent, error)) (*StreamedQuery, error) {
	result, err := helpers.CollectStreamEvents(innerGm, helpers.StreamContract{
		Options: options, DefaultChunkRows: defaultChunkRows, DefaultChunkBytes: defaultChunkBytes, Limit: limit,
	}, recv)
	return &StreamedQuery{Header: result.Header, Trailer: result.Trailer, Traces: result.Rows}, err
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
		if _, missing := fs.Stat(qlFS, "input/"+args.Input+".ql"); missing != nil {
			return
		}
		result, streamErr = CollectQLStream(ctx, innerGm, sharedContext.Connection,
			&bydbqlv1.StreamQueryRequest{Query: qlRequest(innerGm, args, query)}, uint64(cmp.Or(query.GetLimit(), defaultStreamLimit)))
		innerGm.Expect(streamErr).To(gm.HaveOccurred())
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
	for _, options := range helpers.StreamOptionSets {
		streamed, streamErr := CollectStream(ctx, innerGm, sharedContext.Connection, &tracev1.StreamQueryRequest{Query: query, Options: options})
		innerGm.Expect(streamErr).NotTo(gm.HaveOccurred(), "options %v", options)
		expectStreamed(innerGm, args, query, unary.Traces, streamed, options)
	}
	traced := proto.Clone(query).(*tracev1.QueryRequest)
	traced.Trace = true
	streamed, err := CollectStream(ctx, innerGm, sharedContext.Connection, &tracev1.StreamQueryRequest{Query: traced})
	innerGm.Expect(err).NotTo(gm.HaveOccurred())
	innerGm.Expect(streamed.Trailer.GetTraceQueryResult().GetSpans()).NotTo(gm.BeEmpty())
	verifyQLStream(ctx, innerGm, sharedContext.Connection, args, query)
}

// expectStreamed compares a streamed result with the fixture and with the unary result of the same query.
func expectStreamed(innerGm gm.Gomega, args helpers.Args, query *tracev1.QueryRequest, unary []*tracev1.Trace,
	streamed *StreamedQuery, options *modelv1.StreamOptions,
) {
	traces := streamed.Traces
	if streamed.Header.GetResultSemantics() != modelv1.StreamResultSemantics_STREAM_RESULT_SEMANTICS_QUERY_EQUIVALENT {
		innerGm.Expect(query.GetOrderBy().GetIndexRuleName()).NotTo(gm.BeEmpty(), "trace ID order gives the unary result")
		innerGm.Expect(len(query.GetGroups())+len(query.GetStages())).To(gm.BeNumerically(">", 1), "one group in one stage gives the unary result")
		traces = RegroupTraces(traces)
	}
	if args.WantEmpty {
		innerGm.Expect(traces).To(gm.BeEmpty())
		return
	}
	expectWanted(innerGm, args, &tracev1.QueryResponse{Traces: cloneTraces(traces)})
	innerGm.Expect(gocmp.Diff(normalizeSpans(unary), normalizeSpans(traces), protocmp.Transform())).To(gm.BeEmpty(),
		"the streamed result (+) must be the unary result (-), options %v", options)
}

// verifyQLStream verifies the BydbQL form of the query in the same way: its stream returns the wanted result and that
// of the unary BydbQL query.
func verifyQLStream(ctx context.Context, innerGm gm.Gomega, conn *grpclib.ClientConn, args helpers.Args, query *tracev1.QueryRequest) {
	request := qlRequest(innerGm, args, query)
	unary, err := bydbqlv1.NewBydbQLServiceClient(conn).Query(ctx, request)
	innerGm.Expect(err).NotTo(gm.HaveOccurred(), request.GetQuery())
	limit := uint64(cmp.Or(query.GetLimit(), defaultStreamLimit))
	for _, options := range helpers.StreamOptionSets {
		streamed, streamErr := CollectQLStream(ctx, innerGm, conn, &bydbqlv1.StreamQueryRequest{Query: request, Options: options}, limit)
		innerGm.Expect(streamErr).NotTo(gm.HaveOccurred(), "%s, options %v", request.GetQuery(), options)
		expectStreamed(innerGm, args, query, unary.GetTraceResult().GetTraces(), streamed, options)
	}
}

// qlRequest returns the .ql statement of args over the time range of query. The files have a window relative to now, so
// that window is replaced by two bound parameters.
func qlRequest(innerGm gm.Gomega, args helpers.Args, query *tracev1.QueryRequest) *bydbqlv1.QueryRequest {
	statement, params := readQL(innerGm, args)
	window := qlTimeClause.FindStringIndex(statement)
	innerGm.Expect(window).NotTo(gm.BeNil(), "no TIME clause in %s", statement)
	if strings.HasSuffix(statement[:window[1]], "?") {
		params = params[1:]
	}
	statement = statement[:window[0]] + "TIME BETWEEN ? AND ?" + statement[window[1]:]
	return &bydbqlv1.QueryRequest{Query: statement, Params: append([]*modelv1.TagValue{
		{Value: &modelv1.TagValue_Timestamp{Timestamp: query.GetTimeRange().GetBegin()}},
		{Value: &modelv1.TagValue_Timestamp{Timestamp: query.GetTimeRange().GetEnd()}},
	}, params...)}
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
