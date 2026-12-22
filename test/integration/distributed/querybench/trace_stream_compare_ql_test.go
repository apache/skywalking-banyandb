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

package querybench

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/grpc"

	bydbqlv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/bydbql/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
)

// qlCasePrefix marks the cases that send the query as a BydbQL statement.
const qlCasePrefix = "ql_"

// bydbqlStatement is query as a BydbQL statement.
func bydbqlStatement(query *tracev1.QueryRequest) *bydbqlv1.QueryRequest {
	var b strings.Builder
	fmt.Fprintf(&b, "SELECT %s FROM TRACE %s IN %s TIME BETWEEN ? AND ?", strings.Join(query.GetTagProjection(), ", "), query.GetName(), query.GetGroups()[0])
	params := []*modelv1.TagValue{
		{Value: &modelv1.TagValue_Timestamp{Timestamp: query.GetTimeRange().GetBegin()}},
		{Value: &modelv1.TagValue_Timestamp{Timestamp: query.GetTimeRange().GetEnd()}},
	}
	if condition := query.GetCriteria().GetCondition(); condition != nil {
		fmt.Fprintf(&b, " WHERE %s IN (?)", condition.GetName())
		params = append(params, condition.GetValue())
	}
	if order := query.GetOrderBy(); order != nil {
		fmt.Fprintf(&b, " ORDER BY %s ASC", order.GetIndexRuleName())
	}
	fmt.Fprintf(&b, " LIMIT %d", query.GetLimit())
	return &bydbqlv1.QueryRequest{Query: b.String(), Params: params}
}

// bydbqlTraceClient answers trace queries through BydbQLService, so the BydbQL cases share the calls and the checks of the
// native ones.
type bydbqlTraceClient struct {
	tracev1.TraceServiceClient
	client bydbqlv1.BydbQLServiceClient
}

func (c bydbqlTraceClient) Query(ctx context.Context, in *tracev1.QueryRequest, opts ...grpc.CallOption) (*tracev1.QueryResponse, error) {
	resp, err := c.client.Query(ctx, bydbqlStatement(in), opts...)
	return resp.GetTraceResult(), err
}

func (c bydbqlTraceClient) StreamQuery(ctx context.Context, in *tracev1.StreamQueryRequest, opts ...grpc.CallOption,
) (tracev1.TraceService_StreamQueryClient, error) {
	stream, err := c.client.StreamQuery(ctx, &bydbqlv1.StreamQueryRequest{Query: bydbqlStatement(in.GetQuery()), Options: in.GetOptions()}, opts...)
	if err != nil {
		return nil, err
	}
	return bydbqlTraceStream{stream: stream}, nil
}

type bydbqlTraceStream struct {
	tracev1.TraceService_StreamQueryClient
	stream bydbqlv1.BydbQLService_StreamQueryClient
}

func (s bydbqlTraceStream) Recv() (*tracev1.StreamQueryResponse, error) {
	event, err := s.stream.Recv()
	if err != nil {
		return nil, err
	}
	switch e := event.GetEvent().(type) {
	case *bydbqlv1.StreamQueryResponse_Header:
		return &tracev1.StreamQueryResponse{Event: &tracev1.StreamQueryResponse_Header{Header: e.Header.GetHeader()}}, nil
	case *bydbqlv1.StreamQueryResponse_TraceChunk:
		return &tracev1.StreamQueryResponse{Event: &tracev1.StreamQueryResponse_Chunk{Chunk: e.TraceChunk}}, nil
	case *bydbqlv1.StreamQueryResponse_Trailer:
		return &tracev1.StreamQueryResponse{Event: &tracev1.StreamQueryResponse_Trailer{Trailer: e.Trailer}}, nil
	case *bydbqlv1.StreamQueryResponse_Progress:
		return &tracev1.StreamQueryResponse{Event: &tracev1.StreamQueryResponse_Progress{Progress: e.Progress}}, nil
	default:
		return nil, fmt.Errorf("unexpected event %T in a trace stream", e)
	}
}

// bydbqlCases returns the point, window and full scan cases as BydbQL cases.
func bydbqlCases(cases []streamCompareCase) []streamCompareCase {
	var out []streamCompareCase
	for _, tc := range cases {
		switch tc.name {
		case "by_id", "window_100", "full":
			tc.name = qlCasePrefix + tc.name
			out = append(out, tc)
		}
	}
	return out
}

func TestBydbqlStatement(t *testing.T) {
	query := &tracev1.QueryRequest{
		Name: "sw", Groups: []string{"traces"}, TagProjection: []string{"service_id", "state"}, TimeRange: &modelv1.TimeRange{}, Limit: 7,
		OrderBy: &modelv1.QueryOrder{IndexRuleName: "timestamp", Sort: modelv1.Sort_SORT_ASC},
	}
	if got, want := bydbqlStatement(query).GetQuery(), "SELECT service_id, state FROM TRACE sw IN traces TIME BETWEEN ? AND ? ORDER BY timestamp ASC LIMIT 7"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	query.OrderBy = nil
	query.Criteria = traceCondition("trace_id", modelv1.Condition_BINARY_OP_IN, strArrayTagValue([]string{"a"}))
	statement := bydbqlStatement(query)
	if want := "SELECT service_id, state FROM TRACE sw IN traces TIME BETWEEN ? AND ? WHERE trace_id IN (?) LIMIT 7"; statement.GetQuery() != want {
		t.Fatalf("got %q, want %q", statement.GetQuery(), want)
	}
	if len(statement.GetParams()) != 3 {
		t.Fatalf("got %d parameters for 3 placeholders", len(statement.GetParams()))
	}
}
