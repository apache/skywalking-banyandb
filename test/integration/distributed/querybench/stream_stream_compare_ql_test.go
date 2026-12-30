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
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
)

// bydbqlStreamStatement renders a stream QueryRequest as a BydbQL statement.
func bydbqlStreamStatement(query *streamv1.QueryRequest) *bydbqlv1.QueryRequest {
	var tags []string
	for _, fam := range query.GetProjection().GetTagFamilies() {
		tags = append(tags, fam.GetTags()...)
	}
	projection := "*"
	if len(tags) > 0 {
		projection = strings.Join(tags, ", ")
	}
	var b strings.Builder
	fmt.Fprintf(&b, "SELECT %s FROM STREAM %s IN %s TIME BETWEEN ? AND ?", projection, query.GetName(), strings.Join(query.GetGroups(), ", "))
	params := []*modelv1.TagValue{
		{Value: &modelv1.TagValue_Timestamp{Timestamp: query.GetTimeRange().GetBegin()}},
		{Value: &modelv1.TagValue_Timestamp{Timestamp: query.GetTimeRange().GetEnd()}},
	}
	if criteria := query.GetCriteria(); criteria != nil {
		cond := criteria.GetCondition()
		if cond == nil || cond.GetOp() != modelv1.Condition_BINARY_OP_EQ {
			panic(fmt.Sprintf("unsupported stream compare criteria: %v", criteria))
		}
		fmt.Fprintf(&b, " WHERE %s = ?", cond.GetName())
		params = append(params, cond.GetValue())
	}
	if order := query.GetOrderBy(); order != nil {
		dir := "ASC"
		if order.GetSort() == modelv1.Sort_SORT_DESC {
			dir = "DESC"
		}
		if rule := order.GetIndexRuleName(); rule != "" {
			fmt.Fprintf(&b, " ORDER BY %s %s", rule, dir)
		} else {
			fmt.Fprintf(&b, " ORDER BY %s", dir)
		}
	}
	if limit := query.GetLimit(); limit > 0 {
		fmt.Fprintf(&b, " LIMIT %d", limit)
	}
	if offset := query.GetOffset(); offset > 0 {
		fmt.Fprintf(&b, " OFFSET %d", offset)
	}
	return &bydbqlv1.QueryRequest{Query: b.String(), Params: params}
}

// bydbqlStreamClient answers stream queries through BydbQLService so BydbQL cases share the comparison loop.
type bydbqlStreamClient struct {
	streamv1.StreamServiceClient
	client bydbqlv1.BydbQLServiceClient
}

func (c bydbqlStreamClient) Query(ctx context.Context, in *streamv1.QueryRequest, opts ...grpc.CallOption) (*streamv1.QueryResponse, error) {
	resp, err := c.client.Query(ctx, bydbqlStreamStatement(in), opts...)
	return resp.GetStreamResult(), err
}

func (c bydbqlStreamClient) StreamQuery(ctx context.Context, in *streamv1.StreamQueryRequest, opts ...grpc.CallOption,
) (streamv1.StreamService_StreamQueryClient, error) {
	stream, err := c.client.StreamQuery(ctx, &bydbqlv1.StreamQueryRequest{Query: bydbqlStreamStatement(in.GetQuery()), Options: in.GetOptions()}, opts...)
	if err != nil {
		return nil, err
	}
	return bydbqlStreamStream{stream: stream}, nil
}

type bydbqlStreamStream struct {
	streamv1.StreamService_StreamQueryClient
	stream bydbqlv1.BydbQLService_StreamQueryClient
}

func (s bydbqlStreamStream) Recv() (*streamv1.StreamQueryResponse, error) {
	event, err := s.stream.Recv()
	if err != nil {
		return nil, err
	}
	switch e := event.GetEvent().(type) {
	case *bydbqlv1.StreamQueryResponse_Header:
		return &streamv1.StreamQueryResponse{Event: &streamv1.StreamQueryResponse_Header{Header: e.Header.GetHeader()}}, nil
	case *bydbqlv1.StreamQueryResponse_StreamChunk:
		return &streamv1.StreamQueryResponse{Event: &streamv1.StreamQueryResponse_Chunk{Chunk: e.StreamChunk}}, nil
	case *bydbqlv1.StreamQueryResponse_Trailer:
		return &streamv1.StreamQueryResponse{Event: &streamv1.StreamQueryResponse_Trailer{Trailer: e.Trailer}}, nil
	case *bydbqlv1.StreamQueryResponse_Progress:
		return &streamv1.StreamQueryResponse{Event: &streamv1.StreamQueryResponse_Progress{Progress: e.Progress}}, nil
	default:
		return nil, fmt.Errorf("unexpected event %T in a stream query", e)
	}
}

// bydbqlStreamCases wraps the stream model compare cases as BydbQL cases.
func bydbqlStreamCases(cases []streamModelCompareCase) []streamModelCompareCase {
	out := make([]streamModelCompareCase, len(cases))
	for i, tc := range cases {
		tc.name = qlCasePrefix + tc.name
		out[i] = tc
	}
	return out
}

func TestBydbqlStreamStatement(t *testing.T) {
	query := &streamv1.QueryRequest{
		Name:   "sw",
		Groups: []string{"default"},
		Projection: &modelv1.TagProjection{
			TagFamilies: []*modelv1.TagProjection_TagFamily{{Name: "searchable", Tags: []string{"trace_id", "service_id"}}},
		},
		TimeRange: &modelv1.TimeRange{},
		OrderBy:   &modelv1.QueryOrder{Sort: modelv1.Sort_SORT_ASC},
		Limit:     100,
	}
	statement := bydbqlStreamStatement(query)
	want := "SELECT trace_id, service_id FROM STREAM sw IN default TIME BETWEEN ? AND ? ORDER BY ASC LIMIT 100"
	if statement.GetQuery() != want {
		t.Fatalf("got %q, want %q", statement.GetQuery(), want)
	}
	if len(statement.GetParams()) != 2 {
		t.Fatalf("got %d parameters for 2 placeholders", len(statement.GetParams()))
	}

	query.Criteria = &modelv1.Criteria{Exp: &modelv1.Criteria_Condition{Condition: &modelv1.Condition{
		Name: "service_id", Op: modelv1.Condition_BINARY_OP_EQ,
		Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "svc-0"}}},
	}}}
	query.OrderBy = &modelv1.QueryOrder{IndexRuleName: "duration", Sort: modelv1.Sort_SORT_DESC}
	query.Offset = 5
	statement = bydbqlStreamStatement(query)
	want = "SELECT trace_id, service_id FROM STREAM sw IN default TIME BETWEEN ? AND ? WHERE service_id = ? ORDER BY duration DESC LIMIT 100 OFFSET 5"
	if statement.GetQuery() != want {
		t.Fatalf("got %q, want %q", statement.GetQuery(), want)
	}
	if len(statement.GetParams()) != 3 {
		t.Fatalf("got %d parameters for 3 placeholders", len(statement.GetParams()))
	}
}
