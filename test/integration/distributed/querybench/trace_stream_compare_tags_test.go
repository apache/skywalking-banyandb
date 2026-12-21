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
	"io"
	"testing"
	"time"

	"google.golang.org/grpc"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
)

// cannedTraceClient answers every query with the same traces.
type cannedTraceClient struct {
	tracev1.TraceServiceClient
	traces []*tracev1.Trace
}

func (c *cannedTraceClient) Query(context.Context, *tracev1.QueryRequest, ...grpc.CallOption) (*tracev1.QueryResponse, error) {
	return &tracev1.QueryResponse{Traces: c.traces}, nil
}

func (c *cannedTraceClient) StreamQuery(context.Context, *tracev1.StreamQueryRequest, ...grpc.CallOption) (tracev1.TraceService_StreamQueryClient, error) {
	return &cannedTraceStream{events: []*tracev1.StreamQueryResponse{
		{Event: &tracev1.StreamQueryResponse_Header{Header: &modelv1.StreamHeader{}}},
		{Event: &tracev1.StreamQueryResponse_Chunk{Chunk: &tracev1.TraceChunk{Traces: c.traces}}},
		{Event: &tracev1.StreamQueryResponse_Trailer{Trailer: &modelv1.StreamTrailer{
			Stats:      &modelv1.StreamStats{Rows: uint64(len(c.traces)), Chunks: 1},
			Completion: modelv1.StreamCompletion_STREAM_COMPLETION_EXHAUSTED,
		}}},
	}}, nil
}

type cannedTraceStream struct {
	tracev1.TraceService_StreamQueryClient
	events []*tracev1.StreamQueryResponse
}

func (s *cannedTraceStream) Recv() (*tracev1.StreamQueryResponse, error) {
	if len(s.events) == 0 {
		return nil, io.EOF
	}
	event := s.events[0]
	s.events = s.events[1:]
	return event, nil
}

// The design requires the checksums of the benchmark to cover what the paired comparison covers, which includes the
// projected values. A response with a missing or wrong projected tag must therefore count as a mismatch.
func TestTraceStreamCompareChecksProjectedTags(t *testing.T) {
	const (
		traceCount    = 5
		spansPerTrace = 2
	)
	cfg := Config{
		Engine: engineTrace, Cardinality: traceCount * spansPerTrace, SpansPerTrace: spansPerTrace, SpanDist: spanDistUniform,
		FilterSelectivity: 0.2, SpanBytes: 64,
	}
	shape := deriveTraceShape(cfg.Cardinality, cfg.SpansPerTrace, cfg.SpanDist)
	cases := make(map[string]streamCompareCase)
	for _, tc := range streamCompareCases(cfg, shape, time.Unix(1700000000, 0)) {
		cases[tc.name] = tc
	}
	// Both queries project service_id only. One of the five traces has the selective service svc-0, and the four after it
	// have the services svc-1 to svc-4.
	response := func(first, last int) []*tracev1.Trace {
		var traces []*tracev1.Trace
		for traceIdx := first; traceIdx <= last; traceIdx++ {
			id := fmt.Sprintf("trace-%010d", traceIdx)
			trace := &tracev1.Trace{TraceId: id}
			for spanIdx := range spansPerTrace {
				trace.Spans = append(trace.Spans, &tracev1.Span{
					SpanId: fmt.Sprintf("%s-span-%04d", id, spanIdx),
					Span:   traceSpanPayload(cfg.SpanBytes, id, spanIdx),
					Tags:   []*modelv1.Tag{{Key: "service_id", Value: strTagValue(fmt.Sprintf("svc-%d", traceIdx))}},
				})
			}
			traces = append(traces, trace)
		}
		return traces
	}
	for _, query := range []struct {
		name        string
		first, last int
	}{
		{name: "by_id", first: 2, last: 2},
		{name: "full", first: 0, last: traceCount - 1},
	} {
		tc, found := cases[query.name]
		if !found {
			t.Fatalf("the comparison has no case %s", query.name)
		}
		for _, variant := range []struct {
			change func(*tracev1.Span)
			name   string
			match  bool
		}{
			{name: "correct", match: true, change: func(*tracev1.Span) {}},
			{name: "lost tag", change: func(span *tracev1.Span) { span.Tags = nil }},
			{name: "wrong value", change: func(span *tracev1.Span) { span.Tags[0].Value = strTagValue("svc-wrong") }},
			{name: "null value", change: func(span *tracev1.Span) { span.Tags[0].Value = &modelv1.TagValue{Value: &modelv1.TagValue_Null{}} }},
			{name: "wrong name", change: func(span *tracev1.Span) { span.Tags[0].Key = "endpoint_id" }},
		} {
			traces := response(query.first, query.last)
			variant.change(traces[len(traces)-1].Spans[1])
			client := &cannedTraceClient{traces: traces}
			unary, unaryErr := callUnary(t.Context(), client, &tc)
			if unaryErr != nil {
				t.Fatal(unaryErr)
			}
			if unary.match != variant.match {
				t.Errorf("%s, %s, unary: match is %t, want %t", query.name, variant.name, unary.match, variant.match)
			}
			streamed, streamErr := callStreaming(t.Context(), client, &tc)
			if streamErr != nil {
				t.Fatal(streamErr)
			}
			if streamed.match != variant.match {
				t.Errorf("%s, %s, streamed: match is %t, want %t", query.name, variant.name, streamed.match, variant.match)
			}
		}
	}
}
