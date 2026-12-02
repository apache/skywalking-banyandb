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

package grpc

import (
	"testing"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
)

// internalTracesFromOldDataNode is what a data node that ignores exclude_span returns: every span carries its bytes.
func internalTracesFromOldDataNode() []*tracev1.InternalTrace {
	tag := &modelv1.Tag{Key: "duration", Value: &modelv1.TagValue{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: 10}}}}
	return []*tracev1.InternalTrace{
		{
			TraceId: "trace-1",
			Spans: []*tracev1.Span{
				{SpanId: "span-1", Span: []byte("raw-1"), Tags: []*modelv1.Tag{tag}},
				{SpanId: "span-2", Span: []byte("raw-2"), Tags: []*modelv1.Tag{tag}},
			},
		},
		{
			TraceId: "trace-2",
			Spans:   []*tracev1.Span{{SpanId: "span-3", Span: []byte("raw-3")}},
		},
	}
}

func TestTraceQueryResponseClearsSpansWhenExcluded(t *testing.T) {
	traces := buildTracesFromInternal(internalTracesFromOldDataNode(), true)

	require.Len(t, traces, 2)
	require.Equal(t, "trace-1", traces[0].TraceId)
	require.Equal(t, "trace-2", traces[1].TraceId)
	var spanIDs []string
	for _, trace := range traces {
		for _, span := range trace.Spans {
			require.Empty(t, span.Span, "span %s must not carry its raw bytes", span.SpanId)
			spanIDs = append(spanIDs, span.SpanId)
		}
	}
	require.Equal(t, []string{"span-1", "span-2", "span-3"}, spanIDs)
	require.Len(t, traces[0].Spans[0].Tags, 1, "projected tags must be kept")
	require.Equal(t, "duration", traces[0].Spans[0].Tags[0].Key)
}

func TestTraceQueryResponseKeepsSpansByDefault(t *testing.T) {
	traces := buildTracesFromInternal(internalTracesFromOldDataNode(), false)

	require.Len(t, traces, 2)
	require.Equal(t, []byte("raw-1"), traces[0].Spans[0].Span)
	require.Equal(t, []byte("raw-2"), traces[0].Spans[1].Span)
	require.Equal(t, []byte("raw-3"), traces[1].Spans[0].Span)
}
