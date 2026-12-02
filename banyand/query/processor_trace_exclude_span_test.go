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

package query

import (
	"testing"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/pkg/iter"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// excludeSpanTestResult is a trace result whose spans still carry their bytes.
func excludeSpanTestResult() model.TraceResult {
	return model.TraceResult{
		TID:     "trace-1",
		Spans:   [][]byte{[]byte("raw-1"), []byte("raw-2")},
		SpanIDs: []string{"span-1", "span-2"},
		Tags: []model.Tag{{Name: "payload", Values: []*modelv1.TagValue{
			{Value: &modelv1.TagValue_BinaryData{BinaryData: []byte{0x01}}},
			{Value: &modelv1.TagValue_BinaryData{BinaryData: []byte{0x02}}},
		}}},
	}
}

func excludeSpanTestPlan() *traceExecutionPlan {
	return &traceExecutionPlan{traceIDTagNames: []string{"trace_id"}, spanIDTagNames: []string{"span_id"}}
}

func TestProcessTraceResultsExcludesSpanBytes(t *testing.T) {
	p := &traceQueryProcessor{}
	for _, excludeSpan := range []bool{false, true} {
		criteria := &tracev1.QueryRequest{TagProjection: []string{"payload", "span_id"}, ExcludeSpan: excludeSpan}
		traces, err := p.processTraceResults(iter.FromSlice([]model.TraceResult{excludeSpanTestResult()}), criteria, excludeSpanTestPlan())
		require.NoError(t, err)
		require.Len(t, traces, 1)
		require.Len(t, traces[0].Spans, 2)
		for spanIdx, span := range traces[0].Spans {
			require.Equal(t, []string{"span-1", "span-2"}[spanIdx], span.SpanId)
			tags := make(map[string]*modelv1.TagValue, len(span.Tags))
			for _, tag := range span.Tags {
				tags[tag.Key] = tag.Value
			}
			require.Equal(t, []byte{byte(spanIdx + 1)}, tags["payload"].GetBinaryData(), "projected tags must be kept")
			require.Equal(t, span.SpanId, tags["span_id"].GetStr().GetValue())
			if excludeSpan {
				require.Empty(t, span.Span, "exclude_span must drop the span bytes")
			} else {
				require.Equal(t, excludeSpanTestResult().Spans[spanIdx], span.Span, "span bytes are kept by default")
			}
		}
	}
}

func TestTraceFrameBuilderExcludesSpanBytes(t *testing.T) {
	for _, excludeSpan := range []bool{false, true} {
		criteria := &tracev1.QueryRequest{TagProjection: []string{"payload", "span_id"}, ExcludeSpan: excludeSpan}
		result := excludeSpanTestResult()
		frame := newTraceFrameBuilder(criteria, excludeSpanTestPlan()).build(&result)
		require.Equal(t, "trace-1", frame.TID)
		require.Equal(t, []string{"span-1", "span-2"}, frame.SpanIDs)
		require.Len(t, frame.Spans, 2, "one span slot per span ID")
		for spanIdx, span := range frame.Spans {
			if excludeSpan {
				require.Nil(t, span, "exclude_span must drop the span bytes")
			} else {
				require.Equal(t, excludeSpanTestResult().Spans[spanIdx], span)
			}
		}
		tags := make(map[string][]*modelv1.TagValue, len(frame.Tags))
		for _, tag := range frame.Tags {
			tags[tag.Name] = tag.Values
		}
		require.Len(t, tags["payload"], 2, "projected tags must be kept")
		require.Equal(t, []byte{0x02}, tags["payload"][1].GetBinaryData())
		require.Len(t, tags["span_id"], 2)
		require.Equal(t, "span-2", tags["span_id"][1].GetStr().GetValue())
	}
}
