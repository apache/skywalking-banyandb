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

package dquery

import (
	"testing"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/pkg/iter"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// populatedTraceResult is what a data node that ignores exclude_span sends: every span carries its bytes.
func populatedTraceResult() model.TraceResult {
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

func TestBuildTracesFromResultExcludesSpanBytes(t *testing.T) {
	for _, excludeSpan := range []bool{false, true} {
		criteria := &tracev1.QueryRequest{TagProjection: []string{"payload"}, ExcludeSpan: excludeSpan}
		traces, err := BuildTracesFromResult(iter.FromSlice([]model.TraceResult{populatedTraceResult()}), criteria)
		require.NoError(t, err)
		require.Len(t, traces, 1)
		require.Equal(t, "trace-1", traces[0].TraceId)
		require.Len(t, traces[0].Spans, 2)
		for spanIdx, span := range traces[0].Spans {
			require.Equal(t, []string{"span-1", "span-2"}[spanIdx], span.SpanId)
			require.Len(t, span.Tags, 1, "projected tags must be kept")
			require.Equal(t, "payload", span.Tags[0].Key)
			require.Equal(t, []byte{byte(spanIdx + 1)}, span.Tags[0].Value.GetBinaryData())
			if excludeSpan {
				require.Empty(t, span.Span, "exclude_span must drop the span bytes")
			} else {
				require.Equal(t, []byte("raw-"+string(rune('1'+spanIdx))), span.Span, "span bytes are kept by default")
			}
		}
	}
}
