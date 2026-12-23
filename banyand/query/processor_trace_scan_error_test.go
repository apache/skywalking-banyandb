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
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// partialScanIterator yields two traces and then reports errScan with hasNext == false,
// the contract the local scan and limit iterators follow on a scan failure.
func partialScanIterator(errScan error) traceIterFunc {
	results := []model.TraceResult{
		{TID: "trace-1", Key: 1, SpanIDs: []string{"span-1"}, Spans: [][]byte{[]byte("s1")}},
		{TID: "trace-2", Key: 2, SpanIDs: []string{"span-2"}, Spans: [][]byte{[]byte("s2")}},
	}
	idx := 0
	return func() (model.TraceResult, bool) {
		if idx < len(results) {
			idx++
			return results[idx-1], true
		}
		return model.TraceResult{Error: errScan}, false
	}
}

func TestTraceQueryProcessorFailsOnPartialScanError(t *testing.T) {
	errScan := errors.New("scan failed part way through")
	criteria := &tracev1.QueryRequest{TagProjection: []string{"trace_id", "span_id"}}
	plan := &traceExecutionPlan{traceIDTagNames: []string{"trace_id"}, spanIDTagNames: []string{"span_id"}}
	p := &traceQueryProcessor{}

	t.Run("processTraceResults", func(t *testing.T) {
		traces, err := p.processTraceResults(partialScanIterator(errScan), criteria, plan)
		require.ErrorIs(t, err, errScan)
		require.Nil(t, traces)
	})
	t.Run("buildFrameTraceResults", func(t *testing.T) {
		results, err := p.buildFrameTraceResults(partialScanIterator(errScan), criteria, plan)
		require.ErrorIs(t, err, errScan)
		require.Nil(t, results)
	})
}
