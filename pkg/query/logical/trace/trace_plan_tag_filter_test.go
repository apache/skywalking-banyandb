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

package trace

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/query/logical"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

type stubTagFilter struct {
	err error
}

func (f stubTagFilter) Match(logical.TagValueIndexAccessor, logical.TagSpecRegistry) (bool, error) {
	return f.err == nil, f.err
}

func (f stubTagFilter) String() string { return "stub" }

type scriptedTraceIterator struct {
	steps []scriptedTraceStep
}

type scriptedTraceStep struct {
	result  model.TraceResult
	hasNext bool
}

func (s *scriptedTraceIterator) Next() (model.TraceResult, bool) {
	if len(s.steps) == 0 {
		return model.TraceResult{}, false
	}
	step := s.steps[0]
	s.steps = s.steps[1:]
	return step.result, step.hasNext
}

func TestTraceTagFilterIteratorPropagatesErrors(t *testing.T) {
	errScan := errors.New("scan failed")
	validTrace := model.TraceResult{TID: "trace-1", SpanIDs: []string{"span-1"}, Spans: [][]byte{[]byte("s1")}}

	tests := []struct {
		name      string
		filterErr error
		wantErr   error
		steps     []scriptedTraceStep
		wantFirst bool
	}{
		{
			name:      "source error with hasNext false after a match",
			steps:     []scriptedTraceStep{{result: validTrace, hasNext: true}, {result: model.TraceResult{Error: errScan}, hasNext: false}},
			wantErr:   errScan,
			wantFirst: true,
		},
		{
			name:    "source error with hasNext true",
			steps:   []scriptedTraceStep{{result: model.TraceResult{Error: errScan}, hasNext: true}, {result: validTrace, hasNext: true}},
			wantErr: errScan,
		},
		{
			name:      "tag filter match error",
			steps:     []scriptedTraceStep{{result: validTrace, hasNext: true}},
			filterErr: errScan,
			wantErr:   errScan,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			it := &traceTagFilterIterator{
				sourceIterator: &scriptedTraceIterator{steps: tt.steps},
				tagFilter:      stubTagFilter{err: tt.filterErr},
			}
			if tt.wantFirst {
				result, hasNext := it.Next()
				require.True(t, hasNext)
				require.NoError(t, result.Error)
				require.Equal(t, "trace-1", result.TID)
			}
			result, hasNext := it.Next()
			require.False(t, hasNext)
			require.ErrorIs(t, result.Error, tt.wantErr)

			// The iterator stays terminated after reporting the error.
			result, hasNext = it.Next()
			require.False(t, hasNext)
			require.NoError(t, result.Error)
		})
	}
}
