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
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/iter"
	"github.com/apache/skywalking-banyandb/pkg/query/logical"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// mergeErrGroupIterator yields its results and then ends with tail, returned with hasNext == false.
// A tail with Error set follows the contract of the local scan and limit iterators on a scan failure.
type mergeErrGroupIterator struct {
	tail    model.TraceResult
	results []model.TraceResult
}

func (m *mergeErrGroupIterator) Next() (model.TraceResult, bool) {
	if len(m.results) > 0 {
		r := m.results[0]
		m.results = m.results[1:]
		return r, true
	}
	return m.tail, false
}

// mergeErrGroupPlan is a per-group sub-plan of the merge; only Execute and Close are used by traceMergePlan.
type mergeErrGroupPlan struct {
	logical.Plan
	tail    model.TraceResult
	results []model.TraceResult
}

func (p *mergeErrGroupPlan) Execute(context.Context) (iter.Iterator[model.TraceResult], error) {
	return &mergeErrGroupIterator{results: p.results, tail: p.tail}, nil
}

func (p *mergeErrGroupPlan) Close() {}

func TestTraceMergePlanPropagatesGroupScanError(t *testing.T) {
	errScan := errors.New("group scan failed part way through")
	healthy := &mergeErrGroupPlan{results: []model.TraceResult{
		{TID: "trace-a", Key: 1, SpanIDs: []string{"span-a"}, Spans: [][]byte{[]byte("a")}, GroupIndex: 0},
		{TID: "trace-c", Key: 3, SpanIDs: []string{"span-c"}, Spans: [][]byte{[]byte("c")}, GroupIndex: 0},
	}}
	failing := &mergeErrGroupPlan{
		results: []model.TraceResult{
			{TID: "trace-b", Key: 2, SpanIDs: []string{"span-b"}, Spans: [][]byte{[]byte("b")}, GroupIndex: 1},
		},
		tail: model.TraceResult{Error: errScan},
	}
	plan := &traceMergePlan{subPlans: []logical.Plan{healthy, failing}, sortByTraceID: true}
	defer plan.Close()

	resultIterator, err := plan.Execute(context.Background())
	require.NoError(t, err)

	var gotErr error
	var collected []string
	// Bounded drain: the merged stream has at most three traces plus the error.
	for i := 0; i < 10; i++ {
		result, hasNext := resultIterator.Next()
		if result.Error != nil {
			gotErr = result.Error
			break
		}
		if !hasNext {
			break
		}
		collected = append(collected, result.TID)
	}

	// A group that fails part way through must fail the merged query instead of ending it cleanly
	// with the traces collected so far (apache/skywalking#14329).
	require.ErrorIsf(t, gotErr, errScan, "merged iterator ended without the group scan error after returning %v", collected)
}
