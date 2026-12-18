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

	"github.com/apache/skywalking-banyandb/pkg/query/logical"
	"github.com/apache/skywalking-banyandb/pkg/query/model"
)

// TestTraceMergePlanPropagatesInitialGroupScanError covers a group whose scan fails on its
// first pull, which the merge performs while it builds its heap, before the first Next.
func TestTraceMergePlanPropagatesInitialGroupScanError(t *testing.T) {
	errScan := errors.New("group scan failed on the first pull")
	tests := []struct {
		other *mergeErrGroupPlan
		name  string
	}{
		{name: "other group empty", other: &mergeErrGroupPlan{}},
		{name: "other group has traces", other: &mergeErrGroupPlan{results: []model.TraceResult{
			{TID: "trace-a", Key: 1, SpanIDs: []string{"span-a"}, Spans: [][]byte{[]byte("a")}, GroupIndex: 0},
		}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			failing := &mergeErrGroupPlan{tail: model.TraceResult{Error: errScan}}
			plan := &traceMergePlan{subPlans: []logical.Plan{tt.other, failing}, sortByTraceID: true}
			defer plan.Close()

			resultIterator, err := plan.Execute(context.Background())
			require.NoError(t, err)

			// The first merged Next must report the failure instead of a trace or a clean end.
			result, hasNext := resultIterator.Next()
			require.False(t, hasNext)
			require.ErrorIs(t, result.Error, errScan)

			// The merged iterator stays terminated after reporting the error.
			result, hasNext = resultIterator.Next()
			require.False(t, hasNext)
			require.NoError(t, result.Error)
		})
	}
}
