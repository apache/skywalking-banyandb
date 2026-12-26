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
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
)

// TestAnalyzeSpanQueryRejectsASecondDistinctIDWithoutQuadraticWork builds an AND chain of 30000 distinct trace IDs. A request
// naming a second distinct ID is invalid, so it must be rejected without comparing every ID with all the earlier ones.
func TestAnalyzeSpanQueryRejectsASecondDistinctIDWithoutQuadraticWork(t *testing.T) {
	criteria := idCriteria("id-0")
	for i := 1; i < 30000; i++ {
		criteria = &modelv1.Criteria{Exp: &modelv1.Criteria_Le{Le: &modelv1.LogicalExpression{
			Op: modelv1.LogicalExpression_LOGICAL_OP_AND, Left: criteria, Right: idCriteria(fmt.Sprintf("id-%d", i)),
		}}}
	}
	types := map[string]databasev1.TagType{"trace_id": databasev1.TagType_TAG_TYPE_STRING, "span_id": databasev1.TagType_TAG_TYPE_STRING}
	start := time.Now()
	_, err := AnalyzeSpanQuery(spanQueryTestRequest(criteria), "trace_id", "span_id", types)
	elapsed := time.Since(start)
	require.ErrorIs(t, err, ErrNotSpanQuery)
	require.Less(t, elapsed, 250*time.Millisecond, "rejecting conflicting IDs must not take quadratic time")
}
