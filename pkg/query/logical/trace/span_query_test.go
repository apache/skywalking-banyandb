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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	tracev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/trace/v1"
)

func spanQueryTestRequest(criteria *modelv1.Criteria, projection ...string) *tracev1.QueryRequest {
	return &tracev1.QueryRequest{
		Groups: []string{"g"}, Name: "n", Criteria: criteria, TagProjection: projection,
		TimeRange: &modelv1.TimeRange{Begin: timestamppb.New(time.Unix(0, 0)), End: timestamppb.New(time.Unix(3600, 0))},
	}
}

func idCriteria(id string) *modelv1.Criteria {
	return &modelv1.Criteria{Exp: &modelv1.Criteria_Condition{Condition: &modelv1.Condition{
		Name: "trace_id", Op: modelv1.Condition_BINARY_OP_EQ,
		Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: id}}},
	}}}
}

func TestAnalyzeSpanQuery(t *testing.T) {
	types := map[string]databasev1.TagType{
		"trace_id": databasev1.TagType_TAG_TYPE_STRING, "span_id": databasev1.TagType_TAG_TYPE_STRING,
		"svc": databasev1.TagType_TAG_TYPE_STRING, "code": databasev1.TagType_TAG_TYPE_INT,
	}
	spec, err := AnalyzeSpanQuery(spanQueryTestRequest(idCriteria("t1"), "code", "trace_id", "svc", "code", "span_id"), "trace_id", "span_id", types)
	require.NoError(t, err)
	require.Equal(t, "t1", spec.TraceID)
	require.Equal(t, []string{"code", "svc"}, spec.Tags, "the requested order is kept, identity tags and repeats are dropped")

	tautology := &modelv1.Criteria{Exp: &modelv1.Criteria_Le{Le: &modelv1.LogicalExpression{
		Op: modelv1.LogicalExpression_LOGICAL_OP_AND, Left: idCriteria("t1"), Right: idCriteria("t1"),
	}}}
	spec, err = AnalyzeSpanQuery(spanQueryTestRequest(tautology), "trace_id", "span_id", types)
	require.NoError(t, err)
	require.Equal(t, "t1", spec.TraceID)

	conflicting := &modelv1.Criteria{Exp: &modelv1.Criteria_Le{Le: &modelv1.LogicalExpression{
		Op: modelv1.LogicalExpression_LOGICAL_OP_AND, Left: idCriteria("t1"), Right: idCriteria("t2"),
	}}}
	disjunction := &modelv1.Criteria{Exp: &modelv1.Criteria_Le{Le: &modelv1.LogicalExpression{
		Op: modelv1.LogicalExpression_LOGICAL_OP_OR, Left: idCriteria("t1"), Right: idCriteria("t1"),
	}}}
	for name, req := range map[string]*tracev1.QueryRequest{
		"conflicting IDs": spanQueryTestRequest(conflicting),
		"OR":              spanQueryTestRequest(disjunction),
		"no criteria":     spanQueryTestRequest(nil),
		"unknown tag":     spanQueryTestRequest(idCriteria("t1"), "nope"),
	} {
		_, err = AnalyzeSpanQuery(req, "trace_id", "span_id", types)
		require.ErrorIs(t, err, ErrNotSpanQuery, name)
	}
}
