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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/index"
	"github.com/apache/skywalking-banyandb/pkg/query/logical"
)

type MockFilterOp struct {
	eqResults     map[string]map[string]bool
	havingResults map[string]map[string]bool
}

func NewMockFilterOp() *MockFilterOp {
	return &MockFilterOp{
		eqResults:     make(map[string]map[string]bool),
		havingResults: make(map[string]map[string]bool),
	}
}

func (m *MockFilterOp) Eq(tagName string, tagValue string) bool {
	if tagResults, ok := m.eqResults[tagName]; ok {
		if result, ok := tagResults[tagValue]; ok {
			return result
		}
	}
	return false
}

func (m *MockFilterOp) Range(_ string, _ index.RangeOpts) (bool, error) {
	return false, nil
}

func (m *MockFilterOp) Having(tagName string, tagValues []string) bool {
	if tagResults, ok := m.havingResults[tagName]; ok {
		key := ""
		for i, val := range tagValues {
			if i > 0 {
				key += ","
			}
			key += val
		}
		if result, ok := tagResults[key]; ok {
			return result
		}
	}
	return false
}

func (m *MockFilterOp) SetHavingResult(tagName string, tagValues []string, result bool) {
	if m.havingResults[tagName] == nil {
		m.havingResults[tagName] = make(map[string]bool)
	}
	key := ""
	for i, val := range tagValues {
		if i > 0 {
			key += ","
		}
		key += val
	}
	m.havingResults[tagName][key] = result
}

type MockLiteralExpr struct {
	stringValue string
	subExprs    []logical.LiteralExpr
	elements    []string
}

func NewMockLiteralExpr(stringValue string) *MockLiteralExpr {
	return &MockLiteralExpr{
		stringValue: stringValue,
		elements:    []string{stringValue},
	}
}

func NewMockLiteralExprWithSubExprs(subExprs []logical.LiteralExpr) *MockLiteralExpr {
	elements := make([]string, len(subExprs))
	for i, expr := range subExprs {
		elements[i] = expr.String()
	}
	return &MockLiteralExpr{
		subExprs: subExprs,
		elements: elements,
	}
}

func (m *MockLiteralExpr) String() string {
	return m.stringValue
}

func (m *MockLiteralExpr) Elements() []string {
	return m.elements
}

func (m *MockLiteralExpr) Equal(other logical.Expr) bool {
	if o, ok := other.(*MockLiteralExpr); ok {
		return m.stringValue == o.stringValue
	}
	return false
}

func (m *MockLiteralExpr) SubExprs() []logical.LiteralExpr {
	return m.subExprs
}

func (m *MockLiteralExpr) Bytes() [][]byte {
	result := make([][]byte, len(m.elements))
	for i, elem := range m.elements {
		result[i] = []byte(elem)
	}
	return result
}

func (m *MockLiteralExpr) Field(_ index.FieldKey) index.Field {
	return index.Field{}
}

func (m *MockLiteralExpr) RangeOpts(_ bool, _ bool, _ bool) index.RangeOpts {
	return index.RangeOpts{}
}

func TestTraceHavingFilterShouldSkip(t *testing.T) {
	tests := []struct {
		name           string
		tagName        string
		description    string
		subExprStrings []string
		havingResult   bool
		expectedSkip   bool
	}{
		{
			name:           "having matches - should not skip",
			tagName:        "service",
			subExprStrings: []string{"service-1", "service-2"},
			havingResult:   true,
			expectedSkip:   false,
			description:    "should not skip when Having returns true",
		},
		{
			name:           "having doesn't match - should skip",
			tagName:        "service",
			subExprStrings: []string{"service-1", "service-2"},
			havingResult:   false,
			expectedSkip:   true,
			description:    "should skip when Having returns false",
		},
		{
			name:           "single value matches - should not skip",
			tagName:        "endpoint",
			subExprStrings: []string{"/api/v1/users"},
			havingResult:   true,
			expectedSkip:   false,
			description:    "should not skip when single value Having returns true",
		},
		{
			name:           "multiple values no match - should skip",
			tagName:        "endpoint",
			subExprStrings: []string{"/api/v1/unknown", "/api/v2/unknown"},
			havingResult:   false,
			expectedSkip:   true,
			description:    "should skip when multiple values Having returns false",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create mock sub-expressions
			subExprs := make([]logical.LiteralExpr, len(tt.subExprStrings))
			for i, str := range tt.subExprStrings {
				subExprs[i] = NewMockLiteralExpr(str)
			}

			// Create mock expression
			mockExpr := NewMockLiteralExprWithSubExprs(subExprs)

			// Create trace having filter
			filter := &traceHavingFilter{
				expr:    mockExpr,
				op:      "having",
				tagName: tt.tagName,
			}

			// Create mock FilterOp
			mockFilterOp := NewMockFilterOp()
			mockFilterOp.SetHavingResult(tt.tagName, tt.subExprStrings, tt.havingResult)

			// Test ShouldSkip
			result, err := filter.ShouldSkip(mockFilterOp)

			assert.NoError(t, err, tt.description)
			assert.Equal(t, tt.expectedSkip, result, tt.description)
		})
	}
}

func TestTraceHavingFilterShouldSkipNilExpr(t *testing.T) {
	filter := &traceHavingFilter{
		expr:    nil,
		op:      "having",
		tagName: "service",
	}

	mockFilterOp := NewMockFilterOp()

	result, err := filter.ShouldSkip(mockFilterOp)

	assert.NoError(t, err)
	assert.False(t, result, "should not skip when expr is nil")
}

func TestTraceHavingFilterExecutePanics(t *testing.T) {
	filter := &traceHavingFilter{
		expr:    nil,
		op:      "having",
		tagName: "service",
	}

	assert.Panics(t, func() {
		filter.Execute(nil, 0, nil)
	}, "Execute should panic")
}

func TestTraceHavingFilterString(t *testing.T) {
	filter := &traceHavingFilter{
		expr:    nil,
		op:      "having",
		tagName: "service",
	}

	result := filter.String()
	assert.Equal(t, "having:service", result)
}

func TestTraceHavingFilterIntegration(t *testing.T) {
	// Integration test to ensure the filter works with realistic data

	// Create sub-expressions
	subExpr1 := NewMockLiteralExpr("order-service")
	subExpr2 := NewMockLiteralExpr("user-service")

	// Create main expression
	mockExpr := NewMockLiteralExprWithSubExprs([]logical.LiteralExpr{subExpr1, subExpr2})

	// Create filter
	filter := &traceHavingFilter{
		expr:    mockExpr,
		op:      "having",
		tagName: "service_name",
	}

	// Create mock FilterOp that simulates bloom filter behavior
	mockFilterOp := NewMockFilterOp()
	mockFilterOp.SetHavingResult("service_name", []string{"order-service", "user-service"}, true)

	// Test
	shouldSkip, err := filter.ShouldSkip(mockFilterOp)

	assert.NoError(t, err)
	assert.False(t, shouldSkip, "should not skip when services are found")
}

// TestBuildFilterEntityTagNotInCollectedTagNames verifies that entity tags (e.g. serviceInstanceId)
// are NOT included in collectedTagNames. Entity tags are handled by series routing and are not
// stored as tag data in SIDX blocks. Including them shifts TagIdx values in conditionSchema,
// causing wrong tag values to be looked up when filtering non-entity tags like traceState.
func TestBuildFilterEntityTagNotInCollectedTagNames(t *testing.T) {
	trace := &databasev1.Trace{
		Metadata: &commonv1.Metadata{Name: "test", Group: "default"},
		Tags: []*databasev1.TraceTagSpec{
			{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "span_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "timestamp", Type: databasev1.TagType_TAG_TYPE_TIMESTAMP},
			{Name: "service_instance_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "service_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "state", Type: databasev1.TagType_TAG_TYPE_INT},
		},
		TraceIdTagName:   "trace_id",
		SpanIdTagName:    "span_id",
		TimestampTagName: "timestamp",
	}
	traceSchema, schemaErr := BuildSchema(trace, nil)
	assert.NoError(t, schemaErr)

	// service_instance_id is an entity tag
	entityDict := map[string]int{
		"service_id":          0,
		"service_instance_id": 1,
	}
	entity := []*modelv1.TagValue{
		{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: ""}}},
		{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: ""}}},
	}

	// Condition: service_instance_id = "X" AND state = 0
	// service_instance_id is an entity tag: must NOT appear in collectedTagNames.
	// state is a regular tag: must appear in collectedTagNames.
	criteria := &modelv1.Criteria{
		Exp: &modelv1.Criteria_Le{
			Le: &modelv1.LogicalExpression{
				Op: modelv1.LogicalExpression_LOGICAL_OP_AND,
				Left: &modelv1.Criteria{
					Exp: &modelv1.Criteria_Condition{
						Condition: &modelv1.Condition{
							Name:  "service_instance_id",
							Op:    modelv1.Condition_BINARY_OP_EQ,
							Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "instance-1"}}},
						},
					},
				},
				Right: &modelv1.Criteria{
					Exp: &modelv1.Criteria_Condition{
						Condition: &modelv1.Condition{
							Name:  "state",
							Op:    modelv1.Condition_BINARY_OP_EQ,
							Value: &modelv1.TagValue{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: 0}}},
						},
					},
				},
			},
		},
	}
	_, _, collectedTagNames, _, _, _, buildErr := buildTraceFilter( //nolint:dogsled
		criteria, traceSchema, entityDict, entity, "trace_id", "span_id", "")
	assert.NoError(t, buildErr)
	assert.Equal(t, []string{"state"}, collectedTagNames,
		"entity tag service_instance_id must not be in collectedTagNames; only non-entity tag state should appear")
}

// TestBuildFilterDeduplicatesCollectedTagNames verifies that buildFilter deduplicates tag names
// when criteria has multiple conditions on the same tag (e.g. duration > 100 AND duration < 200).
func TestBuildFilterDeduplicatesCollectedTagNames(t *testing.T) {
	trace := &databasev1.Trace{
		Metadata: &commonv1.Metadata{Name: "test", Group: "default"},
		Tags: []*databasev1.TraceTagSpec{
			{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "span_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "timestamp", Type: databasev1.TagType_TAG_TYPE_TIMESTAMP},
			{Name: "duration", Type: databasev1.TagType_TAG_TYPE_INT},
			{Name: "service_id", Type: databasev1.TagType_TAG_TYPE_STRING},
		},
		TraceIdTagName:   "trace_id",
		SpanIdTagName:    "span_id",
		TimestampTagName: "timestamp",
	}
	schema, err := BuildSchema(trace, nil)
	assert.NoError(t, err)
	entityDict := make(map[string]int)
	entity := []*modelv1.TagValue{}

	// Case 1: duration > 100 AND duration < 200 (same tag in both conditions)
	criteria := &modelv1.Criteria{
		Exp: &modelv1.Criteria_Le{
			Le: &modelv1.LogicalExpression{
				Op: modelv1.LogicalExpression_LOGICAL_OP_AND,
				Left: &modelv1.Criteria{
					Exp: &modelv1.Criteria_Condition{
						Condition: &modelv1.Condition{
							Name:  "duration",
							Op:    modelv1.Condition_BINARY_OP_GT,
							Value: &modelv1.TagValue{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: 100}}},
						},
					},
				},
				Right: &modelv1.Criteria{
					Exp: &modelv1.Criteria_Condition{
						Condition: &modelv1.Condition{
							Name:  "duration",
							Op:    modelv1.Condition_BINARY_OP_LT,
							Value: &modelv1.TagValue{Value: &modelv1.TagValue_Int{Int: &modelv1.Int{Value: 200}}},
						},
					},
				},
			},
		},
	}
	_, _, collectedTagNames, _, _, _, err := buildTraceFilter( //nolint:dogsled
		criteria, schema, entityDict, entity, "trace_id", "span_id", "")
	assert.NoError(t, err)
	assert.Equal(t, []string{"duration"}, collectedTagNames, "duration should appear only once")

	// Case 2: service_id = "a" OR service_id = "b" (same tag in both conditions)
	criteriaOR := &modelv1.Criteria{
		Exp: &modelv1.Criteria_Le{
			Le: &modelv1.LogicalExpression{
				Op: modelv1.LogicalExpression_LOGICAL_OP_OR,
				Left: &modelv1.Criteria{
					Exp: &modelv1.Criteria_Condition{
						Condition: &modelv1.Condition{
							Name:  "service_id",
							Op:    modelv1.Condition_BINARY_OP_EQ,
							Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "a"}}},
						},
					},
				},
				Right: &modelv1.Criteria{
					Exp: &modelv1.Criteria_Condition{
						Condition: &modelv1.Condition{
							Name:  "service_id",
							Op:    modelv1.Condition_BINARY_OP_EQ,
							Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "b"}}},
						},
					},
				},
			},
		},
	}
	_, _, collectedTagNamesOR, _, _, _, err := buildTraceFilter( //nolint:dogsled
		criteriaOR, schema, entityDict, entity, "trace_id", "span_id", "")
	assert.NoError(t, err)
	assert.Equal(t, []string{"service_id"}, collectedTagNamesOR, "service_id should appear only once")
}

func TestTraceAnalyzerUsesSelectedIndexRuleEntityLayout(t *testing.T) {
	trace := &databasev1.Trace{
		Metadata:         &commonv1.Metadata{Name: "trace", Group: "default"},
		TraceIdTagName:   "trace_id",
		SpanIdTagName:    "span_id",
		TimestampTagName: "timestamp",
		Tags: []*databasev1.TraceTagSpec{
			{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "span_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "service", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "region", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "duration", Type: databasev1.TagType_TAG_TYPE_INT},
		},
	}
	firstRule := &databasev1.IndexRule{Metadata: &commonv1.Metadata{Name: "first_rule"}, Tags: []string{"service", "duration"}}
	compositeRule := &databasev1.IndexRule{Metadata: &commonv1.Metadata{Name: "custom_composite"}, Tags: []string{"service", "region", "duration"}}
	singleRule := &databasev1.IndexRule{Metadata: &commonv1.Metadata{Name: "custom_single"}, Tags: []string{"duration"}}
	schema, schemaErr := BuildSchema(trace, []*databasev1.IndexRule{firstRule, compositeRule, singleRule})
	assert.NoError(t, schemaErr)

	for _, testCase := range []struct {
		name          string
		indexRuleName string
		wantEntityLen int
	}{
		{name: "non_first_composite", indexRuleName: "custom_composite", wantEntityLen: 2},
		{name: "non_first_single", indexRuleName: "custom_single", wantEntityLen: 0},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			plan, analyzeErr := (&unresolvedTraceTagFilter{
				traceIDTagName: "trace_id",
				spanIDTagName:  "span_id",
				orderByTag:     "duration",
				indexRuleName:  testCase.indexRuleName,
			}).Analyze(schema)
			require.NoError(t, analyzeErr)
			scan, ok := plan.(*localScan)
			require.True(t, ok)
			require.Len(t, scan.entities, 1)
			assert.Len(t, scan.entities[0], testCase.wantEntityLen)
		})
	}
}

// TestBuildTraceFilterRejectsBinaryTagCondition verifies that a condition on a binary tag fails
// at planning time, whatever its operation or value, including "= null" and a binary tag nested
// in a logical expression.
func TestBuildTraceFilterRejectsBinaryTagCondition(t *testing.T) {
	trace := &databasev1.Trace{
		Metadata: &commonv1.Metadata{Name: "test", Group: "default"},
		Tags: []*databasev1.TraceTagSpec{
			{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "span_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "timestamp", Type: databasev1.TagType_TAG_TYPE_TIMESTAMP},
			{Name: "service_id", Type: databasev1.TagType_TAG_TYPE_STRING},
			{Name: "data_binary", Type: databasev1.TagType_TAG_TYPE_DATA_BINARY},
		},
		TraceIdTagName:   "trace_id",
		SpanIdTagName:    "span_id",
		TimestampTagName: "timestamp",
	}
	traceSchema, schemaErr := BuildSchema(trace, nil)
	require.NoError(t, schemaErr)

	nullValue := &modelv1.TagValue{Value: &modelv1.TagValue_Null{}}
	binaryValue := &modelv1.TagValue{Value: &modelv1.TagValue_BinaryData{BinaryData: []byte{0x01}}}
	binaryCondition := func(op modelv1.Condition_BinaryOp, value *modelv1.TagValue) *modelv1.Criteria {
		return &modelv1.Criteria{Exp: &modelv1.Criteria_Condition{Condition: &modelv1.Condition{Name: "data_binary", Op: op, Value: value}}}
	}
	serviceCondition := &modelv1.Criteria{Exp: &modelv1.Criteria_Condition{Condition: &modelv1.Condition{
		Name: "service_id", Op: modelv1.Condition_BINARY_OP_EQ,
		Value: &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: "svc"}}},
	}}}

	tests := []struct {
		criteria *modelv1.Criteria
		name     string
	}{
		{name: "eq null", criteria: binaryCondition(modelv1.Condition_BINARY_OP_EQ, nullValue)},
		{name: "ne null", criteria: binaryCondition(modelv1.Condition_BINARY_OP_NE, nullValue)},
		{name: "eq binary", criteria: binaryCondition(modelv1.Condition_BINARY_OP_EQ, binaryValue)},
		{name: "nested in and", criteria: &modelv1.Criteria{Exp: &modelv1.Criteria_Le{Le: &modelv1.LogicalExpression{
			Op:    modelv1.LogicalExpression_LOGICAL_OP_AND,
			Left:  serviceCondition,
			Right: binaryCondition(modelv1.Condition_BINARY_OP_EQ, nullValue),
		}}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, _, _, _, _, buildErr := buildTraceFilter( //nolint:dogsled
				tt.criteria, traceSchema, map[string]int{}, []*modelv1.TagValue{}, "trace_id", "span_id", "")
			require.ErrorIs(t, buildErr, logical.ErrUnsupportedConditionOp)
			require.ErrorContains(t, buildErr, "binary tags cannot be filtered")
		})
	}

	// A condition on a non-binary tag still plans.
	_, _, _, _, _, _, buildErr := buildTraceFilter( //nolint:dogsled
		serviceCondition, traceSchema, map[string]int{}, []*modelv1.TagValue{}, "trace_id", "span_id", "")
	require.NoError(t, buildErr)
}
