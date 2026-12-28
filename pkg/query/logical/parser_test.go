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

package logical

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	pbv1 "github.com/apache/skywalking-banyandb/pkg/pb/v1"
)

const (
	opAnd = modelv1.LogicalExpression_LOGICAL_OP_AND
	opOr  = modelv1.LogicalExpression_LOGICAL_OP_OR
)

func TestMergeEntities(t *testing.T) {
	for _, tc := range []struct {
		name  string
		left  string
		right string
		want  string
		op    modelv1.LogicalExpression_LogicalOp
	}{
		{name: "IN and EQ", op: opAnd, left: "a/* b/*", right: "*/x", want: "a/x b/x"},
		{name: "EQ and IN", op: opAnd, left: "*/x", right: "a/* b/*", want: "a/x b/x"},
		{name: "IN and IN", op: opAnd, left: "a/* b/*", right: "*/x */y", want: "a/x a/y b/x b/y"},
		{name: "IN and IN on the same tag", op: opAnd, left: "a/* b/*", right: "b/* c/*", want: "b/*"},
		{name: "IN and IN without a common value", op: opAnd, left: "a/* b/*", right: "c/* d/*"},
		{name: "alternatives of whole tuples", op: opAnd, left: "a/x b/y", right: "*/x */z", want: "a/x"},
		{name: "EQ and EQ", op: opAnd, left: "a/*", right: "*/x", want: "a/x"},
		{name: "EQ and EQ without a common value", op: opAnd, left: "a/*", right: "b/*"},
		{name: "IN and another tag", op: opAnd, left: "a/* b/*", right: "*/*", want: "a/* b/*"},
		{name: "nothing and another tag", op: opAnd, right: "*/*"},
		{name: "nothing or EQ", op: opOr, right: "a/*", want: "a/*"},
		{name: "EQ or nothing", op: opOr, left: "a/*", want: "a/*"},
		{name: "EQ or EQ", op: opOr, left: "a/*", right: "b/*", want: "a/* b/*"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := MergeEntities(tc.op, entityTuples("*/*")[0], entityTuples(tc.left), entityTuples(tc.right))
			require.NoError(t, err)
			require.Equal(t, entityTuples(tc.want), got)
		})
	}
}

func TestMergeEntitiesLimitsExpansion(t *testing.T) {
	alternatives := func(format string, count int) [][]*modelv1.TagValue {
		tuples := make([]string, count)
		for i := range tuples {
			tuples[i] = fmt.Sprintf(format, i)
		}
		return entityTuples(strings.Join(tuples, " "))
	}
	input := entityTuples("*/*")[0]

	got, err := MergeEntities(opAnd, input, alternatives("a%d/*", 16), alternatives("*/x%d", 32))
	require.NoError(t, err)
	require.Len(t, got, 512)
	_, err = MergeEntities(opAnd, input, alternatives("a%d/*", 19), alternatives("*/x%d", 27))
	require.ErrorIs(t, err, ErrUnsupportedConditionValue)
	got, err = MergeEntities(opAnd, input, alternatives("a%d/*", 1000), entityTuples("*/x"))
	require.NoError(t, err)
	require.Len(t, got, 1000, "a long IN list that does not expand is not limited")
}

// entityTuples parses space separated tuples of two tags, such as "a/x b/*". A star is any value.
func entityTuples(text string) [][]*modelv1.TagValue {
	var tuples [][]*modelv1.TagValue
	for _, tuple := range strings.Fields(text) {
		var values []*modelv1.TagValue
		for _, value := range strings.Split(tuple, "/") {
			if value == "*" {
				values = append(values, pbv1.AnyTagValue)
				continue
			}
			values = append(values, &modelv1.TagValue{Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: value}}})
		}
		tuples = append(tuples, values)
	}
	return tuples
}
