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

package bydbql

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/query/ql"
)

func TestCallSyntaxKeepsNamesContextual(t *testing.T) {
	grammar, err := ParseQuery("SELECT lower, LoWeR(lower), CeIlInG(a.b::TAG, metric-value::FIELD, rate*total, \"lower\", fn()) FROM g.m")
	require.NoError(t, err)
	columns := grammar.Select.Projection.Columns
	require.Nil(t, columns[0].Expression)
	require.Equal(t, "lower", columns[0].Identifier.First.Value())
	call := columns[1].Expression
	require.Equal(t, "call", call.Op)
	require.Equal(t, ql.FunctionID("LOWER"), call.Function)
	require.Equal(t, "column", call.Args[0].Op)
	require.Equal(t, "lower", call.Args[0].Identifier.First.Value())

	// Syntax must not depend on a catalog or normalize aliases.
	call = columns[2].Expression
	require.Equal(t, ql.FunctionID("CEILING"), call.Function)
	require.Len(t, call.Args, 5)
	require.Equal(t, "a", call.Args[0].Identifier.First.Value())
	require.Equal(t, "b", call.Args[0].Identifier.Rest[0].Value())
	require.Equal(t, "TAG", *call.Args[0].TypeSpec)
	require.Equal(t, "metric-value", call.Args[1].Identifier.First.Value())
	require.Equal(t, "FIELD", *call.Args[1].TypeSpec)
	require.Equal(t, "rate*total", call.Args[2].Identifier.First.Value())
	require.Equal(t, "lower", *call.Args[3].Identifier.QuotedIdent)
	require.Equal(t, ql.FunctionID("FN"), call.Args[4].Function)
	require.Empty(t, call.Args[4].Args)
}

func TestCallSyntaxRequiresSpacesAroundIdentifierOperators(t *testing.T) {
	for _, op := range []string{"-", "*"} {
		_, err := ParseQuery("SELECT total" + op + "FN(v) FROM g.m")
		require.ErrorContains(t, err, "add spaces around '"+op+"'")
		grammar, err := ParseQuery("SELECT total " + op + " FN(v) FROM g.m")
		require.NoError(t, err)
		expr := grammar.Select.Projection.Columns[0].Expression
		require.Equal(t, op, expr.Op)
		require.Equal(t, "call", expr.Args[1].Op)
	}
}

func TestCallPreservesSpecialForms(t *testing.T) {
	query := "SELECT fn(CAST(v AS INT), v::DOUBLE, COALESCE(v, 0), CASE WHEN v = 1 THEN 2 END, SUM(DECIMAL_FROM_SCALED(v, 2)), TIME_BUCKET()) " +
		"FROM g.m WHERE time < now() - INTERVAL '1h' GROUP BY TIME_BUCKET()"
	grammar, err := ParseQuery(query)
	require.NoError(t, err)
	args := grammar.Select.Projection.Columns[0].Expression.Args
	for index, op := range []string{"cast", "cast", "coalesce", "case", "aggregate", "time_bucket"} {
		require.Equal(t, op, args[index].Op)
	}
	require.Equal(t, "decimal_from_scaled", args[4].Aggregate.Argument.Op)
	for _, name := range []string{"SUM", "AVG", "MEAN", "COUNT", "MIN", "MAX"} {
		parsed, parseErr := ParseQuery("SELECT fn(" + name + "(v)) FROM g.m")
		require.NoError(t, parseErr)
		require.Equal(t, name, parsed.Select.Projection.Columns[0].Expression.Args[0].Aggregate.Function)
		_, parseErr = ParseQuery("SELECT v FROM g.m WHERE fn(" + name + "(v)) > 0")
		require.Error(t, parseErr)
	}
}

func TestCallSyntaxRejectsInvalidForms(t *testing.T) {
	for _, query := range []string{
		"SELECT fn(,v) FROM g.m", "SELECT fn(v,) FROM g.m", "SELECT fn(v FROM g.m",
		"SELECT \"fn\"(v) FROM g.m", "SELECT 'fn'(v) FROM g.m", "SELECT a.fn(v) FROM g.m",
		"SELECT fn(v)::FIELD FROM g.m", "SELECT fn(now()) FROM g.m", "SELECT fn(TIME_BUCKET()) FROM g.m",
		"SELECT SUM(fn(COUNT(v))) FROM g.m", "SELECT v FROM g.m GROUP BY fn(MAX(v))",
		"SELECT fn(v) FROM STREAM s IN g", "SELECT fn(v) FROM TRACE t IN g", "SELECT fn(v) FROM PROPERTY p IN g",
		"SHOW TOP 2 FROM MEASURE m IN g WHERE fn(v) > 0",
	} {
		_, err := ParseQuery(query)
		require.Error(t, err, query)
	}
}

func TestCallSyntaxLimits(t *testing.T) {
	nested := strings.Repeat("fn(", 63) + "v" + strings.Repeat(")", 63)
	wide := strings.Repeat("v,", 4094) + "v"
	for _, valid := range []string{nested, "fn(" + wide + ")"} {
		_, err := ParseQuery("SELECT " + valid + " FROM g.m")
		require.NoError(t, err)
	}
	_, err := ParseQuery("SELECT fn(" + nested + ") FROM g.m")
	require.ErrorContains(t, err, "64")
	_, err = ParseQuery("SELECT fn(" + wide + ",v) FROM g.m")
	require.ErrorContains(t, err, "4096")
}

func TestCallBinderOrder(t *testing.T) {
	const query = "SELECT SUM(fn(?, fn(?))) FROM g.m WHERE fn(?) > 0 GROUP BY fn(?) HAVING fn(?) > 0 ORDER BY fn(?) LIMIT ? OFFSET ?"
	prepared, err := Prepare(query)
	require.NoError(t, err)
	require.Equal(t, 8, prepared.NumPlaceholders())
	params := []*modelv1.TagValue{tvInt(1), tvInt(2), tvInt(3), tvInt(4), tvInt(5), tvInt(6), tvInt(7), tvInt(8)}
	bound, err := prepared.Bind(params)
	require.NoError(t, err)
	grammar, err := ParseQuery(query)
	require.NoError(t, err)
	require.Equal(t, prepared.NumPlaceholders(), countUnboundParams(grammar))
	require.NoError(t, BindParams(grammar, params))

	placeholders := callArguments(prepared.template.Select)
	literals := callArguments(grammar.Select)
	for index, placeholder := range placeholders {
		require.True(t, placeholder.Param)
		require.Equal(t, index, placeholder.ParamIndex)
		require.False(t, literals[index].Param)
		require.Equal(t, int64(index+1), literals[index].Literal.Int64)
		require.Equal(t, literals[index].Literal, bound.values[index].expression.Literal)
	}
	require.Equal(t, 7, grammar.Select.Limit.Value)
	require.Equal(t, 8, grammar.Select.Offset.Value)
}

func callArguments(stmt *GrammarSelectStatement) []*GrammarExpression {
	aggregate := stmt.Projection.Columns[0].Expression.Aggregate
	args := aggregate.Argument.Args
	return []*GrammarExpression{
		args[0], args[1].Args[0], stmt.Where.Expression.Args[0].Args[0],
		stmt.GroupBy.Columns[0].Expression.Args[0], stmt.Having.Expression.Args[0].Args[0], stmt.OrderBy.Keys[0].Expression.Args[0],
	}
}

func TestCallBinderDoesNotExpandArray(t *testing.T) {
	const query = "SELECT fn(?, ?) FROM g.m"
	params := []*modelv1.TagValue{tvInt(1), tvStrArray("a", "b")}
	grammar, err := ParseQuery(query)
	require.NoError(t, err)
	require.NoError(t, BindParams(grammar, params))
	args := grammar.Select.Projection.Columns[0].Expression.Args
	require.Len(t, args, 2)
	require.Equal(t, ql.ExpressionStringArray, args[1].Type)
	require.Equal(t, []string{"a", "b"}, args[1].Literal.Strings)
	prepared, err := Prepare(query)
	require.NoError(t, err)
	bound, err := prepared.Bind(params)
	require.NoError(t, err)
	require.Equal(t, args[1].Literal, bound.values[1].expression.Literal)
}
