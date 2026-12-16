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
	"fmt"
	"strings"

	"github.com/apache/skywalking-banyandb/bydbctl/internal/tui/session"
	corebydbql "github.com/apache/skywalking-banyandb/pkg/bydbql"
	"github.com/apache/skywalking-banyandb/pkg/query/ql"
)

// measureCheck checks names only. Type resolution and execution constraints belong to the measure planner.
type measureCheck struct {
	tags, fields, aliases map[string]bool
	message               string
	hasTime               bool
}

func newMeasureCheck(schema *session.SchemaSnapshot) *measureCheck {
	check := &measureCheck{
		tags:    make(map[string]bool),
		fields:  make(map[string]bool),
		aliases: make(map[string]bool),
	}
	for _, name := range schema.Tags {
		addKnownIdentifier(check.tags, name)
	}
	for _, name := range schema.Fields {
		addKnownIdentifier(check.fields, name)
	}
	for _, column := range schema.Columns {
		if column.Kind == session.SchemaColumnField {
			addKnownIdentifier(check.fields, column.Name)
		} else {
			addKnownIdentifier(check.tags, column.Name)
		}
	}
	// A bare tag name can refer to just one family.
	suffixes := make(map[string]int)
	for name := range check.tags {
		if suffix := identifierSuffix(name); suffix != "" {
			suffixes[suffix]++
		}
	}
	for name, count := range suffixes {
		if count == 1 {
			check.tags[name] = true
		}
	}
	return check
}

func validateMeasureSelect(stmt *corebydbql.GrammarSelectStatement, schema *session.SchemaSnapshot, query string) string {
	check := newMeasureCheck(schema)
	if where := stmt.Where; where != nil {
		check.predicates(where.Expr)
		check.expression("WHERE", where.Expression)
	}
	if stmt.Time == nil && !check.hasTime {
		return missingTimeMessage
	}
	if !limitClausePattern.MatchString(query) {
		return missingLimitMessage
	}
	hasStar := stmt.Projection.All
	for _, column := range stmt.Projection.Columns {
		hasStar = hasStar || column.All
		if column.Alias != nil {
			name, err := column.Alias.ToString(true)
			if err != nil {
				return err.Error()
			}
			check.aliases[name] = true
		}
		switch {
		case column.Expression != nil:
			check.expression("SELECT", column.Expression)
		case column.Aggregate != nil:
			check.aggregate(column.Aggregate, column.TypeSpec)
		// An unqualified single-quoted value can be a string literal.
		case !column.SingleQuoted || column.TypeSpec != nil:
			check.column("SELECT", column.Identifier, column.TypeSpec)
		}
	}
	if stmt.GroupBy != nil {
		for _, group := range stmt.GroupBy.Columns {
			check.column("GROUP BY", group.Identifier, group.TypeSpec)
			check.expression("GROUP BY", group.Expression)
		}
	}
	if stmt.Having != nil {
		check.expression("HAVING", stmt.Having.Expression)
	}
	if stmt.OrderBy != nil && check.message == "" {
		check.order(stmt, schema, hasStar)
	}
	return check.message
}

func measureTime(path *corebydbql.GrammarIdentifierPath, spec *string) bool {
	return spec == nil && path != nil && path.QuotedIdent == nil && path.First != nil && len(path.Rest) == 0 &&
		strings.EqualFold(path.First.Value(), "time")
}

func (check *measureCheck) column(clause string, path *corebydbql.GrammarIdentifierPath, spec *string) {
	if path == nil || check.message != "" || measureTime(path, spec) || len(check.tags)+len(check.fields) == 0 {
		return
	}
	name, err := path.ToString(spec != nil || clause == "ORDER BY")
	if err != nil {
		check.message = err.Error()
		return
	}
	if clause == "ORDER BY" && check.aliases[name] {
		return
	}
	switch {
	case spec == nil:
		if !check.tags[name] && !check.fields[name] {
			check.message = fmt.Sprintf("%s identifier %q is not in schema tags or fields", clause, name)
		}
	case strings.EqualFold(*spec, "TAG") && !check.tags[name], strings.EqualFold(*spec, "FIELD") && !check.fields[name]:
		check.message = fmt.Sprintf("%s identifier %q is not a schema %s", clause, name, *spec)
	}
}

func (check *measureCheck) predicates(expr *corebydbql.GrammarOrExpr) {
	if expr == nil {
		return
	}
	visit := func(and *corebydbql.GrammarAndExpr) {
		check.predicate(and.Left)
		for _, term := range and.Right {
			check.predicate(term.Right)
		}
	}
	visit(expr.Left)
	for _, term := range expr.Right {
		visit(term.Right)
	}
}

func (check *measureCheck) predicate(pred *corebydbql.GrammarPredicate) {
	tag := "TAG"
	switch {
	case pred.Paren != nil:
		check.predicates(pred.Paren)
	case pred.Binary != nil && pred.Binary.Tail.Compare != nil:
		check.hasTime = check.hasTime || measureTime(pred.Binary.Identifier, nil)
		check.column("WHERE", pred.Binary.Identifier, nil)
	case pred.Binary != nil: // MATCH
		check.column("WHERE", pred.Binary.Identifier, &tag)
	case pred.Having != nil: // Infix HAVING / CONTAINS
		check.column("WHERE", pred.Having.Identifier, &tag)
	case pred.In != nil:
		check.column("WHERE", pred.In.Identifier, nil)
	}
}

func (check *measureCheck) aggregate(agg *corebydbql.GrammarAggregateFunction, spec *string) {
	if agg.TypeSpec != nil {
		spec = agg.TypeSpec
	}
	// Aggregate arguments always use source names, including inside ORDER BY.
	check.column(agg.Function, agg.Column, spec)
	check.expression(agg.Function, agg.Argument)
}

func (check *measureCheck) expression(clause string, expr *corebydbql.GrammarExpression) {
	if expr == nil {
		return
	}
	switch expr.Op {
	case "column":
		check.column(clause, expr.Identifier, expr.TypeSpec)
	case "aggregate":
		// Computed arguments also occur in Args. Walk them once in source scope.
		check.aggregate(expr.Aggregate, expr.TypeSpec)
		return
	case "=", "!=", ">", ">=", "<", "<=":
		left := expr.Args[0]
		if clause == "WHERE" && measureTime(left.Identifier, left.TypeSpec) {
			check.hasTime = true
		}
	case "like", "ilike", "contains", "not_contains":
		tag := "TAG"
		check.column(clause, expr.Args[0].Identifier, &tag)
	}
	for _, child := range expr.Args {
		check.expression(clause, child)
	}
}

func (check *measureCheck) order(stmt *corebydbql.GrammarSelectStatement, schema *session.SchemaSnapshot, hasStar bool) {
	order := stmt.OrderBy
	if single := order.Tail.WithIdent; single != nil {
		name, err := single.Identifier.ToString(true)
		if err == nil && containsIndexedField(sortableIndexRuleNames(schema), name) {
			return
		}
		check.column("ORDER BY", single.Identifier, nil)
	}
	for _, key := range order.Keys {
		expr := key.Expression
		negative := expr.Op == "negate"
		if negative || expr.Op == "positive" {
			expr = expr.Args[0]
		}
		if expr.Op == "literal" && !expr.Param && expr.Type == ql.ExpressionInt {
			ordinal := expr.Literal.Int64
			if negative {
				ordinal = -ordinal
			}
			if ordinal < 1 || !hasStar && ordinal > int64(len(stmt.Projection.Columns)) {
				check.message = fmt.Sprintf("ORDER BY ordinal %d is outside the select list", ordinal)
				return
			}
		}
		check.expression("ORDER BY", key.Expression)
		if check.message != "" {
			return
		}
	}
}
